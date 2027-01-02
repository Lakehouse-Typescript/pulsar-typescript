import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createPlan, replayOffsets, runCheckpointReplay } from "lakeflow/replay";
import { openWriter } from "lakeflow/checkpoints";
import { SqliteStore } from "lakeflow/checkpoints/sqlite";
import { createPulsarServer } from "pulsar-typescript";
import { checkpointBatch } from "pulsar-typescript/checkpoints";

test("LakeFlow replay recovers every lost publication reply across writer and broker restarts", async (t) => {
  const dataDirectory = await mkdtemp(join(tmpdir(), "pulsar-replay-"));
  let server, store, producer;
  async function close() {
    await server?.close();
    store?.close();
  }
  t.after(async () => {
    await close();
    await rm(dataDirectory, { recursive: true, force: true });
  });
  const events = Array.from({ length: 6 }, (_, id) => ({
    id,
    revision: 1,
    value: "order-" + id,
  }));
  const plan = createPlan(events, {
    seed: 7,
    lostAckRate: 1,
    restartRate: 1,
    duplicateRate: 1,
    shuffleWindow: 3,
  });
  const offsets = replayOffsets(plan);
  const report = await runCheckpointReplay(
    plan,
    {
      version: "orders-v1",
      loseAckAt: "pulsar",
      async open(source) {
        await close();
        server = createPulsarServer({ dataDirectory, deduplication: true });
        store = new SqliteStore(join(dataDirectory, "progress.sqlite"));
        producer = await server
          .createClient()
          .createProducer({ topic: "orders", producerName: "replay-orders" });
        return openWriter(store, {
          source,
          pipeline: "publish",
          sinks: ["pulsar"],
        });
      },
      async publish(row, delivery) {
        const [{ from }] = delivery.batch.ranges;
        const id = await producer.send({
          sequenceId: from,
          data: JSON.stringify(row),
          properties: { token: delivery.token },
        });
        return id.ledgerId + "/" + id.entryId;
      },
      async read() {
        const client = server.createClient();
        let worker = await client.subscribe({
          topic: "orders",
          subscription: "check",
          subscriptionInitialPosition: "Earliest",
        });
        const result = [];
        const archive = await openWriter(store, {
          source: "orders",
          pipeline: "archive",
          sinks: ["index"],
        });
        for (let i = 0; i < events.length; i++) {
          if (i === 3) {
            await worker.unsubscribe();
            worker = await client.subscribe({
              topic: "orders",
              subscription: "recovery",
            });
            await worker.seekOffsets((await archive.snapshot()).offsets);
          }
          const count = await worker.processBatch(
            async (messages) => {
              const row = JSON.parse(messages[0].data);
              const input = checkpointBatch(messages);
              assert.deepEqual(input.ranges, [offsets[row.id]]);
              await archive.run(input, () => {
                result.push(row);
                return "stored-" + row.id;
              });
              const retry = await archive.run(input, assert.fail);
              assert.equal(retry.replayed, true);
            },
            { maxMessages: 1, timeoutMs: 1000 },
          );
          assert.equal(count, 1);
        }
        assert.equal(
          (await archive.snapshot()).offsets.get(0),
          BigInt(events.length),
        );
        return result;
      },
    },
    { key: (row) => row.id, revision: (row) => row.revision },
  );
  assert.equal(report.ok, true);
  assert.equal(report.restarts, events.length);
  assert.equal(report.lostAcks, events.length);
  assert.equal(report.publications, events.length * 2);
  assert.equal(server.topicStats("orders").messages, events.length);
  assert.equal(server.topicStats("orders").subscriptions[0].msgBacklog, 0);
});
