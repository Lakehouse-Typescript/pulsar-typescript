import test from "node:test";
import assert from "node:assert/strict";
import { SourceRecord } from "debezium/connect";
import { PulsarServerSink } from "debezium/server";
import {
  Change,
  pipeline,
  debeziumChanges,
  airbyteRows,
} from "seatunnel-typescript";
import { tableFromRows, tableToIPC, tableFromIPC } from "arrow-typescript";
import { checkpointDestination } from "airbyte-typescript";
import { createPulsarServer } from "pulsar-typescript";
import { outputSequence } from "pulsar-typescript/checkpoints";
import {
  debeziumRecords,
  seaTunnelChanges,
  seaTunnelSink,
  airbyteRecords,
  airbyteWriter,
} from "pulsar-typescript/pipelines";

const take = (maxMessages) => ({
  timeoutMs: 2000,
  lingerMs: 1000,
  maxMessages,
});
const source = (topic) => ({
  topic,
  subscription: "archive",
  subscriptionInitialPosition: "Earliest",
});

test("Debezium through SeaTunnel recovers a split update and streams exact integers to Arrow", async (t) => {
  const server = createPulsarServer({
    dataDirectory: ":memory:",
    deduplication: true,
  });
  t.after(() => server.close());
  const sink = new PulsarServerSink({
    client: server.createClient(),
    tenant: "shop",
    namespace: "cdc",
  });
  const before = '{"id":9007199254740993,"cents":12}';
  const after = '{"id":9007199254740993,"cents":19}';
  const changes = [
    '{"op":"c","after":' + before + "}",
    '{"op":"u","before":' + before + ',"after":' + after + "}",
    '{"op":"d","before":' + after + "}",
    null,
  ];
  sink.start();
  try {
    await sink.writeBatch(
      changes.map(
        (value, index) =>
          new SourceRecord({
            topic: "orders",
            key: '{"id":9007199254740993}',
            value,
            sourcePartition: { server: "shop" },
            sourceOffset: { lsn: 987, index },
          }),
      ),
    );
  } finally {
    await sink.close();
  }
  const client = server.createClient();
  const raw = await client.subscribe(source("shop/cdc/orders"));
  const out = await client.createProducer({
    topic: "changes",
    producerName: "project-orders",
  });
  const write = (fail, size) =>
    raw.processBatch(async (messages) => {
      for (const message of messages) {
        let index = 0;
        const publish = seaTunnelSink(out, (row) => ({
          partitionKey: String(row.id),
          sequenceId: outputSequence(message.offset, index++),
        }));
        const rows = debeziumChanges(debeziumRecords([message]), {
          metadata: { topic: "source" },
        });
        await pipeline(rows).write(async (row, ctx) => {
          await publish(row, ctx);
          if (fail && ctx.kind === "UPDATE_BEFORE") {
            throw new Error("destination interrupted");
          }
        });
      }
    }, take(size));
  await assert.rejects(write(true, 4), /destination interrupted/);
  assert.equal(
    server.topicStats("shop/cdc/orders").subscriptions[0].msgBacklog,
    4,
  );
  assert.equal(server.topicStats("changes").messages, 2);
  for (const size of [1, 3]) {
    assert.equal(await write(false, size), size);
  }
  assert.equal(
    server.topicStats("shop/cdc/orders").subscriptions[0].msgBacklog,
    0,
  );
  assert.equal(server.topicStats("changes").messages, 4);
  const c = await client.subscribe(source("changes"));
  const arrow = await client.createProducer({ topic: "tables" });
  assert.equal(
    await c.processBatch(async (messages) => {
      assert.deepEqual(
        messages.map((m) => m.sequenceId),
        [0n, 2n, 3n, 4n],
      );
      const rows = await pipeline(seaTunnelChanges(messages, Change))
        .map((row, ctx) => ({ ...row, kind: ctx.kind }))
        .collect();
      await arrow.send({
        data: tableToIPC(tableFromRows(rows)),
        properties: { "content-type": "application/vnd.apache.arrow.stream" },
      });
    }, take(4)),
    4,
  );
  const tables = await client.subscribe(source("tables"));
  assert.equal(
    await tables.processBatch(([message]) => {
      const rows = tableFromIPC(message.data).toArray();
      assert.deepEqual(
        rows.map((row) => row.kind),
        ["INSERT", "UPDATE_BEFORE", "UPDATE_AFTER", "DELETE"],
      );
      assert.deepEqual(
        rows.map((row) => Number(row.cents)),
        [12, 12, 19, 19],
      );
      assert.ok(
        rows.every(
          (row) => row.source === "orders" && row.id === 9007199254740993n,
        ),
      );
    }, take(1)),
    1,
  );
});

test("Airbyte forwards STATE only after a successful Pulsar flush, then SeaTunnel reads the interval", async (t) => {
  const server = createPulsarServer({ dataDirectory: ":memory:" });
  t.after(() => server.close());
  const client = server.createClient();
  const producer = await client.createProducer({ topic: "users" });
  const catalog = {
    streams: [
      {
        stream: {
          name: "users",
          namespace: "shop",
          json_schema: {
            type: "object",
            properties: { id: { type: "integer" } },
            additionalProperties: false,
          },
        },
        destination_sync_mode: "append",
      },
    ],
  };
  async function* input() {
    for (const id of [1, 2]) {
      yield {
        type: "RECORD",
        record: {
          stream: "users",
          namespace: "shop",
          emitted_at: 100 + id,
          data: { id },
          meta: { changes: [] },
        },
      };
      yield { type: "STATE", state: { data: { id } } };
    }
  }
  let flushes = 0;
  const destination = checkpointDestination(
    airbyteWriter(
      {
        send: (msg) => producer.send(msg),
        async flush() {
          await producer.flush();
          if (++flushes === 2) {
            throw new Error("lost flush reply");
          }
        },
      },
      (r) => ({ partitionKey: String(r.data.id) }),
    ),
  );
  const out = destination.write({}, catalog, input());
  assert.deepEqual((await out.next()).value, { data: { id: 1 } });
  assert.equal(flushes, 1);
  assert.equal(server.topicStats("users").messages, 1);
  await assert.rejects(out.next(), /lost flush reply/);
  assert.equal(flushes, 2);
  const worker = await client.subscribe(source("users"));
  assert.equal(
    await worker.processBatch(async (messages) => {
      const records = [...airbyteRecords(messages)];
      assert.deepEqual(
        records.map((r) => r.meta),
        [{ changes: [] }, { changes: [] }],
      );
      const rows = await pipeline(
        airbyteRows(records, {
          metadata: { namespace: "ns", emitted_at: "ts" },
        }),
      ).collect();
      assert.deepEqual(rows, [
        { id: 1, ns: "shop", ts: 101 },
        { id: 2, ns: "shop", ts: 102 },
      ]);
    }, take(2)),
    2,
  );
});
