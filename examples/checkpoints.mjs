import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { SourceRecord } from "debezium/connect";
import { PulsarServerSink } from "debezium/server";
import { openWriter, publishSqlite } from "lakeflow/checkpoints";
import { SqliteStore } from "lakeflow/checkpoints/sqlite";
import { createPulsarServer } from "pulsar-typescript";
import { checkpointBatch, pulsarPosition } from "pulsar-typescript/checkpoints";

const dataDirectory = await mkdtemp(join(tmpdir(), "pulsar-cdc-"));
const topic = "shop/cdc/orders";
const calls = [];

async function publish(server) {
  server.createPartitionedTopic(topic, 2);
  const sink = new PulsarServerSink({
    client: server.createClient(),
    tenant: "shop",
    namespace: "cdc",
  });
  sink.start();
  try {
    await sink.writeBatch(
      [100, 101].map(
        (id, index) =>
          new SourceRecord({
            topic: "orders",
            sourcePartition: { server: "shop" },
            sourceOffset: { lsn: 45, index },
            key: String(id),
            value: JSON.stringify({
              op: "c",
              after: { id, cents: 1299 + index },
            }),
            headers: [{ key: "table", value: "orders" }],
          }),
      ),
    );
  } finally {
    await sink.close();
  }
}

async function run(restart) {
  const server = createPulsarServer({ dataDirectory });
  const checkpoints = new SqliteStore(join(dataDirectory, "progress.sqlite"));
  const db = new DatabaseSync(join(dataDirectory, "destination.sqlite"));
  try {
    db.exec("CREATE TABLE IF NOT EXISTS changes(id INTEGER, cents INTEGER)");
    if (!restart) {
      await publish(server);
    }
    const consumer = await server.createClient().subscribe({
      topic,
      subscription: "archive",
      subscriptionInitialPosition: "Earliest",
    });
    // Independent writers let either partition resume first after a restart.
    const writers = new Map();
    for (let i = 0; i < 2; i++) {
      const count = await consumer.processBatch(
        async (messages) => {
          const msg = messages[0];
          const { partition } = pulsarPosition(msg);
          assert.equal(msg.properties.table, "orders");
          if (!writers.has(partition)) {
            writers.set(
              partition,
              await openWriter(checkpoints, {
                pipeline: "archive-orders-" + partition,
                source: msg.topic + "/" + msg.id.ledgerId,
                sinks: ["sqlite"],
              }),
            );
          }
          const result = await writers
            .get(partition)
            .run(checkpointBatch(messages, "orders-v1"), async (delivery) => {
              const publication = await publishSqlite(db, delivery, (tx) => {
                const { id, cents } = JSON.parse(msg.data).after;
                tx.prepare("INSERT INTO changes VALUES(?,?)").run(id, cents);
              });
              calls.push(publication.written);
              if (!restart) {
                throw new Error("Lost destination reply");
              }
              return publication.receipt;
            });
          assert.equal(result.offsets.get(partition), 1n);
        },
        { maxMessages: 1, timeoutMs: 2000 },
      );
      assert.equal(count, 1);
    }
    assert.equal(writers.size, 2);
    assert.deepEqual(
      db
        .prepare("SELECT id FROM changes ORDER BY id")
        .all()
        .map((row) => row.id),
      [100, 101],
    );
    for (const partition of [0, 1]) {
      assert.equal(
        server.topicStats(topic + "-partition-" + partition).subscriptions[0]
          .msgBacklog,
        0,
      );
    }
  } finally {
    db.close();
    checkpoints.close();
    await server.close();
  }
}
try {
  await assert.rejects(run(false), /Lost destination reply/);
  await run(true);
  assert.equal(calls.filter(Boolean).length, 2);
  assert.equal(calls.length, 3);
  console.log(
    "Recovered a lost reply. Two Debezium changes, two partitions, two rows and zero backlog.",
  );
} finally {
  await rm(dataDirectory, { recursive: true, force: true });
}
