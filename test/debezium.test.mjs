import test from "node:test";
import assert from "node:assert/strict";
import { SourceRecord } from "debezium/connect";
import { PulsarServerSink } from "debezium/server";
import { createPulsarServer } from "pulsar-typescript";

test("the Debezium sink waits for persistence, preserves CDC headers and sends tombstones", async (t) => {
  const server = createPulsarServer({
    dataDirectory: ":memory:",
    maxMessageSize: 512,
  });
  t.after(() => server.close());
  const sink = new PulsarServerSink({
    client: server.createClient(),
    tenant: "shop",
    namespace: "cdc",
  });
  sink.start();
  const events = ['{"op":"c","after":{"id":7}}', null].map(
    (value, index) =>
      new SourceRecord({
        topic: "orders",
        sourcePartition: { server: "sales" },
        sourceOffset: { lsn: 900, index },
        key: "7",
        value,
        headers: [{ key: "source", value: "sales" }],
      }),
  );
  const committed = [];
  await sink.writeBatch(events, (record) =>
    committed.push(record.sourceOffset),
  );
  assert.deepEqual(committed, [
    { lsn: 900, index: 0 },
    { lsn: 900, index: 1 },
  ]);
  const oversized = new SourceRecord({
    topic: "orders",
    sourcePartition: {},
    sourceOffset: {},
    key: "8",
    value: "X".repeat(900),
  });
  await assert.rejects(
    sink.writeBatch([oversized], () => committed.push("unexpected")),
    /acknowledge/,
  );
  assert.equal(committed.length, 2);
  await sink.close();
  const c = await server.createClient().subscribe({
    topic: "shop/cdc/orders",
    subscription: "iceberg",
    subscriptionInitialPosition: "Earliest",
  });
  const one = await c.receive(1000);
  assert.equal(one.partitionKey, "7");
  assert.equal(one.properties.source, "sales");
  assert.equal(JSON.parse(one.data).after.id, 7);
  const two = await c.receive(1000);
  assert.equal(two.data.length, 0);
  await c.acknowledgeCumulative(two);
  assert.equal(server.topicStats("shop/cdc/orders").messages, 2);
});
