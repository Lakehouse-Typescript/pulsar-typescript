import assert from "node:assert/strict";
import { createPulsarServer } from "pulsar-typescript";
import { debeziumRecords } from "pulsar-typescript/pipelines";
import { checkpointBatch } from "pulsar-typescript/checkpoints";

const server = createPulsarServer({ dataDirectory: ":memory:" });
try {
  const client = server.createClient();
  const topic = "shop/cdc/orders";
  const producer = await client.createProducer({ topic });
  const consumer = await client.subscribe({ topic, subscription: "orders" });
  for (const event of [
    { op: "c", after: { id: 101, cents: 1000 } },
    {
      op: "u",
      before: { id: 101, cents: 1000 },
      after: { id: 101, cents: 1299 },
    },
    null,
  ]) {
    await producer.send({
      data: event && JSON.stringify(event),
      partitionKey: "101",
    });
  }
  const orders = new Map();
  let first;
  const options = { maxMessages: 3, timeoutMs: 1000, lingerMs: 1000 };
  await assert.rejects(
    consumer.processBatch((messages) => {
      first = checkpointBatch(messages);
      throw new Error("destination offline");
    }, options),
    /destination offline/,
  );
  const count = await consumer.processBatch((messages) => {
    const batch = checkpointBatch(messages);
    assert.deepEqual(batch, first);
    for (const { key, value } of debeziumRecords(messages)) {
      if (value) {
        orders.set(key, JSON.parse(value.toString()).after);
      }
    }
    console.log("Next offset", batch.ranges[0].to.toString());
  }, options);
  assert.equal(count, 3);
  assert.equal(orders.get("101").cents, 1299);
  assert.equal(server.topicStats(topic).subscriptions[0].msgBacklog, 0);
  console.log(
    "Replayed three messages and applied two changes. Order 101 is now 1299 cents.",
  );
} finally {
  await server.close();
}
