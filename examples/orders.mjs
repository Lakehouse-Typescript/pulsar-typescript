// Run `npm run demo` from the repository root.

import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createPulsarServer } from "pulsar-typescript";

const dataDirectory = await mkdtemp(join(tmpdir(), "pulsar-orders-"));
const options = { dataDirectory, deduplication: true };
const producer = { topic: "orders", producerName: "checkout" };
const subscription = {
  topic: "orders",
  subscription: "warehouse",
  subscriptionInitialPosition: "Earliest",
};
let server = createPulsarServer(options);
try {
  const checkout = server.createClient();
  const writer = await checkout.createProducer(producer);
  for (const id of [101, 102, 103]) {
    await writer.send({
      data: JSON.stringify({ id }),
      partitionKey: String(id),
      sequenceId: id,
    });
  }

  const worker = await checkout.subscribe(subscription);
  const first = await worker.receive(1000);
  const middle = await worker.receive(1000);
  const last = await worker.receive(1000);
  await worker.acknowledge(first);
  await worker.acknowledge(last);
  console.log("Acknowledged orders 101 and 103. Restarting the broker.");
  await server.close();

  server = createPulsarServer(options);
  const client = server.createClient();
  const retry = await client.createProducer(producer);
  const id = await retry.send({
    data: last.data,
    partitionKey: "103",
    sequenceId: 103,
  });
  assert.deepEqual(id, last.id);
  const replacement = await client.subscribe(subscription);
  const recovered = await replacement.receive(1000);
  assert.deepEqual(recovered.id, middle.id);
  assert.equal(recovered.redeliveryCount, 1);
  await replacement.acknowledge(recovered);
  const stats = server.topicStats("orders");
  assert.equal(stats.messages, 3);
  assert.equal(stats.subscriptions[0].msgBacklog, 0);
  console.log(
    "Recovered order " +
      JSON.parse(recovered.data).id +
      ". All three orders acknowledged.",
  );
} finally {
  await server.close();
  await rm(dataDirectory, { recursive: true, force: true });
}
