import assert from "node:assert/strict";
import { createPulsarServer } from "pulsar-typescript";

const count = Number(process.argv[2] ?? 10000);
assert.ok(Number.isSafeInteger(count) && count > 0);
const server = createPulsarServer({
  dataDirectory: ":memory:",
  deduplication: true,
});
const client = server.createClient();
const topic = "orders";
const started = performance.now();
try {
  const producer = await client.createProducer({
    topic,
    producerName: "writer",
  });
  const workers = await Promise.all(
    ["a", "b", "c", "d"].map((consumerName) =>
      client.subscribe({
        topic,
        subscription: "shared",
        subscriptionType: "Shared",
        consumerName,
      }),
    ),
  );
  const seen = new Set();
  const retried = new Set();
  for (let i = 0; i < count; i++) {
    const message = { data: String(i), sequenceId: i };
    const id = await producer.send(message);
    if (i % 19 === 0) {
      assert.deepEqual(await producer.send(message), id);
    }
  }
  let remaining = count + Math.ceil(count / 31);
  const completed = await Promise.all(
    workers.map(async (worker) => {
      let total = 0;
      while (remaining-- > 0) {
        const msg = await worker.receive(10000);
        const n = Number(msg.data.toString());
        assert.equal(msg.id.entryId, BigInt(n));
        if (n % 31 === 0 && !msg.redeliveryCount) {
          retried.add(n);
          worker.negativeAcknowledge(msg);
          continue;
        }
        assert.equal(msg.redeliveryCount, Number(retried.has(n)));
        assert.ok(!seen.has(n));
        seen.add(n);
        await worker.acknowledge(msg);
        total++;
      }
      return total;
    }),
  );
  assert.equal(seen.size, count);
  assert.equal(retried.size, Math.ceil(count / 31));
  assert.equal(server.topicStats(topic).subscriptions[0].msgBacklog, 0);
  assert.equal(server.trim(topic), count);
  console.log({
    count,
    retries: retried.size,
    completed,
    elapsedMs: Math.round(performance.now() - started),
  });
} finally {
  await server.close();
}
