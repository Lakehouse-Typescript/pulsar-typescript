import assert from "node:assert/strict";
import test from "node:test";
import {
  createPulsarServer,
  topicName,
  ReceiveTimeoutError,
} from "pulsar-typescript";

function setup(t, options = {}) {
  const broker = createPulsarServer({ dataDirectory: ":memory:", ...options });
  t.after(() => broker.close());
  const client = broker.createClient();
  return { broker, client };
}

const topic = "orders";
const durable = {
  topic,
  subscription: "warehouse",
  subscriptionInitialPosition: "Earliest",
};

test("normalizes topic addresses and isolates tenants", async (t) => {
  const { client, broker } = setup(t);
  assert.equal(topicName(topic), "persistent://public/default/orders");
  assert.equal(topicName("west/cdc/orders"), "persistent://west/cdc/orders");
  for (const name of [
    "",
    "foo/bar",
    "persistent://orders",
    "a//b",
    "x/../y",
    "non-persistent://a/b/c",
  ]) {
    assert.throws(() => topicName(name));
  }
  const other = await client.createProducer({ topic: "west/cdc/orders" });
  const producer = await client.createProducer({ topic });
  const consumer = await client.subscribe(durable);
  await other.send({ data: "wrong tenant" });
  const bytes = Buffer.from([0, 255, 1, 77]);
  const id = await producer.send({
    data: bytes,
    properties: { currency: "€" },
    eventTimestamp: 123,
    partitionKey: "é",
    orderingKey: "customer",
    sequenceId: 2n ** 60n,
  });
  bytes.fill(0);
  const msg = await consumer.receive(1000);
  assert.deepEqual(msg.id, id);
  assert.deepEqual(msg.getData(), Buffer.from([0, 255, 1, 77]));
  assert.equal(msg.getEventTimestamp(), 123);
  assert.equal(msg.getPartitionKey(), "é");
  assert.equal(msg.getOrderingKey(), "customer");
  assert.equal(msg.getProperties().currency, "€");
  assert.equal(msg.sequenceId, 2n ** 60n);
  assert.equal(msg.getProducerName(), producer.getProducerName());
  assert.deepEqual(broker.listTopics("west/cdc"), [
    "persistent://west/cdc/orders",
  ]);
  await consumer.acknowledge(msg);
  assert.equal(broker.topicStats(topic).subscriptions[0].msgBacklog, 0);
});

test("Exclusive consumers, producer names, schema checks and access modes", async (t) => {
  const { client } = setup(t);
  const producer = await client.createProducer({
    topic,
    producerName: "writer",
    schema: { schemaType: "String" },
  });
  await assert.rejects(
    client.createProducer({ topic, producerName: "writer" }),
    /in use/,
  );
  await assert.rejects(
    client.createProducer({ topic, accessMode: "Exclusive" }),
    /in use/,
  );
  await assert.rejects(
    client.createProducer({
      topic,
      schema: { schemaType: "Avro", schema: "{}" },
    }),
    /Schema/,
  );
  await producer.close();
  await client.createProducer({ topic, accessMode: "Exclusive" });
  await assert.rejects(client.createProducer({ topic }), /in use/);
  await client.subscribe(durable);
  await assert.rejects(client.subscribe(durable), /Exclusive/);
  await assert.rejects(
    client.subscribe({ ...durable, subscriptionType: "Shared" }),
    /differs/,
  );
});

test("independent cursors, replay, explicit retention and non-durable cleanup", async (t) => {
  const { client, broker } = setup(t);
  const p = await client.createProducer({ topic });
  const first = await p.send({ data: "one" });
  const a = await client.subscribe(durable);
  const b = await client.subscribe({
    topic,
    subscription: "audit",
    durable: false,
  });
  await p.send({ data: "two" });
  const firstMsg = await a.receive(1000);
  assert.deepEqual(firstMsg.id, first);
  await a.acknowledgeCumulative(await a.receive(1000));
  await assert.rejects(a.acknowledge(firstMsg), /pending/);
  assert.equal((await b.receive(1000)).data.toString(), "two");
  await a.seek(first);
  assert.equal((await a.receive(1000)).data.toString(), "one");
  assert.equal(broker.trim(topic), 0);
  await a.seek("Latest");
  assert.equal(broker.trim(topic), 1);
  await b.close();
  assert.equal(broker.topicStats(topic).subscriptions.length, 1);
  assert.equal(broker.trim(topic), 1);
  assert.equal((await p.send({ data: "three" })).entryId, 2n);
  await a.seekTimestamp(0);
  assert.equal((await a.receive(1000)).data.toString(), "three");
  await a.unsubscribe();
  assert.equal(broker.topicStats(topic).subscriptions.length, 0);
});

test("Shared dispatch divides pending work and hands off a disconnected lease", async (t) => {
  const { client } = setup(t);
  const shared = { ...durable, subscriptionType: "Shared" };
  const a = await client.subscribe({ ...shared, consumerName: "a" });
  const b = await client.subscribe({ ...shared, consumerName: "b" });
  const p = await client.createProducer({ topic });
  const waiting = Promise.all([a.receive(1000), b.receive(1000)]);
  await p.send({ data: "1" });
  await p.send({ data: "2" });
  const [m, n] = await waiting;
  assert.notDeepEqual(m.id, n.id);
  await assert.rejects(a.acknowledge(n), /pending/);
  await assert.rejects(b.acknowledgeCumulative(n), /Cumulative/);
  await assert.rejects(b.unsubscribe(), /other consumers/);
  await b.acknowledge(n);
  await a.close();
  const recovered = await b.receive(1000);
  assert.deepEqual(recovered.id, m.id);
  assert.equal(recovered.redeliveryCount, 1);
  await b.acknowledge(recovered);
});

test("Failover keeps the standby idle until the primary disconnects", async (t) => {
  const { client } = setup(t);
  const opts = { ...durable, subscriptionType: "Failover" };
  const primary = await client.subscribe({ ...opts, consumerName: "a" });
  const secondary = await client.subscribe({ ...opts, consumerName: "b" });
  const p = await client.createProducer({ topic });
  await p.send({ data: "order" });
  await assert.rejects(secondary.receive(20), ReceiveTimeoutError);
  const msg = await primary.receive(1000);
  const pending = secondary.receive(1000);
  await primary.close();
  const next = await pending;
  assert.deepEqual(next.id, msg.id);
  assert.equal(next.redeliveryCount, 1);
});

test("Failover hands off earlier leases before the new primary can acknowledge later data", async (t) => {
  const { client, broker } = setup(t);
  const opts = { ...durable, subscriptionType: "Failover" };
  const old = await client.subscribe({ ...opts, consumerName: "b" });
  const producer = await client.createProducer({ topic });
  await producer.send({ data: "first" });
  const first = await old.receive(1000);
  await producer.send({ data: "second" });
  const primary = await client.subscribe({ ...opts, consumerName: "a" });
  const retry = await primary.receive(1000);
  assert.deepEqual(retry.id, first.id);
  assert.equal(retry.redeliveryCount, 1);
  await assert.rejects(old.acknowledge(first), /pending/);
  const second = await primary.receive(1000);
  assert.equal(second.data.toString(), "second");
  await primary.acknowledgeCumulative(second);
  assert.equal(broker.topicStats(topic).subscriptions[0].msgBacklog, 0);
});

test("Failover moves only affected partitions when a standby leaves", async (t) => {
  const { client, broker } = setup(t);
  broker.createPartitionedTopic(topic, 2);
  const subscribe = (consumerName) =>
    client.subscribe({
      ...durable,
      subscriptionType: "Failover",
      consumerName,
    });
  const a = await subscribe("a");
  const b = await subscribe("b");
  const c = await subscribe("c");
  const producer = await client.createProducer({ topic });
  await producer.send({ data: "zero" });
  await producer.send({ data: "one" });
  const original = await b.receive(1000);
  assert.equal(original.id.partition, 1);
  await a.close();
  const moved = await c.receive(1000);
  assert.deepEqual(moved.id, original.id);
  await assert.rejects(b.acknowledge(original), /pending/);
  const retained = await b.receive(1000);
  assert.equal(retained.id.partition, 0);
  const d = await subscribe("d");
  await b.acknowledge(retained);
  await c.acknowledge(moved);
  await d.close();
  for (const name of broker.listTopics()) {
    assert.equal(broker.topicStats(name).subscriptions[0].msgBacklog, 0);
  }
});

test("KeyShared pins unacknowledged keys while membership changes", async (t) => {
  const { client } = setup(t);
  const opts = { ...durable, subscriptionType: "KeyShared" };
  const a = await client.subscribe({ ...opts, consumerName: "a" });
  const p = await client.createProducer({ topic });
  const send = (data) => p.send({ data, partitionKey: "repeated-key" });
  await send("first");
  const first = await a.receive(1000);
  const b = await client.subscribe({ ...opts, consumerName: "b" });
  await send("second");
  await assert.rejects(b.receive(20), ReceiveTimeoutError);
  const second = await a.receive(1000);
  assert.equal(second.data.toString(), "second");
  await a.acknowledge(first);
  await a.acknowledge(second);
});

test("delayed messages, negative acknowledgment, timeout and stale acknowledgments", async (t) => {
  const { client } = setup(t);
  const p = await client.createProducer({ topic });
  const c = await client.subscribe({ ...durable, nAckRedeliverTimeoutMs: 20 });
  await p.send({ data: "later", deliverAfter: 100 });
  await p.send({ data: "now" });
  const original = await c.receive(1000);
  assert.equal(original.data.toString(), "now");
  c.negativeAcknowledge(original);
  const retry = await c.receive(1000);
  assert.equal(retry.redeliveryCount, 1);
  await assert.rejects(c.acknowledge(original), /pending/);
  await c.acknowledge(retry);
  const later = await c.receive(1000);
  assert.equal(later.data.toString(), "later");
  assert.ok(Date.now() >= later.publishTimestamp + 100);
  await c.acknowledge(later);
  await c.close();
  const timed = await client.subscribe({ ...durable, ackTimeoutMs: 40 });
  await p.send({ data: "timeout" });
  const m = await timed.receive(1000);
  const reissued = await timed.receive(1000);
  assert.equal(reissued.redeliveryCount, 1);
  await assert.rejects(timed.acknowledge(m), /pending/);
  await timed.acknowledge(reissued);
});

test("partition routing, topic discovery, key affinity and partition-local progress", async (t) => {
  const { broker, client } = setup(t);
  broker.createPartitionedTopic(topic, 3);
  assert.throws(() => broker.createPartitionedTopic(topic, 2), /exists/);
  const names = await client.getPartitionsForTopic(topic);
  assert.equal(names.length, 3);
  await assert.rejects(
    client.createProducer({ topic: "orders-partition-3" }),
    /partition/,
  );
  const p = await client.createProducer({ topic });
  const c = await client.subscribe(durable);
  const ids = await Promise.all(
    [0, 1, 2].map((n) => p.send({ data: String(n) })),
  );
  assert.deepEqual(
    ids.map((id) => id.partition),
    [0, 1, 2],
  );
  const keyed = await Promise.all(
    ["a", "b"].map((data) => p.send({ data, partitionKey: "same" })),
  );
  assert.equal(keyed[0].partition, keyed[1].partition);
  const messages = await Promise.all(
    Array.from({ length: 5 }, () => c.receive(1000)),
  );
  assert.deepEqual(messages.map((m) => m.data.toString()).sort(), [
    "0",
    "1",
    "2",
    "a",
    "b",
  ]);
  for (const msg of messages) {
    await c.acknowledge(msg);
  }
  for (const name of names) {
    assert.equal(broker.topicStats(name).subscriptions[0].msgBacklog, 0);
  }
});

test("validates limits and closes waiters and resources idempotently", async (t) => {
  const { client, broker } = setup(t, { maxMessageSize: 128 });
  const p = await client.createProducer({ topic });
  await assert.rejects(p.send({ data: Buffer.alloc(500) }), /maxMessageSize/);
  await assert.rejects(p.send({ data: "a", sequenceId: -1 }), /sequence/);
  await assert.rejects(
    p.send({ data: "a", deliverAt: 50, deliverAfter: 10 }),
    /delivery/,
  );
  const c = await client.subscribe(durable);
  const waiter = assert.rejects(c.receive(), /closed/);
  await broker.close();
  await waiter;
  await broker.close();
  assert.throws(() => broker.createClient(), /closed/);
  await assert.rejects(p.send({ data: "x" }), /closed/);
  await assert.rejects(client.subscribe(durable), /closed/);
});

test("unkeyed sequence retries return to the same partition after a reconnect", async (t) => {
  const { client, broker } = setup(t, { deduplication: true });
  broker.createPartitionedTopic(topic, 4);
  const options = { topic, producerName: "import" };
  const writer = await client.createProducer(options);
  const retry = { sequenceId: 9007199254740995n, data: "order-4" };
  const id = await writer.send(retry);
  assert.equal(id.partition, 3);
  assert.deepEqual(await writer.send(retry), id);
  await writer.close();
  const next = await client.createProducer(options);
  assert.deepEqual(await next.send(retry), id);
  assert.equal((await next.send({ data: "order-5" })).partition, 0);
  assert.equal(
    broker
      .listTopics()
      .reduce((n, name) => n + broker.topicStats(name).messages, 0),
    2,
  );
});

test("KeyShared ranges reject overlap, leave gaps pending and prefer ordering keys", async (t) => {
  const { client } = setup(t);
  const opts = { ...durable, subscriptionType: "KeyShared" };
  const a = await client.subscribe({
    ...opts,
    stickyRanges: [{ start: 0, end: 32767 }],
  });
  await assert.rejects(
    client.subscribe({ ...opts, stickyRanges: [{ start: 32767, end: 65535 }] }),
    /overlap/,
  );
  await assert.rejects(client.subscribe(opts), /policy/);
  const producer = await client.createProducer({ topic });
  await producer.send({
    data: "upper",
    partitionKey: "key-1",
    orderingKey: "key-0",
  });
  await producer.send({ data: "lower", partitionKey: "key-1" });
  assert.equal((await a.receive(1000)).data.toString(), "lower");
  const b = await client.subscribe({
    ...opts,
    stickyRanges: [{ start: 32768, end: 65535 }],
  });
  assert.equal((await b.receive(1000)).data.toString(), "upper");
});
