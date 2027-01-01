import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import Pulsar from "pulsar-client";
import { PulsarServerSink } from "debezium/server";
import { SourceRecord } from "debezium/connect";
import { createPulsarServer } from "../../dist/index.js";

async function open(t, options = {}, closeNative = true) {
  const broker = createPulsarServer({
    port: 0,
    dataDirectory: ":memory:",
    ...options,
  });
  const { serviceUrl } = await broker.listen();
  const native = new Pulsar.Client({
    serviceUrl,
    logLevel: Pulsar.LogLevel.WARN,
    operationTimeoutSeconds: 4,
    statsIntervalInSeconds: 0,
    ...(options.token
      ? {
          authentication: new Pulsar.AuthenticationToken({
            token: options.token,
          }),
        }
      : {}),
  });
  t.after(async () => {
    try {
      if (closeNative) {
        await native.close();
      }
    } finally {
      await broker.close();
    }
  });
  return { broker, native, embedded: broker.createClient() };
}

test("Apache Node producer and embedded consumer agree on compressed batches, IDs and metadata", async (t) => {
  const { broker, native, embedded } = await open(t);
  for (const compressionType of ["None", "Zlib", "LZ4", "ZSTD", "SNAPPY"]) {
    const topic = "orders-" + compressionType;
    const c = await embedded.subscribe({ topic, subscription: "local" });
    const p = await native.createProducer({
      topic,
      compressionType,
      producerName: "native",
      batchingMaxPublishDelayMs: 50,
      sendTimeoutMs: 3000,
    });
    const messages = Array.from({ length: 5 }, (_, i) => ({
      data: Buffer.from(("some repeated data " + i + " ").repeat(200)),
      partitionKey: "k" + i,
      properties: { number: String(i) },
      eventTimestamp: 1700000000000 + i,
    }));
    const ids = await Promise.all(messages.map((msg) => p.send(msg)));
    assert.equal(broker.topicStats(topic).entries, 1);
    for (const [index, sent] of messages.entries()) {
      const m = await c.receive(2000);
      assert.deepEqual(m.data, sent.data);
      assert.equal(m.producerName, "native");
      assert.deepEqual(m.properties, sent.properties);
      assert.equal(m.partitionKey, sent.partitionKey);
      assert.equal(m.eventTimestamp, sent.eventTimestamp);
      assert.equal(m.id.batchIndex, index);
      assert.equal(
        ids[index].toString(),
        "(" + m.id.ledgerId + ",0,-1," + index + ")",
      );
      await c.acknowledge(m);
    }
    await c.close();
    await p.close();
  }
});

test("Apache batch index acknowledgments survive a broker restart", async () => {
  const dir = await mkdtemp(join(tmpdir(), "pulsar-native-"));
  const options = { port: 0, dataDirectory: dir };
  const topic = "events";
  const subscription = {
    topic,
    subscription: "warehouse",
    subscriptionInitialPosition: "Earliest",
    batchIndexAckEnabled: true,
  };
  async function run(restart) {
    const broker = createPulsarServer(options);
    const { serviceUrl } = await broker.listen();
    const native = new Pulsar.Client({
      serviceUrl,
      operationTimeoutSeconds: 4,
      logLevel: Pulsar.LogLevel.WARN,
    });
    try {
      if (!restart) {
        const p = await native.createProducer({
          topic,
          batchingMaxPublishDelayMs: 50,
        });
        await Promise.all(
          ["a", "b", "c"].map((s) => p.send({ data: Buffer.from(s) })),
        );
        await p.close();
      }
      const c = await native.subscribe(subscription);
      if (!restart) {
        const a = await c.receive(2000);
        await c.receive(2000);
        const last = await c.receive(2000);
        await c.acknowledge(a);
        await c.acknowledge(last);
      } else {
        const b = await c.receive(2000);
        assert.equal(b.getData().toString(), "b");
        assert.equal(b.getRedeliveryCount(), 1);
        await c.acknowledge(b);
      }
      await c.close();
      assert.equal(
        broker.topicStats(topic).subscriptions[0].msgBacklog,
        restart ? 0 : 1,
      );
    } finally {
      await native.close();
      await broker.close();
    }
  }
  try {
    await run(false);
    await run(true);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("Apache client discovers partitions and consumes embedded records with token authentication", async (t) => {
  const { native, broker, embedded } = await open(t, {
    token: "local-test-token",
  });
  const topic = "acme/default/orders";
  broker.createPartitionedTopic(topic, 3);
  assert.deepEqual(
    (await native.getPartitionsForTopic(topic)).sort(),
    await embedded.getPartitionsForTopic(topic),
  );
  const c = await native.subscribe({
    topic,
    subscription: "partitions",
    subscriptionType: "Shared",
    subscriptionInitialPosition: "Earliest",
  });
  const p = await embedded.createProducer({ topic });
  for (let i = 0; i < 6; i++) {
    await p.send({ data: Buffer.of(i, 255), properties: { source: "node" } });
  }
  const seen = new Set();
  for (let i = 0; i < 6; i++) {
    const m = await c.receive(2000);
    const [value, end] = m.getData();
    assert.equal(end, 255);
    assert.ok(m.getTopicName().endsWith("-partition-" + (value % 3)));
    assert.equal(m.getProperties().source, "node");
    seen.add(value);
    await c.acknowledge(m);
  }
  assert.equal(seen.size, 6);
  await c.close();
  for (const name of broker.listTopics()) {
    assert.equal(broker.topicStats(name).subscriptions[0].msgBacklog, 0);
  }
});

test("Debezium's native client path publishes to a reader and an embedded consumer", async (t) => {
  const { native, embedded, broker } = await open(t, {}, false);
  const sink = new PulsarServerSink({
    client: native,
    producerConfig: { producerName: "debezium" },
  });
  t.after(() => sink.close());
  sink.start();
  const event = new SourceRecord({
    sourcePartition: { server: "east" },
    sourceOffset: { lsn: 23 },
    topic: "records",
    key: "42",
    value: '{"id":42}',
    headers: [{ key: "kind", value: "order" }],
  });
  await sink.writeBatch([event]);
  const reader = await native.createReader({
    topic: "records",
    startMessageId: Pulsar.MessageId.earliest(),
  });
  const fromWire = await reader.readNext(2000);
  assert.equal(fromWire.getData().toString(), event.value);
  const sub = await embedded.subscribe({
    topic: "records",
    subscription: "local",
    subscriptionInitialPosition: "Earliest",
  });
  const result = await sub.receive(2000);
  assert.equal(result.partitionKey, event.key);
  assert.equal(result.properties.kind, "order");
  assert.deepEqual(result.data, fromWire.getData());
  await sub.acknowledge(result);
  await reader.close();
  assert.equal(broker.topicStats("records").subscriptions.length, 1);
  await sink.close();
});

test("Apache consumers route KeyShared messages by automatic and explicit hash ranges", async (t) => {
  const { native, embedded, broker } = await open(t);
  const topic = "events";
  const subscriptionType = "KeyShared";
  const p = await embedded.createProducer({ topic });
  for (const sticky of [false, true]) {
    const subscription = sticky ? "ranges" : "automatic";
    const listen = (consumerName, start, end) =>
      native.subscribe({
        topic,
        subscription,
        subscriptionType,
        consumerName,
        ...(sticky
          ? {
              keySharedPolicy: {
                keyShareMode: "Sticky",
                stickyRanges: [{ start, end }],
              },
            }
          : {}),
      });
    const first = await listen("a", 32768, 65535);
    const second = await listen("b", 0, 32767);
    for (let i = 0; i < 8; i++) {
      await p.send({ data: "sample" + i, partitionKey: "key-" + i });
    }
    const keys = await Promise.all(
      [first, second].map(async (consumer) => {
        const received = [];
        for (let i = 0; i < 4; i++) {
          const msg = await consumer.receive(2000);
          received.push(msg.getPartitionKey());
          await consumer.acknowledge(msg);
        }
        await consumer.close();
        return received;
      }),
    );
    const lower = ["key-1", "key-2", "key-3", "key-6"];
    const upper = ["key-0", "key-4", "key-5", "key-7"];
    assert.deepEqual(keys, sticky ? [upper, lower] : [lower, upper]);
  }
  assert.equal(
    broker.topicStats(topic).subscriptions.find((s) => s.name === "ranges")
      .msgBacklog,
    0,
  );
});

test("Apache Failover standby receives the active consumer's unacknowledged message", async (t) => {
  const { native, embedded } = await open(t);
  const options = {
    topic: "orders",
    subscription: "wh",
    subscriptionType: "Failover",
  };
  const a = await native.subscribe({ ...options, consumerName: "a" });
  const b = await native.subscribe({ ...options, consumerName: "b" });
  const producer = await embedded.createProducer({ topic: options.topic });
  await producer.send({ data: "important" });
  const sent = await a.receive(2000);
  await a.close();
  const recovered = await b.receive(2000);
  assert.deepEqual(recovered.getData(), sent.getData());
  assert.equal(recovered.getRedeliveryCount(), 1);
  await b.acknowledge(recovered);
  await b.close();
});

test("an Apache Failover consumer takes over a partially acknowledged embedded delivery", async (t) => {
  const { native, embedded, broker } = await open(t);
  const topic = "handoff";
  const options = {
    topic,
    subscription: "workers",
    subscriptionType: "Failover",
  };
  const old = await embedded.subscribe({ ...options, consumerName: "b" });
  const p = await native.createProducer({
    topic,
    batchingMaxPublishDelayMs: 50,
  });
  await Promise.all(
    ["a", "b", "c"].map((data) => p.send({ data: Buffer.from(data) })),
  );
  const batch = await old.batchReceive({
    maxMessages: 3,
    timeoutMs: 2000,
    lingerMs: 1000,
  });
  assert.equal(batch.length, 3);
  await old.acknowledgeBatch([batch[0], batch[2]]);
  const active = await native.subscribe({
    ...options,
    consumerName: "a",
    batchIndexAckEnabled: true,
  });
  const retry = await active.receive(2000);
  assert.equal(retry.getData().toString(), "b");
  assert.equal(retry.getRedeliveryCount(), 1);
  await assert.rejects(old.acknowledge(batch[1]), /pending/);
  await active.acknowledge(retry);
  await active.close();
  assert.equal(broker.topicStats(topic).subscriptions[0].msgBacklog, 0);
});
