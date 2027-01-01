import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import test from "node:test";
import { createPulsarServer } from "pulsar-typescript";
import { pulsarBinding } from "pulsar-typescript/events";
import { fromKafka, toKafka } from "pulsar-typescript/kafka";
import {
  airbyteWriter,
  airbyteRecords,
  debeziumRecords,
  seaTunnelChanges,
  seaTunnelSink,
} from "pulsar-typescript/pipelines";

async function setup(t, topic = "orders") {
  const broker = createPulsarServer({ dataDirectory: ":memory:" });
  t.after(() => broker.close());
  const client = broker.createClient();
  const producer = await client.createProducer({ topic });
  const consumer = await client.subscribe({ topic, subscription: "test" });
  const exchange = async (message) => {
    await producer.send(message);
    const received = await consumer.receive(1000);
    await consumer.acknowledge(received);
    return received;
  };
  return { broker, producer, consumer, exchange };
}

test("contract messages carry application headers, wide integers, text and raw bytes", async (t) => {
  const { exchange } = await setup(t, "tenant/events/orders");
  const codec = pulsarBinding({
    topic: (address) => "tenant/events/" + address,
    partitionKey: () => "",
  });
  const message = {
    address: "orders",
    headers: { version: 3, tags: ["a", "b"] },
    contentType: "application/cloudevents+json",
    messageId: "created",
    payload: { id: 9007199254740993n },
  };
  const encoded = codec.encode(message);
  assert.equal(encoded.topic, "persistent://tenant/events/orders");
  const received = await exchange(encoded);
  assert.equal(received.partitionKey, "");
  assert.deepEqual(codec.decode(received), message);
  for (const [contentType, payload] of [
    ["text/plain; charset=utf-8", "orders"],
    ["application/octet-stream", Buffer.from([0, 255])],
  ]) {
    const event = { ...message, contentType, payload };
    assert.deepEqual(codec.decode(await exchange(codec.encode(event))), event);
  }
  assert.throws(
    () => codec.encode({ ...message, payload: { price: Infinity } }),
    /finite/,
  );
  assert.throws(
    () => codec.encode({ ...message, payload: Buffer.from("data") }),
    /binary/,
  );
  assert.throws(
    () => codec.encode({ ...message, payload: Number.MAX_SAFE_INTEGER + 1 }),
    /bigint/,
  );
  assert.throws(
    () =>
      codec.decode({
        ...received,
        properties: { "asyncapi.address": "other" },
      }),
    /topic/,
  );
  assert.throws(
    () =>
      codec.decode({
        ...received,
        properties: { ...received.properties, "asyncapi.headers": "[]" },
      }),
    /header map/,
  );
});

test("Kafka conversion preserves binary keys, duplicate headers, offsets and null versus empty bytes", async (t) => {
  const { exchange } = await setup(t);
  const input = {
    topic: "orders.change",
    partition: 2,
    offset: 9007199254740997n,
    timestamp: 0n,
    key: Buffer.from([0xff, 0]),
    value: null,
    headers: [
      { key: "h", value: Buffer.from([0, 255]) },
      { key: "h", value: null },
      { key: "h", value: Buffer.alloc(0) },
    ],
  };
  const message = await exchange(fromKafka(input));
  assert.equal(message.nullValue, true);
  assert.deepEqual(toKafka(message), input);
  const empty = { ...input, key: null, value: Buffer.alloc(0), timestamp: -1n };
  assert.deepEqual(toKafka(await exchange(fromKafka(empty))), empty);
  const plain = toKafka(
    await exchange({
      partitionKey: "é",
      data: "event",
      properties: { trace: "a" },
      eventTimestamp: 123,
    }),
  );
  assert.deepEqual(plain, {
    key: Buffer.from("é"),
    value: Buffer.from("event"),
    headers: [{ key: "trace", value: Buffer.from("a") }],
    timestamp: 123n,
  });
  assert.throws(
    () =>
      toKafka({
        ...message,
        properties: { "pulsar.kafka.v1": '{"headers":[["h","?"]]}' },
      }),
    /encoding/,
  );
});

test("Airbyte flushes after every interval and keeps control of a failed or canceled write", async (t) => {
  const { producer, consumer } = await setup(t);
  const record = {
    stream: "orders",
    namespace: null,
    emitted_at: 12,
    data: { id: 8 },
    meta: { changes: [] },
  };
  const activity = [];
  const writer = airbyteWriter(
    {
      send: (message) => {
        activity.push("send");
        return producer.send(message);
      },
      flush: () => {
        activity.push("flush");
        return producer.flush();
      },
    },
    (r) => ({ partitionKey: String(r.data.id) }),
  );
  const signal = new AbortController().signal;
  async function* rows(r) {
    yield r;
  }
  await writer(rows(record), signal);
  assert.deepEqual(activity, ["send", "flush"]);
  await consumer.processBatch(
    (messages) => {
      assert.equal(messages[0].eventTimestamp, 12);
      assert.equal(messages[0].partitionKey, "8");
      assert.deepEqual([...airbyteRecords(messages)], [record]);
    },
    { maxMessages: 1, signal },
  );
  assert.deepEqual(getEventListeners(signal, "abort"), []);
  await assert.rejects(
    writer(rows({ ...record, file_reference: {} }), signal),
    /inline row/,
  );
  await assert.rejects(writer(rows(record), AbortSignal.abort()), {
    name: "AbortError",
  });
  await producer.close();
  await assert.rejects(writer(rows(record), signal), /closed/);
  assert.deepEqual(activity, ["send", "flush", "send"]);
});

test("change records preserve row kinds, large integers, keys and tombstones", async (t) => {
  const { producer, consumer, exchange } = await setup(t, "shop/cdc/orders");
  const row = { id: 9007199254740997n, kind: "user field" };
  const sink = seaTunnelSink(producer, (r) => ({ partitionKey: String(r.id) }));
  const kind = "DELETE";
  await sink(row, { kind, signal: new AbortController().signal });
  const m = await consumer.receive(1000);
  class Change {
    constructor(row, kind) {
      this.row = row;
      this.kind = kind;
    }
  }
  assert.deepEqual([...seaTunnelChanges([m], Change)], [new Change(row, kind)]);
  await consumer.acknowledge(m);
  const tombstone = await exchange({
    data: Buffer.alloc(0),
    partitionKey: "10",
    properties: { source: "shop" },
  });
  assert.deepEqual(
    [...debeziumRecords([tombstone])],
    [
      {
        topic: "orders",
        partition: 0,
        offset: 1n,
        key: "10",
        value: null,
        headers: { source: "shop" },
      },
    ],
  );
  assert.throws(() => [...seaTunnelChanges([tombstone], Change)], /row kind/);
});
