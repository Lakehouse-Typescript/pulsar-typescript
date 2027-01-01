import test from "node:test";
import assert from "node:assert/strict";
import { compileAsyncApi } from "asyncapi-typescript";
import {
  cloudEvent,
  toStructuredObject,
  fromStructuredObject,
  decodeStructured,
} from "cloudevents-typescript";
import { createKafkaTestBroker } from "kafka-platform/testing";
import { createPulsarServer } from "pulsar-typescript";
import { pulsarBinding } from "pulsar-typescript/events";
import { fromKafka, toKafka } from "pulsar-typescript/kafka";

test("AsyncAPI validates a structured CloudEvent across a partitioned topic", async (t) => {
  const server = createPulsarServer({ dataDirectory: ":memory:" });
  t.after(() => server.close());
  const client = server.createClient();
  const channel = { $ref: "#/channels/orders" };
  const contract = compileAsyncApi({
    asyncapi: "3.0.0",
    info: { title: "Order status", version: "1.0.0" },
    channels: {
      orders: {
        address: "orders/{region}",
        parameters: { region: { enum: ["eu", "us"] } },
        messages: {
          Created: {
            contentType: "application/cloudevents+json",
            correlationId: { location: "$message.payload#/id" },
            payload: {
              type: "object",
              required: ["id", "specversion", "source", "type", "data_base64"],
            },
            headers: {
              type: "object",
              required: ["attempt"],
              properties: { attempt: { type: "integer" } },
            },
          },
        },
      },
    },
    operations: {
      send: { action: "send", channel },
      read: { action: "receive", channel },
    },
  });
  const api = contract.bind(
    pulsarBinding({
      topic: (address) => "shop/events/" + address.replace("/", "."),
      partitionKey: (message) => message.payload.partitionkey,
    }),
  );
  const event = cloudEvent({
    source: "/shop",
    id: "evt-101",
    type: "order.created",
    extensions: { partitionkey: "customer-9" },
    data: new Uint8Array([0, 2, 255]),
  });
  const input = {
    parameters: { region: "eu" },
    headers: { attempt: 2 },
    payload: toStructuredObject(event),
  };
  const topic = "shop/events/orders.eu";
  server.createPartitionedTopic(topic, 3);
  const c = await client.subscribe({ topic, subscription: "validate" });
  const p = await client.createProducer({ topic });
  const send = (message) => {
    assert.equal(message.topic, p.topic);
    return p.send(message);
  };
  await assert.rejects(
    api.publish("send", { ...input, headers: { attempt: "oops" } }, send),
    /integer/,
  );
  await api.publish("send", input, send);
  assert.equal(
    await c.processBatch(
      async (messages) => {
        assert.equal(messages[0].partitionKey, "customer-9");
        assert.deepEqual(decodeStructured(messages[0].data), event);
        const count = await api.consume("read", messages, (message) => {
          assert.equal(message.correlationId, "evt-101");
          assert.deepEqual(message.parameters, { region: "eu" });
          assert.deepEqual(message.headers, input.headers);
          assert.equal(message.messageId, "Created");
          assert.deepEqual(fromStructuredObject(message.payload), event);
        });
        assert.equal(count, 1);
      },
      { maxMessages: 1, timeoutMs: 1000 },
    ),
    1,
  );
});

test("kafka-platform to Pulsar and back preserves opaque keys, ordered headers, tombstones and empty values", async (t) => {
  const kafka = await createKafkaTestBroker({
    brokerOptions: { offsetsTopicPartitions: 1 },
  });
  const server = createPulsarServer({ dataDirectory: ":memory:" });
  const client = kafka.client();
  const readers = [];
  t.after(async () => {
    try {
      for (const consumer of readers) {
        await consumer.close();
      }
    } finally {
      await kafka.close();
      await server.close();
    }
  });
  const topics = ["source", "result"].map((name) => ({
    name,
    numPartitions: 2,
    replicationFactor: 1,
  }));
  const created = await client.createTopics({ topics });
  assert.ok(created.topics.every((t) => t.errorCode === 0));
  const read = async (topic) => {
    const c = client.consumer({
      groupId: "reader-" + topic,
      autoOffsetReset: "earliest",
      enableAutoCommit: false,
      fetchMaxWaitMs: 30,
    });
    readers.push(c);
    await c.assign([{ topic, partition: 1 }]);
    const records = [];
    const signal = AbortSignal.timeout(6000);
    while (records.length < 3) {
      records.push(...(await c.poll({ signal })));
    }
    return records;
  };
  const headers = [
    { key: "dup", value: Buffer.from([255, 0, 124]) },
    { key: "dup", value: null },
    { key: "dup", value: "" },
  ];
  await client.send({
    topic: "source",
    messages: [null, Buffer.alloc(0), "order"].map((value, index) => ({
      key: Buffer.from([200, 0, index]),
      value,
      partition: 1,
      timestamp: 1700000000000n + BigInt(index),
      headers,
    })),
  });
  const source = await read("source");
  const pulsar = server.createClient();
  const c = await pulsar.subscribe({
    topic: "bridge",
    subscription: "importer",
  });
  const p = await pulsar.createProducer({ topic: "bridge" });
  for (const record of source) {
    await p.send(fromKafka(record));
  }
  assert.equal(
    await c.processBatch(
      async (messages) => {
        const outbound = messages.map(toKafka);
        assert.deepEqual(
          outbound.map((m) => m.offset),
          [0n, 1n, 2n],
        );
        assert.ok(outbound.every((m) => m.topic === "source"));
        await client.send({ topic: "result", messages: outbound });
      },
      { maxMessages: 3, timeoutMs: 2000, lingerMs: 1000 },
    ),
    3,
  );
  const result = await read("result");
  const project = ({ partition, offset, key, value, headers, timestamp }) => ({
    partition,
    offset,
    key,
    value,
    headers,
    timestamp,
  });
  assert.deepEqual(result.map(project), source.map(project));
});
