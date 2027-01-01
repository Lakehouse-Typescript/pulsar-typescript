import assert from "node:assert/strict";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { createPulsarServer } from "pulsar-typescript";
import { crc32c, FrameReader, verifyPayload } from "../dist/frames.js";
import { parseBody } from "../dist/payload.js";
import { batch, dial, encodeFrame, Type } from "./wire.mjs";

async function open(t, options = {}) {
  const broker = createPulsarServer({
    port: 0,
    dataDirectory: ":memory:",
    ...options,
  });
  const address = await broker.listen();
  const wire = await dial(address.port);
  t.after(async () => {
    wire.socket.destroy();
    await broker.close();
  });
  return { broker, wire, address };
}

test("CRC32C test vector and arbitrary fragmentation, including multiple commands per read", () => {
  assert.equal(crc32c(Buffer.from("123456789")), 0xe3069283);
  const bytes = Buffer.from("00000009000000050812920100", "hex");
  const expected = encodeFrame({ type: Type.PING, ping: {} });
  assert.deepEqual(expected, bytes);
  const parser = new FrameReader(100);
  const commands = [];
  const add = ({ type }) => commands.push(type);
  for (const byte of bytes) {
    parser.push(Buffer.of(byte), add);
  }
  parser.push(Buffer.concat([bytes, bytes]), add);
  assert.deepEqual(commands, [Type.PING, Type.PING, Type.PING]);
});

test("incomplete commands and oversized frames close only the bad socket", async (t) => {
  const { address, wire } = await open(t);
  await wire.open();
  for (const header of ["ffffffff", "00000004", "0000000500000010ff"]) {
    const bad = await dial(address.port);
    const closed = once(bad.socket, "close");
    bad.socket.write(Buffer.from(header, "hex"));
    await closed;
  }
  assert.equal(
    (await wire.request({ type: Type.PING, ping: {} })).type,
    Type.PONG,
  );
});

test("checksums and malformed batches fail before a receipt or a partial write", async (t) => {
  const { broker, wire } = await open(t);
  await wire.open();
  await wire.producer();
  const { command, body } = batch(["one", "two"]);
  const corrupted = encodeFrame(command, body);
  corrupted[corrupted.length - 1] ^= 1;
  wire.socket.write(corrupted);
  const error = (await wire.next()).command;
  assert.equal(error.type, Type.SEND_ERROR);
  assert.equal(error.sendError.error, 9);
  assert.equal(
    (await wire.request(command, body.subarray(0, -1))).type,
    Type.SEND_ERROR,
  );
  assert.equal(broker.topicStats("orders").messages, 0);
  assert.equal(
    (await wire.request(command, body)).sendReceipt.messageId.entryId,
    0n,
  );
  assert.equal(broker.topicStats("orders").messages, 2);
});

test("FLOW controls delivery and ACK receipts follow persisted individual and cumulative progress", async (t) => {
  const { broker, wire } = await open(t);
  await wire.open();
  const p = await broker.createClient().createProducer({ topic: "events" });
  for (const data of ["a", "b", "c"]) {
    await p.send({ data });
  }
  const consumerId = 42n;
  const sub = await wire.request({
    type: Type.SUBSCRIBE,
    subscribe: {
      topic: "events",
      subscription: "local",
      requestId: 1n,
      consumerId,
      initialPosition: 1,
      subType: 0,
    },
  });
  assert.equal(sub.type, Type.SUCCESS);
  const flow = (n) =>
    wire.socket.write(
      encodeFrame({ type: Type.FLOW, flow: { consumerId, messagePermits: n } }),
    );
  assert.equal(
    (await wire.request({ type: Type.PING, ping: {} })).type,
    Type.PONG,
  );
  flow(1);
  const first = await wire.next();
  assert.equal(parseBody(verifyPayload(first.body)).data.toString(), "a");
  assert.equal(
    (await wire.request({ type: Type.PING, ping: {} })).type,
    Type.PONG,
  );
  const ack = (messageId, ackType, requestId) =>
    wire.request({
      type: Type.ACK,
      ack: { consumerId, requestId, ackType, messageId: [messageId] },
    });
  const receipt = await ack(first.command.message.messageId, 0, 9n);
  assert.equal(receipt.ackResponse.requestId, 9n);
  assert.equal(broker.topicStats("events").subscriptions[0].msgBacklog, 2);
  flow(2);
  await wire.next();
  const last = await wire.next();
  assert.equal(last.command.message.messageId.entryId, 2n);
  assert.equal(
    (await ack(last.command.message.messageId, 1, 10n)).type,
    Type.ACK_RESPONSE,
  );
  assert.equal(broker.topicStats("events").subscriptions[0].msgBacklog, 0);
});

test("a grouped ACK validates every ID before committing and intersects repeated batch masks", async (t) => {
  const { broker, wire } = await open(t);
  await wire.open();
  await wire.producer();
  for (const [sequence, values] of [
    [0n, ["a", "b"]],
    [2n, ["c", "d", "e"]],
  ]) {
    const { command, body } = batch(values, sequence);
    assert.equal((await wire.request(command, body)).type, Type.SEND_RECEIPT);
  }
  const consumerId = 42n;
  const config = { topic: "orders", subscription: "grouped" };
  await wire.request({
    type: Type.SUBSCRIBE,
    subscribe: {
      ...config,
      requestId: 1n,
      consumerId,
      initialPosition: 1,
      subType: 0,
    },
  });
  wire.socket.write(
    encodeFrame({ type: Type.FLOW, flow: { consumerId, messagePermits: 5 } }),
  );
  const first = (await wire.next()).command.message.messageId;
  const second = (await wire.next()).command.message.messageId;
  let requestId = 2n;
  const ack = async (messageId, ackType = 0) => {
    const response = await wire.request({
      type: Type.ACK,
      ack: { consumerId, requestId: ++requestId, ackType, messageId },
    });
    assert.equal(response.ackResponse.requestId, requestId);
    return response.ackResponse;
  };
  const stats = () => broker.topicStats("orders").subscriptions[0];
  for (const invalid of [
    { ...second, ledgerId: 999n },
    { ...second, ackSet: [1n, 2n] },
  ]) {
    assert.ok((await ack([first, invalid])).error);
    assert.equal(stats().msgBacklog, 2);
    assert.equal(stats().unackedMessages, 2);
  }
  assert.ok((await ack([first, second], 1)).error);
  assert.equal(stats().msgBacklog, 2);
  const selected = [
    first,
    { ...first, ackSet: [1n] },
    { ...second, ackSet: [6n] },
    { ...second, ackSet: [3n] },
  ];
  assert.equal((await ack(selected)).error, undefined);
  assert.equal((await ack(selected)).error, undefined);
  assert.equal(stats().msgBacklog, 1);
  await wire.request({
    type: Type.CLOSE_CONSUMER,
    closeConsumer: { consumerId, requestId: ++requestId },
  });
  const local = await broker.createClient().subscribe(config);
  const pending = await local.receive(1000);
  assert.equal(pending.data.toString(), "d");
  assert.equal(pending.redeliveryCount, 1);
  await local.acknowledge(pending);
  assert.equal(stats().msgBacklog, 0);
});

test("Failover revokes buffered batch members and transfers only pending indexes", async (t) => {
  const { broker, wire } = await open(t);
  await wire.open();
  await wire.producer();
  const { command, body } = batch(["a", "b", "c"]);
  await wire.request(command, body);
  const client = broker.createClient();
  const options = {
    topic: "orders",
    subscription: "fo",
    subscriptionType: "Failover",
    subscriptionInitialPosition: "Earliest",
  };
  const original = await client.subscribe({ ...options, consumerName: "b" });
  await original.acknowledge(await original.receive(1000));
  const second = await original.receive(1000);
  const primary = await client.subscribe({ ...options, consumerName: "a" });
  await assert.rejects(original.acknowledge(second), /pending/);
  await assert.rejects(original.receive(20), { name: "ReceiveTimeoutError" });
  const retry = await primary.batchReceive({
    maxMessages: 2,
    timeoutMs: 1000,
    lingerMs: 1000,
  });
  assert.deepEqual(
    retry.map((m) => m.data.toString()),
    ["b", "c"],
  );
  assert.deepEqual(
    retry.map((m) => m.redeliveryCount),
    [1, 1],
  );
  await primary.acknowledgeBatch(retry);
  assert.equal(broker.topicStats("orders").subscriptions[0].msgBacklog, 0);
});

test("batch acknowledgments cross the 64-bit word boundary and intersect on retry", async (t) => {
  const { broker, wire } = await open(t);
  await wire.open();
  await wire.producer();
  const { command, body } = batch(
    Array.from({ length: 70 }, (_, i) => String(i)),
  );
  assert.equal((await wire.request(command, body)).type, Type.SEND_RECEIPT);
  const client = broker.createClient();
  const options = {
    topic: "orders",
    subscription: "work",
    subscriptionInitialPosition: "Earliest",
  };
  const c = await client.subscribe(options);
  for (let i = 0; i < 70; i++) {
    const msg = await c.receive(2000);
    assert.equal(msg.id.batchIndex, i);
    if (i !== 63 && i !== 65) {
      await c.acknowledge(msg);
    }
  }
  await c.close();
  const retry = await client.subscribe(options);
  const first = await retry.receive(1000);
  const second = await retry.receive(1000);
  assert.equal(first.id.batchIndex, 63);
  assert.equal(second.id.batchIndex, 65);
  await retry.acknowledge(second);
  retry.negativeAcknowledge(first);
  const last = await retry.receive(1000);
  assert.equal(last.id.batchIndex, 63);
  await retry.acknowledge(last);
  assert.equal(broker.topicStats("orders").subscriptions[0].msgBacklog, 0);
});

test("failed authentication precedes lookup and token authentication covers both listeners", async (t) => {
  const { address, wire } = await open(t, {
    adminPort: 0,
    token: "local-test",
  });
  const bad = await dial(address.port);
  const failed = await bad.request({
    type: Type.CONNECT,
    connect: {
      protocolVersion: 21,
      clientVersion: "test",
      authMethodName: "token",
      authData: Buffer.from("incorrect"),
    },
  });
  assert.equal(failed.error.error, 3);
  bad.socket.destroy();
  await wire.open("local-test");
  const lookup = await wire.request({
    type: Type.LOOKUP,
    lookupTopic: { topic: "orders", requestId: 8n },
  });
  assert.equal(lookup.lookupTopicResponse.brokerServiceUrl, address.serviceUrl);
  const url = address.adminUrl + "/healthz";
  assert.equal((await fetch(url)).status, 401);
  assert.equal(
    (await fetch(url, { headers: { authorization: "Bearer local-test" } }))
      .status,
    200,
  );
});

test("admin operations expose the same partition metadata and backlogs as TCP", async (t) => {
  const { address, broker, wire } = await open(t, { adminPort: 0 });
  await wire.open();
  const base = address.adminUrl + "/admin/v2/persistent/acme/cdc";
  const partitions = base + "/orders/partitions";
  const put = (body) => fetch(partitions, { method: "PUT", body });
  assert.equal((await put("bad")).status, 400);
  assert.equal((await put("0")).status, 400);
  assert.equal((await put("2")).status, 204);
  assert.equal((await put("2")).status, 400);
  assert.deepEqual(await (await fetch(partitions)).json(), { partitions: 2 });
  const cmd = await wire.request({
    type: Type.PARTITIONED_METADATA,
    partitionMetadata: { requestId: 1n, topic: "acme/cdc/orders" },
  });
  assert.equal(cmd.partitionMetadataResponse.partitions, 2);
  assert.deepEqual(
    await (await fetch(base)).json(),
    broker.listTopics("acme/cdc"),
  );
  assert.equal((await fetch(base + "/unknown/stats")).status, 404);
  const client = broker.createClient();
  await client.subscribe({ topic: "acme/cdc/orders", subscription: "read" });
  const p = await client.createProducer({ topic: "acme/cdc/orders" });
  await p.send({ data: "one" });
  const stats = await (await fetch(base + "/orders-partition-0/stats")).json();
  assert.equal(stats.subscriptions.read.msgBacklog, 1);
  assert.deepEqual(
    await (await fetch(base + "/orders-partition-1/subscriptions")).json(),
    ["read"],
  );
});

test("a failed bind can be retried and an idle connection closes with the server", async (t) => {
  const a = await open(t);
  const second = createPulsarServer({
    port: a.address.port,
    dataDirectory: ":memory:",
  });
  t.after(() => second.close());
  await assert.rejects(second.listen(), { code: "EADDRINUSE" });
  await a.broker.close();
  await delay(1);
  const [addr, again] = await Promise.all([second.listen(), second.listen()]);
  assert.deepEqual(addr, again);
  assert.equal(addr.port, a.address.port);
});

test("embedded seek resumes at a specific batch index", async (t) => {
  const { broker, wire } = await open(t);
  await wire.open();
  await wire.producer();
  const { command, body } = batch(["one", "two", "three"]);
  await wire.request(command, body);
  const consumer = await broker.createClient().subscribe({
    topic: "orders",
    subscription: "seek",
    subscriptionInitialPosition: "Earliest",
  });
  await consumer.receive(1000);
  const second = await consumer.receive(1000);
  await consumer.acknowledgeCumulative(second);
  await consumer.seek(second.id);
  const resumed = await consumer.receive(1000);
  assert.deepEqual(resumed.id, second.id);
  assert.equal(resumed.data.toString(), "two");
  await consumer.acknowledge(resumed);
  const last = await consumer.receive(1000);
  assert.equal(last.data.toString(), "three");
  await consumer.acknowledge(last);
  assert.equal(broker.topicStats("orders").subscriptions[0].msgBacklog, 0);
});
