import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createPulsarServer } from "pulsar-typescript";
import {
  checkpointBatch,
  outputSequence,
  pulsarPosition,
  pulsarRanges,
} from "pulsar-typescript/checkpoints";
import { batch, dial, Type } from "./wire.mjs";

const topic = "orders",
  subscription = "archive";

test("output sequences give each change a distinct stable ID within its source offset", () => {
  assert.equal(outputSequence(4n, 0), 8n);
  assert.equal(outputSequence(4n, 1), 9n);
  assert.equal(outputSequence(5n, 0), 10n);
  assert.equal(outputSequence(9007199254740993n, 3, 4), 36028797018963975n);
  assert.throws(() => outputSequence(2n, 2), /output index/);
  assert.throws(() => outputSequence(0n, 0, 0), /outputs per message/);
  assert.throws(() => outputSequence(-1n, 0), /source offset/);
  assert.throws(() => outputSequence(1n << 62n, 0), /sequence range/);
});
const options = {
  topic,
  subscription,
  subscriptionInitialPosition: "Earliest",
};
const take = (maxMessages) => ({
  maxMessages,
  lingerMs: 1000,
  timeoutMs: 1000,
});

async function session(t, extra = {}) {
  const broker = createPulsarServer({ dataDirectory: ":memory:" });
  t.after(() => broker.close());
  const client = broker.createClient();
  const producer = await client.createProducer({ topic });
  const consumer = await client.subscribe({ ...options, ...extra });
  return { broker, client, producer, consumer };
}

test("processBatch keeps work pending until commit and releases every failed delivery", async (t) => {
  const { broker, consumer, producer } = await session(t);
  for (const data of ["a", "b", "c"]) {
    await producer.send({ data });
  }
  const stats = () => broker.topicStats(topic).subscriptions[0];
  let first;
  await assert.rejects(
    consumer.processBatch(async (messages) => {
      first = checkpointBatch(messages);
      assert.deepEqual(
        messages.map((m) => m.offset),
        [0n, 1n],
      );
      assert.equal(stats().msgBacklog, 3);
      assert.equal(stats().unackedMessages, 2);
      await assert.rejects(consumer.receive(1), /active/);
      await assert.rejects(
        consumer.processBatch(() => {}),
        /idle/,
      );
      await assert.rejects(consumer.acknowledge(messages[0]), /active/);
      assert.throws(() => consumer.negativeAcknowledge(messages[0]), /active/);
      throw new Error("sink failed");
    }, take(2)),
    /sink failed/,
  );
  assert.equal(stats().unackedMessages, 0);
  assert.equal(
    await consumer.processBatch((messages) => {
      assert.deepEqual(checkpointBatch(messages), first);
      assert.notEqual(checkpointBatch(messages, "v2").digest, first.digest);
      assert.deepEqual(
        messages.map((m) => m.redeliveryCount),
        [1, 1],
      );
    }, take(2)),
    2,
  );
  assert.equal(stats().msgBacklog, 1);
  assert.equal(
    await consumer.processBatch(() => {}, { timeoutMs: 1000, lingerMs: 5 }),
    1,
  );
  assert.equal(await consumer.processBatch(assert.fail, { timeoutMs: 5 }), 0);
  assert.equal(stats().msgBacklog, 0);
});

test("canceling an idle or partially full batch leaves the next delivery available", async (t) => {
  const { consumer, producer, broker } = await session(t);
  const controller = new AbortController();
  const pending = consumer.receive(0, controller.signal);
  controller.abort(new Error("stop waiting"));
  await assert.rejects(pending, /stop waiting/);
  await producer.send({ data: "pending" });
  const collecting = new AbortController();
  const result = consumer.processBatch(assert.fail, {
    ...take(2),
    signal: collecting.signal,
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(broker.topicStats(topic).subscriptions[0].unackedMessages, 1);
  collecting.abort(new Error("pipeline canceled"));
  await assert.rejects(result, /pipeline canceled/);
  const committing = new AbortController();
  await assert.rejects(
    consumer.processBatch(() => committing.abort(), {
      ...take(1),
      signal: committing.signal,
    }),
    { name: "AbortError" },
  );
  const open = await consumer.receive(1000);
  assert.equal(open.data.toString(), "pending");
  assert.equal(open.redeliveryCount, 2);
  await assert.rejects(consumer.processBatch(assert.fail), /idle/);
  await consumer.acknowledge(open);
  await assert.rejects(
    consumer.processBatch(assert.fail, { maxMessages: 0 }),
    /batch limit/,
  );
});

test("an expired lease cannot acknowledge its successor", async (t) => {
  const { consumer, producer } = await session(t, { ackTimeoutMs: 15 });
  await producer.send({ data: "a" });
  await assert.rejects(
    consumer.processBatch(() => delay(35), take(1)),
    /expired/,
  );
  const msg = await consumer.receive(1000);
  assert.equal(msg.redeliveryCount, 1);
  await consumer.acknowledge(msg);
});

test("manual batches commit sparse native indexes and preserve buffered messages", async (t) => {
  const broker = createPulsarServer({ port: 0, dataDirectory: ":memory:" });
  t.after(() => broker.close());
  const wire = await dial((await broker.listen()).port);
  t.after(() => wire.socket.destroy());
  await wire.open();
  await wire.producer();
  const { command, body } = batch(
    Array.from({ length: 68 }, (_, i) => String(i)),
  );
  await wire.request(command, body);
  const consumer = await broker.createClient().subscribe(options);
  const received = await consumer.batchReceive(take(66));
  assert.equal(received.length, 66);
  await assert.rejects(consumer.batchReceive(take(1)), /idle/);
  const selected = received.filter((m) => ![1, 64].includes(m.id.batchIndex));
  await consumer.acknowledgeBatch([received[65], ...selected.reverse()]);
  await assert.rejects(
    consumer.acknowledgeBatch([received[1], received[65]]),
    /expired/,
  );
  const buffered = await consumer.receive(1000);
  assert.equal(buffered.id.batchIndex, 66);
  await consumer.acknowledgeBatch([buffered]);
  consumer.negativeAcknowledge(received[1]);
  const retry = await consumer.batchReceive(take(3));
  assert.deepEqual(
    retry.map((m) => m.id.batchIndex),
    [1, 64, 67],
  );
  await consumer.acknowledgeBatch(retry);
  await consumer.acknowledgeBatch([]);
  assert.deepEqual(await consumer.batchReceive({ timeoutMs: 5 }), []);
  assert.equal(broker.topicStats(topic).subscriptions[0].msgBacklog, 0);
});

test("manual batches validate every receipt across partitions before updating progress", async (t) => {
  const { broker, client, producer, consumer } = await session(t);
  await producer.send({ data: "unrelated" });
  const foreign = await consumer.receive(1000);
  const partitioned = "events";
  broker.createPartitionedTopic(partitioned, 2);
  const p = await client.createProducer({ topic: partitioned });
  const c = await client.subscribe({ ...options, topic: partitioned });
  await p.send({ data: "zero" });
  await p.send({ data: "one" });
  const messages = await c.batchReceive(take(2));
  const backlogs = () =>
    broker
      .listTopics()
      .filter((name) => name.includes("events-partition-"))
      .map((name) => broker.topicStats(name).subscriptions[0].msgBacklog);
  await assert.rejects(c.acknowledgeBatch([...messages, foreign]), /expired/);
  assert.deepEqual(backlogs(), [1, 1]);
  await c.acknowledgeBatch(messages);
  assert.deepEqual(backlogs(), [0, 0]);
  await consumer.acknowledge(foreign);
  await c.close();
  await assert.rejects(c.acknowledgeBatch([]), /closed/);
});

test("partition ranges reject mixed topics, gaps, reordering and repeats", async (t) => {
  const { broker, client, producer, consumer } = await session(t);
  await producer.send({ data: "other" });
  const other = await consumer.receive(1000);
  broker.createPartitionedTopic("events", 2);
  const p = await client.createProducer({ topic: "events" });
  const c = await client.subscribe({ ...options, topic: "events" });
  for (let i = 0; i < 6; i++) {
    await p.send({ data: String(i) });
  }
  assert.equal(
    await c.processBatch((messages) => {
      const ranges = [0, 1].map((partition) => ({
        partition,
        from: 0n,
        to: 3n,
      }));
      assert.deepEqual(checkpointBatch(messages).ranges, ranges);
      const part = messages.filter((m) => m.id.partition === 1);
      assert.deepEqual(pulsarPosition(part[1]), {
        topic: "persistent://public/default/events",
        partition: 1,
        offset: 1n,
      });
      assert.throws(
        () => pulsarRanges([part[0], other]),
        /single Pulsar topic/,
      );
      assert.throws(() => pulsarRanges([part[0], part[2]]), /Expected offset/);
      assert.throws(() => pulsarRanges([part[1], part[0]]), /Expected offset/);
      assert.throws(() => pulsarRanges([part[0], part[0]]), /Expected offset/);
      assert.throws(
        () => pulsarRanges(part.slice(1), new Map()),
        /Expected offset/,
      );
      assert.deepEqual(pulsarRanges(part.slice(1), new Map([[1, 1n]])), [
        { partition: 1, from: 1n, to: 3n },
      ]);
    }, take(6)),
    6,
  );
});

test("a legacy log upgrades once, with contiguous offsets through a partial batch, trim and restart", async (t) => {
  const dataDirectory = await mkdtemp(join(tmpdir(), "pulsar-migration-"));
  let server = createPulsarServer({ dataDirectory, port: 0 });
  t.after(async () => {
    await server.close();
    await rm(dataDirectory, { recursive: true, force: true });
  });
  const { port } = await server.listen();
  const wire = await dial(port);
  await wire.open();
  await wire.producer();
  for (const [seq, values] of [
    [0n, ["A", "B", "C"]],
    [3n, ["D", "E"]],
  ]) {
    const { command, body } = batch(values, seq);
    assert.equal((await wire.request(command, body)).type, Type.SEND_RECEIPT);
  }
  wire.socket.destroy();
  await server.close();
  const db = new DatabaseSync(join(dataDirectory, "pulsar.sqlite"));
  try {
    db.exec(
      "DROP INDEX logical_offsets; ALTER TABLE entries DROP COLUMN first_offset; ALTER TABLE topics DROP COLUMN next_offset;",
    );
  } finally {
    db.close();
  }
  server = createPulsarServer({ dataDirectory });
  const consumer = await server.createClient().subscribe(options);
  await consumer.processBatch(([m]) => assert.equal(m.offset, 0n), take(1));
  let original;
  await assert.rejects(
    consumer.processBatch((messages) => {
      original = checkpointBatch(messages);
      assert.deepEqual(
        messages.map((m) => m.id.batchIndex),
        [1, 2],
      );
      throw new Error("lost reply");
    }, take(2)),
    /lost reply/,
  );
  await server.close();
  server = createPulsarServer({ dataDirectory });
  const c = await server.createClient().subscribe(options);
  await c.processBatch((messages) => {
    assert.deepEqual(checkpointBatch(messages), original);
    assert.deepEqual(
      messages.map((m) => m.offset),
      [1n, 2n],
    );
  }, take(2));
  await c.seekOffsets(new Map([[0, 2n]]));
  await c.processBatch(([message]) => {
    assert.equal(message.id.batchIndex, 2);
    assert.equal(message.data.toString(), "C");
  }, take(1));
  assert.equal(server.trim(topic, 0), 1);
  await assert.rejects(c.seekOffsets(new Map([[0, 2n]])), /retained history/);
  await c.processBatch(
    (messages) =>
      assert.deepEqual(
        messages.map((m) => m.offset),
        [3n, 4n],
      ),
    take(2),
  );
  assert.equal(server.trim(topic, 0), 1);
  await server.close();
  server = createPulsarServer({ dataDirectory });
  const client = server.createClient();
  const p = await client.createProducer({ topic });
  await p.send({ data: "F" });
  const last = await (await client.subscribe(options)).receive(1000);
  assert.equal(last.offset, 5n);
  assert.equal(last.id.entryId, 2n);
});

test("a failed restore leaves all partitions at the previous cursor", async (t) => {
  const { broker, client } = await session(t);
  const topic = "partitioned";
  broker.createPartitionedTopic(topic, 2);
  const p = await client.createProducer({ topic });
  const c = await client.subscribe({ ...options, topic });
  for (let i = 0; i < 6; i++) {
    await p.send({ data: String(i) });
  }
  await c.seekOffsets(
    new Map([
      [0, 1n],
      [1, 2n],
    ]),
  );
  await assert.rejects(
    c.seekOffsets(
      new Map([
        [0, 3n],
        [1, 4n],
      ]),
    ),
    /retained history/,
  );
  await assert.rejects(c.seekOffsets(new Map([[2, 0n]])), /Unknown partition/);
  await assert.rejects(
    c.seekOffsets(new Map([[0, -1n]])),
    /Invalid logical offset/,
  );
  assert.equal(
    await c.processBatch((messages) => {
      assert.deepEqual(messages.map((m) => m.data.toString()).sort(), [
        "2",
        "4",
        "5",
      ]);
    }, take(3)),
    3,
  );
  await c.seekOffsets(new Map([[0, 3n]]));
  await c.processBatch(
    (messages) =>
      assert.deepEqual(
        messages.map((m) => m.data.toString()),
        ["1", "3", "5"],
      ),
    take(3),
  );
});

test("offset restores refresh sparse acknowledgments and leases while leaving the untouched tail in place", async (t) => {
  const dataDirectory = await mkdtemp(join(tmpdir(), "pulsar-seek-"));
  let server = createPulsarServer({ dataDirectory });
  t.after(async () => {
    await server.close();
    await rm(dataDirectory, { recursive: true, force: true });
  });
  const producer = await server.createClient().createProducer({ topic });
  for (let i = 0; i < 32; i++) {
    await producer.send({ data: String(i) });
  }
  await server.createClient().subscribe(options);
  await server.close();
  const db = new DatabaseSync(join(dataDirectory, "pulsar.sqlite"));
  try {
    // The first restore after reopen may rebuild every row. Each later
    // restore must preserve the untouched suffix beginning at entry four.
    db.exec(`
      CREATE TABLE rebuilt (entry INTEGER PRIMARY KEY);
      CREATE TRIGGER track_tail AFTER DELETE ON pending WHEN old.entry>=4
      BEGIN INSERT INTO rebuilt VALUES(old.entry); END;
    `);
  } finally {
    db.close();
  }
  server = createPulsarServer({ dataDirectory });
  const client = server.createClient();
  const consumer = await client.subscribe(options);
  const seek = (c, offset) => c.seekOffsets(new Map([[0, offset]]));
  await seek(consumer, 0n);
  const first = await consumer.batchReceive(take(4));
  await consumer.acknowledgeBatch([first[1], first[3]]);
  await assert.rejects(
    consumer.seekOffsets(
      new Map([
        [0, 0n],
        [1, 0n],
      ]),
    ),
    /Unknown partition/,
  );
  assert.equal(server.topicStats(topic).subscriptions[0].msgBacklog, 30);
  await seek(consumer, 1n);
  await assert.rejects(consumer.acknowledge(first[2]), /pending/);
  const replay = await consumer.batchReceive(take(3));
  assert.deepEqual(
    replay.map((m) => m.offset),
    [1n, 2n, 3n],
  );
  assert.deepEqual(
    replay.map((m) => m.redeliveryCount),
    [0, 0, 0],
  );
  await consumer.acknowledgeBatch(replay);
  await consumer.close();
  const reopened = await client.subscribe(options);
  await seek(reopened, 4n);
  await seek(reopened, 4n);
  assert.equal(server.trim(topic), 4);
  await assert.rejects(seek(reopened, 3n), /retained/);
  assert.equal((await reopened.receive(1000)).offset, 4n);
});

test("a storage failure halfway through acknowledging a batch rolls back every receipt", async (t) => {
  const dataDirectory = await mkdtemp(join(tmpdir(), "pulsar-batch-"));
  let server = createPulsarServer({ dataDirectory });
  t.after(async () => {
    await server.close();
    await rm(dataDirectory, { recursive: true, force: true });
  });
  const producer = await server.createClient().createProducer({ topic });
  for (const data of ["first", "second"]) {
    await producer.send({ data });
  }
  await server.close();
  const db = new DatabaseSync(join(dataDirectory, "pulsar.sqlite"));
  try {
    db.exec(
      "CREATE TRIGGER fail_second BEFORE DELETE ON pending WHEN old.entry=1 AND old.attempts=1 BEGIN SELECT raise(ABORT, 'storage failure'); END",
    );
  } finally {
    db.close();
  }
  server = createPulsarServer({ dataDirectory });
  const consumer = await server.createClient().subscribe(options);
  await assert.rejects(
    consumer.processBatch(() => {}, take(2)),
    /storage failure/,
  );
  assert.equal(server.topicStats(topic).subscriptions[0].msgBacklog, 2);
  assert.equal(
    await consumer.processBatch((messages) => {
      assert.deepEqual(
        messages.map((m) => m.data.toString()),
        ["first", "second"],
      );
      assert.deepEqual(
        messages.map((m) => m.redeliveryCount),
        [1, 1],
      );
    }, take(2)),
    2,
  );
});

test("logical positions above the safe integer range survive publication and checkpoint restore", async (t) => {
  const dataDirectory = await mkdtemp(join(tmpdir(), "pulsar-offset-"));
  let server = createPulsarServer({ dataDirectory });
  t.after(async () => {
    await server.close();
    await rm(dataDirectory, { recursive: true, force: true });
  });
  await server.createClient().createProducer({ topic });
  await server.close();
  const start = 9007199254740993n;
  const db = new DatabaseSync(join(dataDirectory, "pulsar.sqlite"));
  try {
    db.prepare("UPDATE topics SET next_offset=?").run(start);
  } finally {
    db.close();
  }
  server = createPulsarServer({ dataDirectory });
  const client = server.createClient();
  const p = await client.createProducer({ topic });
  for (const data of ["first", "second"]) {
    await p.send({ data });
  }
  const consumer = await client.subscribe(options);
  await consumer.seekOffsets(new Map([[0, start + 1n]]));
  assert.equal(
    await consumer.processBatch(([message]) => {
      assert.equal(message.offset, start + 1n);
      assert.equal(message.data.toString(), "second");
    }, take(1)),
    1,
  );
  await consumer.seekOffsets(new Map([[0, start + 2n]]));
  assert.equal(server.topicStats(topic).subscriptions[0].msgBacklog, 0);
});
