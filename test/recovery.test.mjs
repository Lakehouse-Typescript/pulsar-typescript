import { fork } from "node:child_process";
import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { createPulsarServer, ReceiveTimeoutError } from "pulsar-typescript";
import { batch, dial, Type } from "./wire.mjs";

async function directory(t) {
  const dir = await mkdtemp(join(tmpdir(), "pulsar-recovery-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

test("SIGKILL preserves a partially acknowledged batch, sequence IDs, and outstanding leases", async (t) => {
  const dataDirectory = await directory(t);
  const child = fork(
    new URL("./crash-worker.mjs", import.meta.url),
    [dataDirectory],
    { execArgv: [] },
  );
  t.after(() => {
    if (child.exitCode === null && !child.signalCode) {
      child.kill("SIGKILL");
    }
  });
  const exit = once(child, "exit");
  const [event] = await Promise.race([once(child, "message"), exit]);
  assert.equal(event, "ready");
  assert.throws(() => createPulsarServer({ dataDirectory }), /locked|busy/i);
  child.kill("SIGKILL");
  await exit;

  const server = createPulsarServer({
    dataDirectory,
    port: 0,
    deduplication: true,
  });
  try {
    assert.equal(server.topicStats("orders").subscriptions.length, 1);
    const { port } = await server.listen();
    const wire = await dial(port);
    await wire.open();
    const producer = await wire.producer();
    assert.equal(producer.lastSequenceId, 102n);
    const { command, body } = batch(["first", "middle", "last"], 100n);
    const duplicate = await wire.request(command, body);
    assert.equal(duplicate.type, Type.SEND_RECEIPT);
    assert.equal(duplicate.sendReceipt.messageId.entryId, 0n);
    assert.equal(server.topicStats("orders").entries, 1);
    const partial = batch(["last", "new"], 102n);
    assert.equal(
      (await wire.request(partial.command, partial.body)).type,
      Type.SEND_ERROR,
    );
    const c = await server
      .createClient()
      .subscribe({ topic: "orders", subscription: "warehouse" });
    const recovered = await c.receive(1000);
    assert.equal(recovered.data.toString(), "middle");
    assert.equal(recovered.properties.index, "1");
    assert.equal(recovered.id.batchIndex, 1);
    assert.equal(recovered.sequenceId, 101n);
    assert.equal(recovered.redeliveryCount, 1);
    await c.acknowledge(recovered);
    await assert.rejects(c.receive(25), ReceiveTimeoutError);
    wire.socket.destroy();
  } finally {
    await server.close();
  }
});

test("persistent deduplication survives reconnect, restart, and retention", async (t) => {
  const dataDirectory = await directory(t);
  const topic = "orders",
    producerName = "warehouse";
  const config = { dataDirectory, deduplication: true };
  const first = createPulsarServer(config);
  const large = 2n ** 60n;
  try {
    const client = first.createClient();
    const p = await client.createProducer({ topic, producerName });
    const id = await p.send({ data: "one", sequenceId: large });
    assert.deepEqual(await p.send({ data: "one", sequenceId: large }), id);
    assert.equal(first.topicStats(topic).messages, 1);
  } finally {
    await first.close();
  }
  const second = createPulsarServer(config);
  try {
    const client = second.createClient();
    const p = await client.createProducer({ topic, producerName });
    const id = await p.send({ data: "two" });
    assert.equal(id.entryId, 1n);
    assert.equal(second.trim(topic, 1), 1);
    await assert.rejects(
      p.send({ data: "expired", sequenceId: large }),
      /overlaps/,
    );
    const reader = await client.subscribe({
      topic,
      subscription: "audit",
      subscriptionInitialPosition: "Earliest",
    });
    const message = await reader.receive(1000);
    assert.equal(message.sequenceId, large + 1n);
    assert.equal(message.data.toString(), "two");
  } finally {
    await second.close();
  }
});

test("out of order durable acknowledgments leave only the gap after a clean restart", async (t) => {
  const dataDirectory = await directory(t);
  const topic = "west/cdc/payments";
  const opts = {
    topic,
    subscription: "audit",
    subscriptionInitialPosition: "Earliest",
  };
  const server = createPulsarServer({ dataDirectory });
  try {
    const client = server.createClient();
    const p = await client.createProducer({ topic });
    const c = await client.subscribe(opts);
    for (const n of [1, 2, 3]) {
      await p.send({ data: String(n) });
    }
    const [one, , three] = await Promise.all([
      c.receive(500),
      c.receive(500),
      c.receive(500),
    ]);
    await c.acknowledge(three);
    await c.acknowledge(one);
  } finally {
    await server.close();
  }
  const restarted = createPulsarServer({ dataDirectory });
  try {
    const consumer = await restarted.createClient().subscribe(opts);
    const two = await consumer.receive(1000);
    assert.equal(two.data.toString(), "2");
    assert.equal(two.redeliveryCount, 1);
    await consumer.acknowledge(two);
    assert.equal(restarted.topicStats(topic).subscriptions[0].msgBacklog, 0);
  } finally {
    await restarted.close();
  }
});
