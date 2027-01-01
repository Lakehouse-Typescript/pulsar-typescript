import { createPulsarServer } from "pulsar-typescript";
import { dial, batch, Type } from "./wire.mjs";
import assert from "node:assert/strict";

const server = createPulsarServer({
  dataDirectory: process.argv[2],
  port: 0,
  deduplication: true,
});
const { port } = await server.listen();
const wire = await dial(port);
await wire.open();
await wire.producer();
const client = server.createClient();
const opts = { topic: "orders", subscription: "warehouse" };
const c = await client.subscribe(opts);
await client.subscribe({ ...opts, subscription: "ephemeral", durable: false });
const { command, body } = batch(["first", "middle", "last"], 100n);
const receipt = await wire.request(command, body);
assert.equal(receipt.type, Type.SEND_RECEIPT);
const one = await c.receive(1000);
await c.receive(1000);
const three = await c.receive(1000);
await c.acknowledge(one);
await c.acknowledge(three);
process.send("ready");
