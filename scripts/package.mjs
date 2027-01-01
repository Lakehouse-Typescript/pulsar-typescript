import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { dial } from "../test/wire.mjs";

const exec = promisify(execFile);
const cwd = await mkdtemp(join(tmpdir(), "pulsar-install-"));
const npm = process.platform === "win32" ? "npm.cmd" : "npm";
try {
  const packed = await exec(npm, [
    "pack",
    "--json",
    "--ignore-scripts",
    "--pack-destination",
    cwd,
  ]);
  const [{ filename, files }] = JSON.parse(packed.stdout);
  const paths = files.map((f) => f.path);
  for (const name of [
    "dist/cli.js",
    "dist/index.js",
    "dist/index.d.ts",
    "dist/generated/PulsarApi_pb.js",
    "spec/PulsarApi.proto",
    "NOTICE",
    "LICENSE",
    "INTEGRATIONS.md",
    "examples/orders.mjs",
    "examples/cdc.mjs",
    ...["events", "kafka", "pipelines", "checkpoints"].flatMap((name) => [
      "dist/integrations/" + name + ".js",
      "dist/integrations/" + name + ".d.ts",
    ]),
  ]) {
    assert.ok(paths.includes(name), name);
  }
  assert.ok(
    paths.every(
      (name) => !name.includes("node_modules") && !name.includes(".sqlite"),
    ),
  );
  await writeFile(
    join(cwd, "package.json"),
    JSON.stringify({ type: "module", private: true }),
  );
  await exec(
    npm,
    [
      "install",
      "--offline",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      "./" + filename,
    ],
    { cwd },
  );
  await writeFile(
    join(cwd, "main.ts"),
    `
    import {createPulsarServer,type ServerOptions,type Message,type MessageId} from "pulsar-typescript";
    import type {BatchHandler,SeekPosition} from "pulsar-typescript";
    import {checkpointBatch} from "pulsar-typescript/checkpoints";
    import {pulsarBinding} from "pulsar-typescript/events";
    import {fromKafka,toKafka} from "pulsar-typescript/kafka";
    import {debeziumRecords} from "pulsar-typescript/pipelines";
    for (const name of ["debezium","airbyte-typescript","seatunnel-typescript","arrow-typescript","lakecheckpoints","lakereplay","cloudevents-typescript","asyncapi-typescript","kafka-platform"]) {
      try { import.meta.resolve(name); } catch { continue; }
      throw Error("Unexpected dependency "+name);
    }
    const options:ServerOptions={port:0,dataDirectory:":memory:"};
    const server=createPulsarServer(options);
    const client=server.createClient();
    const consumer=await client.subscribe({topic:"events",subscription:"archive"});
    const producer=await client.createProducer({topic:"events"});
    const id: MessageId=await producer.send({data:"ok"});
    const msg: Message=await consumer.receive(2000);
    if(msg.id.entryId!==id.entryId || msg.data.toString()!=="ok") throw Error("wrong delivery");
    await consumer.acknowledge(msg);
    const binding=pulsarBinding();
    await producer.send(binding.encode({address:"events",payload:{id:123},headers:{revision:1}}));
    await producer.send(fromKafka({key:"x",value:null}));
    const handle:BatchHandler=messages=>{
      if(binding.decode(messages[0]).headers?.revision!==1) throw Error("wrong headers");
      if(toKafka(messages[1]).value!==null) throw Error("missing tombstone");
      if([...debeziumRecords(messages)][1].key!=="x") throw Error("wrong key");
      if(checkpointBatch(messages).ranges[0].to!==3n) throw Error("wrong offsets");
    };
    const count=await consumer.processBatch(handle,{maxMessages:2,lingerMs:1000,timeoutMs:1000});
    if(count!==2) throw Error("wrong batch");
    await consumer.seekOffsets(new Map([[0,3n]]));
    await producer.send({data:"next"});
    const pending: readonly Message[] = await consumer.batchReceive({maxMessages:1, timeoutMs:2000});
    if(pending.length !== 1 || pending[0].offset !== 3n) throw Error("wrong manual batch");
    await consumer.acknowledgeBatch(pending);
    const end:SeekPosition="Latest";
    await consumer.seek(end);
    await server.close();
  `,
  );
  await writeFile(
    join(cwd, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "NodeNext",
        target: "ES2023",
        strict: true,
        exactOptionalPropertyTypes: true,
        skipLibCheck: false,
        types: ["node"],
        typeRoots: [resolve("node_modules/@types")],
      },
      include: ["main.ts"],
    }),
  );
  await exec(resolve("node_modules/.bin/tsc"), ["-p", cwd], { cwd });
  await exec(process.execPath, ["main.js"], { cwd, timeout: 5000 });
  await exec(
    process.execPath,
    ["node_modules/pulsar-typescript/examples/orders.mjs"],
    { cwd, timeout: 5000 },
  );
  await exec(
    process.execPath,
    ["node_modules/pulsar-typescript/examples/cdc.mjs"],
    { cwd, timeout: 5000 },
  );
  const bin = join(cwd, "node_modules/.bin/pulsar-typescript");
  const help = await exec(bin, ["--help"], { cwd });
  assert.match(help.stdout, /--admin-port/);
  const child = spawn(
    bin,
    [
      "--port",
      "0",
      "--admin-port",
      "0",
      "--store-dir",
      "data",
      "--deduplication",
    ],
    {
      cwd,
      env: { ...process.env, PULSAR_TOKEN: "test-package" },
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  const done = once(child, "exit");
  const timer = setTimeout(() => child.kill("SIGKILL"), 10000);
  try {
    const lines = createInterface({ input: child.stdout });
    const [line] = await once(lines, "line");
    const { serviceUrl, port, adminUrl } = JSON.parse(line);
    assert.equal(serviceUrl, "pulsar://127.0.0.1:" + port);
    const wire = await dial(port);
    try {
      await wire.open("test-package");
      await wire.producer();
      const res = await fetch(
        adminUrl + "/admin/v2/persistent/public/default",
        { headers: { authorization: "Bearer test-package" } },
      );
      assert.deepEqual(await res.json(), [
        "persistent://public/default/orders",
      ]);
    } finally {
      wire.socket.destroy();
    }
  } finally {
    child.kill("SIGTERM");
    const [code] = await done;
    clearTimeout(timer);
    assert.equal(code, 0);
  }
  console.log(
    "Installed " +
      filename +
      " and verified strict types, all optional imports in isolation, embedded delivery, CLI, TCP and HTTP.",
  );
} finally {
  await rm(cwd, { recursive: true, force: true });
}
