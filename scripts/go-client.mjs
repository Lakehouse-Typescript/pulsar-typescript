import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdtemp, copyFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createPulsarServer } from "pulsar-typescript";
import assert from "node:assert/strict";

const cwd = await mkdtemp(join(tmpdir(), "pulsar-go-"));
const run = (...args) =>
  promisify(execFile)("go", args, { cwd, timeout: 240000 });
const server = createPulsarServer({ port: 0, dataDirectory: ":memory:" });
try {
  await copyFile(
    new URL("./interop.go", import.meta.url),
    join(cwd, "main.go"),
  );
  await run("mod", "init", "example.local/pulsar-check");
  await run("get", "github.com/apache/pulsar-client-go/pulsar@latest");
  const { serviceUrl } = await server.listen();
  const result = await run("run", ".", serviceUrl);
  process.stdout.write(result.stdout);
  assert.equal(server.topicStats("orders").subscriptions[0].msgBacklog, 0);
} finally {
  await server.close();
  await rm(cwd, { recursive: true, force: true });
}
