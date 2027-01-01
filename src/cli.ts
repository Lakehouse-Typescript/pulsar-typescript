#!/usr/bin/env node
import { parseArgs } from "node:util";
import { createRequire } from "node:module";
import { createPulsarServer, type ServerOptions } from "./server.js";

const help = `Usage: pulsar-typescript [options]

  -p, --port <port>              Pulsar TCP port (6650, 0 assigns a free port)
      --host <address>           Bind address (127.0.0.1)
      --advertised-host <name>   Host returned by topic lookup (bind address)
      --store-dir <path>         SQLite directory (./pulsar-data or :memory:)
      --admin-port <port>        Start loopback HTTP administration
      --max-message-size <n>     Maximum message bytes (5242880)
      --deduplication            Track producer sequence IDs across restarts
  -h, --help                     Show usage
      --version                  Print the installed version

Set PULSAR_TOKEN to require token authentication on both listeners.`;

function numeric(input: string) {
  if (!/^\d+$/.test(input)) {
    throw new Error("Expected an unsigned integer, got " + input);
  }
  return Number(input);
}

async function main() {
  const { values } = parseArgs({
    options: {
      port: { type: "string", short: "p" },
      host: { type: "string" },
      "advertised-host": { type: "string" },
      "store-dir": { type: "string" },
      "admin-port": { type: "string" },
      "max-message-size": { type: "string" },
      deduplication: { type: "boolean" },
      version: { type: "boolean" },
      help: { type: "boolean", short: "h" },
    },
  });
  if (values.help) {
    return console.log(help);
  }
  if (values.version) {
    return console.log(
      createRequire(import.meta.url)("../package.json").version,
    );
  }
  const options: ServerOptions = {};
  if (values.host !== undefined) {
    options.host = values.host;
  }
  if (values.port !== undefined) {
    options.port = numeric(values.port);
  }
  if (values["advertised-host"] !== undefined) {
    options.advertisedHost = values["advertised-host"];
  }
  if (values["store-dir"] !== undefined) {
    options.dataDirectory = values["store-dir"];
  }
  if (values["admin-port"] !== undefined) {
    options.adminPort = numeric(values["admin-port"]);
  }
  if (values["max-message-size"] !== undefined) {
    options.maxMessageSize = numeric(values["max-message-size"]);
  }
  if (values.deduplication) {
    options.deduplication = true;
  }
  if (process.env.PULSAR_TOKEN !== undefined) {
    options.token = process.env.PULSAR_TOKEN;
  }
  const server = createPulsarServer(options);
  try {
    const address = await server.listen();
    const shutdown = () => void server.close().catch(fail);
    process.once("SIGINT", shutdown);
    process.once("SIGTERM", shutdown);
    console.log(JSON.stringify({ event: "listening", ...address }));
  } catch (error) {
    await server.close();
    throw error;
  }
}
function fail(error: unknown) {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
}
main().catch(fail);
