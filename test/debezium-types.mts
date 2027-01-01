import { createPulsarServer } from "../src/index.js";
import { PulsarServerSink, type PulsarServerClient } from "debezium/server";

const server = createPulsarServer({ dataDirectory: ":memory:" });
const client: PulsarServerClient = server.createClient();
const sink = new PulsarServerSink({ client });
sink.start();
await sink.close();
await server.close();
