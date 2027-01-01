# Pulsar TypeScript

Run a standalone Pulsar broker in Node.js or embed it in an application. Apache Pulsar clients and local TypeScript producers and consumers share the same topics, message IDs and durable subscriptions.

Node.js 22.15+ · ESM · [Quick start](#try-a-restart) · [Install from source](#install-from-source) · [CLI](#run-the-local-cli) · [Guide](GUIDE.md) · [Integrations](INTEGRATIONS.md) · [Recovery demo](examples/orders.mjs) · [Apache 2.0](LICENSE)

## Try a restart

Run these commands from the repository root.

```sh
npm ci
npm run demo
```

The example sends three orders, acknowledges the first and third, and reopens the broker. The producer retries order 103 with its original sequence ID. The warehouse receives only order 102 and acknowledges it. The example uses a temporary data directory.

Run `npm run demo:cdc` for a [standalone change stream](examples/cdc.mjs). Both demos use the local broker and work from a single checkout.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `pulsar-typescript`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

From the repository root, build the package and try it in a temporary project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e 'import { topicName } from "pulsar-typescript"; console.log(topicName("orders"))')
```

The installed package expands the short topic name to `persistent://public/default/orders`.

## Start the broker

```sh
npm start -- --port 6650 --admin-port 8080 --store-dir ./pulsar-data --deduplication
```

Connect an [Apache Pulsar client](https://pulsar.apache.org/docs/4.0.x/client-libraries-node-use/) to `pulsar://127.0.0.1:6650`. Check [health](http://127.0.0.1:8080/healthz) or [list topics](http://127.0.0.1:8080/admin/v2/persistent/public/default). Press Ctrl+C to close the listeners and database. Reuse the same directory on the next start.

## Embed a broker

The embedded API opens storage immediately. Call `await server.listen()` when external clients also need access.

```ts
import { createPulsarServer } from "pulsar-typescript";

const server = createPulsarServer({ dataDirectory: ":memory:" });
try {
  const client = server.createClient();
  const worker = await client.subscribe({
    topic: "orders",
    subscription: "warehouse",
    subscriptionInitialPosition: "Earliest",
  });
  const checkout = await client.createProducer({ topic: "orders" });
  await checkout.send({
    data: JSON.stringify({ id: 101, cents: 1299 }),
    partitionKey: "101",
    properties: { currency: "EUR" },
  });

  const order = await worker.receive(2000);
  console.log(order.id, JSON.parse(order.data.toString()));
  await worker.acknowledge(order);
} finally {
  await server.close();
}
```

## Process a batch

Use the embedded consumer to acknowledge several messages together after a successful write.

```ts
const count = await worker.processBatch(
  async (messages) => {
    await warehouse.write(messages.map((m) => JSON.parse(m.data.toString())));
  },
  { maxMessages: 100, timeoutMs: 2000, lingerMs: 25 },
);
```

The call returns the number of messages processed, or zero on an idle timeout. A failed write releases the batch for redelivery. Each message has a partition-local `offset` for restoring a pipeline, including individual records in a native Pulsar batch.

For applications that manage their own writes, collect messages with `await worker.batchReceive(options)` and pass the messages that committed to `await worker.acknowledgeBatch(messages)`. One transaction records the selected messages across partitions and batch indexes.

## Stream database changes

Pass a dedicated embedded client to the [Debezium](https://github.com/Lakehouse-Typescript/debezium) sink. It publishes serialized records, keys, headers and empty payloads for tombstones. Closing the sink releases its client.

```ts
import { PulsarServerSink } from "debezium/server";

const sink = new PulsarServerSink({
  client: server.createClient(),
  tenant: "shop",
  namespace: "cdc",
});
sink.start();
try {
  await sink.writeBatch(records, acknowledgeRecord);
} finally {
  await sink.close();
}
```

Run `npm run demo:checkpoints` with Debezium and lakecheckpoints available. The [example](examples/checkpoints.mjs) recovers a lost destination reply across a restart and checks both partitions, the destination rows and the broker backlog.

## Connect other packages

Choose the imports your application uses. All four ship with Pulsar and work independently of the companion packages. The [integration guide](INTEGRATIONS.md) includes runnable checks and recovery patterns.

| Import | Use |
| --- | --- |
| `pulsar-typescript/pipelines` | Read Debezium events, write Airbyte checkpoint intervals and preserve SeaTunnel row kinds |
| `pulsar-typescript/checkpoints` | Build contiguous ranges and replayable batches for lakecheckpoints and LakeReplay |
| `pulsar-typescript/events` | Bind AsyncAPI operations and carry structured CloudEvents, JSON, text or bytes |
| `pulsar-typescript/kafka` | Bridge kafka-platform records with binary keys, repeated headers and tombstones |

## Supported features

| Area | Behavior |
| --- | --- |
| Protocol | Pulsar TCP, lookup, partition discovery, producer and consumer sessions, CRC32C, flow control, acknowledgments with receipts and redelivery |
| Topics | Persistent tenant and namespace addresses, automatic topic creation, fixed partitions, explicit trimming and replay |
| Messages | Binary data, keys, properties, event time, delayed delivery, producer sequence IDs, batches, LZ4, Zlib, Zstd and Snappy input |
| Consumers | Exclusive, Shared, Failover and KeyShared routing with automatic or sticky ranges, durable and temporary subscriptions, individual, cumulative and batch index acknowledgments |
| Storage | One SQLite database per broker, file or in-memory storage, restart recovery and optional producer deduplication |
| Operations | CLI, token authentication and a loopback HTTP API for health, topic setup and statistics |

The [guide](GUIDE.md) describes the single-node deployment model, compatibility scope, retention, recovery and client checks.

## Development

```sh
npm run typecheck
npm run lint
npm test
npm run test:package
```

Run `npm run test:ecosystem` for the optional cross-project suite, `npm run test:interop` for the official Apache Node client and `npm run test:go` for the Go client. The separate `npm run test:stress -- 10000` check exercises shared consumers and retries.
