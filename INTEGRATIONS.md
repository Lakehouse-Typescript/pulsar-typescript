# Connecting Pulsar to a data pipeline

[Project overview](README.md) · [Quick start](README.md#try-a-restart) · [CLI](README.md#run-the-local-cli) · [Guide](GUIDE.md)

[Choose a recovery boundary](#choose-a-recovery-boundary) · [Transferia](#transferia) · [Debezium, SeaTunnel and Arrow](#debezium-seatunnel-and-arrow) · [Airbyte checkpoint intervals](#airbyte-checkpoint-intervals) · [AsyncAPI and CloudEvents](#asyncapi-and-cloudevents) · [Kafka](#kafka) · [Run the optional checks](#run-the-optional-checks)

Start with `npm run demo:cdc` for a standalone example. The embedded broker supplies producers, consumers, durable subscriptions and batch acknowledgments. The optional imports below use plain records and public interfaces. Install the companion packages you choose in your application.

The snippets use an embedded `client` from [the quickstart](README.md), a subscribed `consumer` and an output `producer`. Each call to `processBatch` handles one bounded set of messages. Run successive calls in a loop for a continuous worker.

## Choose a recovery boundary

Use a durable subscription to resume on reconnect. When a destination also tracks progress, pass its commit promise back to the handler. Pulsar then records every acknowledgment from that call in one local transaction. A process can stop between a destination commit and the broker acknowledgment. Store a stable receipt with the effect so a retry can reuse the result.

```ts
import { checkpointBatch } from "pulsar-typescript/checkpoints";
import { openWriter, publishSqlite } from "lakeflow/checkpoints";

const writer = await openWriter(store, {
  pipeline: "archive-orders",
  source: "shop-01/orders/v1",
  sinks: ["warehouse"],
});

await consumer.processBatch(
  (messages) => writer.run(checkpointBatch(messages, "orders-v1"), async (delivery) => {
    const { receipt } = await publishSqlite(db, delivery, (tx) => {
      tx.prepare("INSERT INTO archive(payload) VALUES (?)").run(messages[0].data);
    });
    return receipt;
  }),
  { maxMessages: 1, timeoutMs: 2000 },
);
```

Here `store` is a checkpoint store and `db` is an open SQLite destination with an `archive` table. The [complete two-partition example](examples/checkpoints.mjs) opens both stores, loses one reply and restarts. It uses one writer per physical partition so each partition can recover independently.

- `pulsarPosition(message)` returns the full logical topic, partition and exact logical offset. Partition zero also covers unpartitioned topics.
- `pulsarRanges(messages, start?)` checks a single topic and contiguous offsets in each partition. Each range covers `from` through `to - 1n`. Pass a snapshot's offset map as `start` to check the first position too.
- `checkpointBatch(messages, version)` adds a stable ID from Pulsar coordinates and a digest over the mapping version, metadata and data. A retry of the same ordered messages has the same identity. Choose a new version when the mapping changes.
- `await consumer.seekOffsets((await writer.snapshot()).offsets)` restores a fresh subscription from a committed checkpoint. Use the same topic and log incarnation that produced those offsets.

Use ordered delivery for contiguous checkpoints. An exclusive consumer per physical partition and `maxMessages: 1` give each logical record a stable retry boundary, including the individual members of an Apache client batch. For larger checkpoint groups, retain the original membership and order for retries. Each writer resumes its pending group first. For independent writes, use the per-message identity with each destination receipt.

## Transferia

Use a dedicated subscription for a Transferia job. This pass copies ordered Debezium changes from `orders` to SQLite. Each partition resumes at its committed logical offset, including positions inside a Pulsar batch.

```ts
import { pulsarSource, runTransfer } from "transferia-typescript";
import { SqliteSink, SqliteStore } from "transferia-typescript/sqlite";

const source = await pulsarSource({
  id: "orders-v1", topic: "orders", client,
  subscription: "archive", format: "debezium",
});
const state = new SqliteStore("progress.sqlite");
const sink = new SqliteSink("warehouse.sqlite", { id: "orders", keys: ["id"] });
try {
  await runTransfer({ id: "archive-orders", source, sinks: [sink] }, state);
} finally {
  sink.close();
  state.close();
}
```

Run `npm run test:streaming` in the sibling `transferia-typescript` checkout for the recovery example with Redpanda, Pulsar and Fluss.

## Debezium, SeaTunnel and Arrow

A Debezium Pulsar sink publishes serialized envelopes. Pass their bytes and keys to SeaTunnel so it can apply its own schema, handle deletes and split an update into before and after rows.

```ts
import { Change, debeziumChanges, pipeline } from "seatunnel-typescript";
import {
  debeziumRecords, seaTunnelSink, seaTunnelChanges,
} from "pulsar-typescript/pipelines";

const publish = seaTunnelSink(producer, (row) => ({ partitionKey: String(row.id) }));
await consumer.processBatch((messages) =>
  pipeline(debeziumChanges(debeziumRecords(messages))).write(publish),
);

// Read the resulting changes on a separate subscription.
await downstream.processBatch((messages) =>
  pipeline(seaTunnelChanges(messages, Change)).write((row, context) => {
    console.log(context.kind, row);
  }),
);
```

`debeziumRecords` maps the Debezium sink's empty payload to a tombstone. `seaTunnelSink` stores the row as JSON and the change kind in `seatunnel.kind`, leaving user columns intact. JSON adapters preserve wide integer tokens as `bigint`.

For idempotent output, enable broker deduplication and use a stable producer name per source partition. Process each partition in offset order. `outputSequence(offset, index, width)` reserves two IDs per input by default. An update at offset 4 gets sequences 8 and 9. The next input starts at 10, even if a retry groups the records differently.

```ts
import { outputSequence } from "pulsar-typescript/checkpoints";

await consumer.processBatch(async (messages) => {
  for (const message of messages) {
    let index = 0;
    const publish = seaTunnelSink(producer, (row) => ({
      partitionKey: String(row.id),
      sequenceId: outputSequence(message.offset, index++),
    }));
    await pipeline(debeziumChanges(debeziumRecords([message]))).write(publish);
  }
});
```

Keep the output order, mapping, width and partition key stable on retry. For larger transformations, set `width` to the maximum number of outputs per input. The helper checks each index and the signed 64-bit sequence limit.

Arrow IPC travels directly as bytes. One message can carry a table that fits the broker's entry size limit.

```ts
import { tableFromIPC, tableToIPC } from "arrow-typescript";

await producer.send({
  data: tableToIPC(table),
  properties: { "content-type": "application/vnd.apache.arrow.stream" },
});
await consumer.processBatch(async (messages) => {
  for (const message of messages) {
    await writeTable(tableFromIPC(message.data));
  }
});
```

## Airbyte checkpoint intervals

```ts
import { checkpointDestination } from "airbyte-typescript";
import { airbyteRows, pipeline } from "seatunnel-typescript";
import { airbyteRecords, airbyteWriter } from "pulsar-typescript/pipelines";

const destination = checkpointDestination(
  airbyteWriter(producer, (record) => ({ partitionKey: String(record.data.id) })),
);

await consumer.processBatch((messages) =>
  pipeline(airbyteRows(airbyteRecords(messages))).write(saveRow),
);
```

The writer publishes inline row records in order, preserves the complete record envelope and uses `emitted_at` as event time. Airbyte forwards STATE after the interval flush succeeds. Earlier sends remain durable on a retry. Supply stable sequence IDs with broker deduplication when an interval can repeat.

## AsyncAPI and CloudEvents

```ts
import { compileAsyncApi } from "asyncapi-typescript";
import { toStructuredObject, fromStructuredObject } from "cloudevents-typescript";
import { pulsarBinding } from "pulsar-typescript/events";

const api = compileAsyncApi(document).bind(pulsarBinding({
  topic: (address) => "shop/events/" + address.replaceAll("/", "."),
}));
await api.publish("send", {
  parameters: { region: "eu" },
  payload: toStructuredObject(event),
}, (packet) => producer.send(packet));
await consumer.processBatch((messages) =>
  api.consume("read", messages, (message) => handle(fromStructuredObject(message.payload))),
);
```

Use a producer for the routed `packet.topic`. The codec checks the address against the received topic, including partitioned deliveries. It carries typed application headers and message IDs in Pulsar properties. Use `application/cloudevents+json` in the contract for structured CloudEvents. The codec also handles JSON, UTF-8 text and binary media. A `partitionKey` callback can select a routing key independently of the address.

## Kafka

```ts
import { fromKafka, toKafka } from "pulsar-typescript/kafka";

for (const record of await kafkaConsumer.poll({ signal })) {
  await producer.send(fromKafka(record));
}
await consumer.processBatch((messages) =>
  kafkaClient.send({ topic: "outgoing", messages: messages.map(toKafka) }),
);
```

Commit the Kafka source offsets after the corresponding Pulsar sends succeed. The bridge preserves binary keys, repeated and nullable headers, empty values, tombstones and timestamps. `pulsar.kafka.v1` carries Kafka headers and original source coordinates. The output includes the original Kafka partition when supplied. Choose a matching partition count or set the destination partition explicitly. Plain Pulsar messages map string properties to UTF-8 Kafka headers.

## Run the optional checks

The standalone build, demos and package checks use one checkout. For the cross-project suite, use built repositories beside Pulsar, or set `PULSAR_ECOSYSTEM_ROOT` to their parent directory. The runner also accepts locally installed packages. It creates links in a temporary project and imports each public package entry point.

```sh
npm run demo:checkpoints
npm run test:ecosystem
```

The checkpoint demo uses the `debezium` and `lakeflow-typescript` checkouts. Install `lakeflow` for the checkpoint and replay imports. The full suite adds `seatunnel-typescript`, `airbyte-typescript`, `arrow-typescript`, `asyncapi-typescript`, `cloudevents-typescript` and `kafka-platform`. It checks TypeScript compatibility, lost replies, broker restarts, split updates, state delivery, schema validation and a round trip through a running Kafka broker.
