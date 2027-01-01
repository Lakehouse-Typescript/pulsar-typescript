# Running Pulsar TypeScript

[Project overview](README.md) · [Quick start](README.md#try-a-restart) · [CLI](README.md#run-the-local-cli)

[Deployment](#deployment) · [Topics and delivery](#topics-and-delivery) · [Subscriptions](#subscriptions) · [Batch processing and offsets](#batch-processing-and-offsets) · [Recovery and retention](#recovery-and-retention) · [HTTP administration](#http-administration) · [Protocol and verification](#protocol-and-verification)

## Deployment

A single Node.js process owns each SQLite directory. Use one process per directory and place clients on a trusted network. The TCP and HTTP listeners use plaintext. For connections across networks, provide encryption at the network boundary. Deploy Apache Pulsar with BookKeeper for distributed replication, broker failover, transactions, geo-replication or tiered storage.

From a checkout, run `npm run build` and `node dist/cli.js --help`. For an installed package, use `pulsar-typescript --help`.

| Server option | CLI flag | Default and use |
| --- | --- | --- |
| `host` | `--host` | `127.0.0.1` for TCP |
| `port` | `--port` | `6650`. Use `0` for an available port |
| `advertisedHost` | `--advertised-host` | Bind host. Set a reachable hostname when binding to a wildcard address |
| `adminPort` | `--admin-port` | Opt in to HTTP on `127.0.0.1`. Port `0` selects an available port |
| `dataDirectory` | `--store-dir` | `./pulsar-data`. Use `:memory:` for temporary state |
| `maxMessageSize` | `--max-message-size` | 5 MiB. Applies to a whole entry, including the metadata size and metadata, before and after decompression |
| `deduplication` | `--deduplication` | Opt in to per-producer sequence checkpoints |
| `token` | `PULSAR_TOKEN` environment variable | A shared token for both network listeners. HTTP clients send `Authorization: Bearer <token>` |

`await server.listen()` returns the bound host, port, `serviceUrl` and optional `adminUrl`. The CLI prints the same information as one JSON line. Embedded clients share the process's access to storage. A token grants access across tenants. Treat tenant and namespace names as routing identifiers.

## Topics and delivery

`orders`, `public/default/orders` and `persistent://public/default/orders` identify the same persistent topic. Producers and subscribers create individual topics on demand. Call `server.createPartitionedTopic("orders", 3)` before opening producers or consumers to use three partitions. Clients discover the physical names with `await client.getPartitionsForTopic("orders")`.

Embedded producers use a Java string hash for partition keys. Unkeyed messages rotate by sequence ID, so a retry with the same sequence goes to the same partition. The broker assigns a ledger per physical topic and a zero-based entry per publish. Message IDs expose `ledgerId` and `entryId` as `bigint`, plus `partition` and `batchIndex` as numbers. A value of `-1` identifies an unpartitioned topic or an individual message.

Use `send({ data, partitionKey, orderingKey, properties, eventTimestamp })` with a string or byte array. Pass `data: null` for a tombstone. The embedded consumer exposes `message.nullValue` and returns a buffer for both tombstones and empty values. A binary partition key travels in Pulsar's base64 key field. Use `message.partitionKeyBytes` for the exact bytes or `message.partitionKey` for UTF-8 text. Timestamps are Unix milliseconds. Choose `deliverAt` for a timestamp or `deliverAfter` for a delay in milliseconds. Delivery can pass a scheduled entry while it waits. Individual acknowledgments keep earlier work pending.

A producer defaults to Shared access. Use `accessMode: "Exclusive"` to reserve a topic. Names are unique among active producers on a physical topic. Embedded sends commit one entry at a time. The broker validates incoming TCP batches and expands compressed data before storage. TCP delivery preserves batch boundaries. Embedded consumers receive individual records with the original batch indexes.

## Subscriptions

Start a new subscription at `"Latest"` (default) or `"Earliest"` with `subscriptionInitialPosition`. An existing durable subscription resumes its recorded progress. Set `durable: false` for a temporary cursor. Closing a consumer releases its outstanding deliveries. Closing the last temporary consumer removes the cursor. Use `await consumer.unsubscribe()` with a sole active consumer to drop a durable subscription.

| `subscriptionType` | Dispatch |
| --- | --- |
| `Exclusive` | One consumer, the default |
| `Shared` | Round robin among ready consumers at the best available priority |
| `Failover` | One active consumer per partition, chosen by priority, name and partition index. A change of owner transfers outstanding messages to the new primary, including pending batch indexes |
| `KeyShared` | Automatic or sticky ranges with in-flight ownership pinned by ordering key or partition key. Configure key-based batching on external producers to keep each batch on one key |

Each KeyShared consumer can supply inclusive `stickyRanges`, for example `[{ start: 0, end: 32767 }]`. Choose disjoint ranges across the subscription. Gaps hold messages until a matching consumer joins. `keySharedSlot(key)` returns the [Pulsar Murmur3 slot](https://github.com/apache/pulsar/blob/v4.0.6/pulsar-broker/src/main/java/org/apache/pulsar/broker/service/StickyKeyConsumerSelectorUtils.java) for a string or byte array.

Call `receive(timeoutMs, signal)` to request a message. Both arguments are optional. The default waits until delivery or close. A positive timeout rejects with `ReceiveTimeoutError`. An abort signal cancels the wait. Call `acknowledge(message)` after the destination commits. Exclusive and Failover consumers can also use `acknowledgeCumulative(message)` to advance through that entry, including earlier entries in the same partition.

Use `negativeAcknowledge(message)` for a retry. Embedded retries default to immediate dispatch. Set `nAckRedeliverTimeoutMs` for a delay, or `ackTimeoutMs` to retry outstanding deliveries automatically. A batch retry includes its remaining indexes. Set `batchIndexAckEnabled: true` on Apache's Node consumer for partial acknowledgments. TCP clients manage their own retry timers.

Use `await consumer.seek("Earliest")`, `seek("Latest")` or `seekTimestamp(unixMs)` with a sole consumer. Embedded `seek(message.id)` resumes inclusively on one physical topic, including a specified batch index.

## Batch processing and offsets

`await consumer.processBatch(handle, options)` owns an idle consumer for one call. It waits for the first message for up to `timeoutMs` (default zero waits indefinitely), then collects up to `maxMessages` (default 100) for another `lingerMs` (default 10). Set `maxMessages: 1` for one decision per record. The handler receives a read-only array. Return its write promise so the broker can commit the acknowledgments together in one SQLite transaction. A timeout before the first message returns zero.

Pass `signal` to cancel collection and use the same signal in your handler. A failed or canceled call releases pending deliveries for retry. Keep `ackTimeoutMs` above the full collection and write duration, or leave it at zero for manual control. Use one processing loop per consumer.

For manual control, `await consumer.batchReceive(options)` uses the same collection settings and returns an array, empty on an idle timeout. Complete each batch before collecting the next. You can also collect individual messages with `receive()`.

```ts
const messages = await consumer.batchReceive({ maxMessages: 50, timeoutMs: 2000 });
if (messages.length) {
  await warehouse.write(messages);
  await consumer.acknowledgeBatch(messages);
}
```

`acknowledgeBatch` accepts any subset of pending messages from this consumer, in any order. Repeated references count once. All selected messages commit together across partitions. A stale delivery, an ownership change or a failed commit leaves the rest available for retry. Use `negativeAcknowledge` on one pending message per entry to retry that entry, or close the consumer to release all outstanding deliveries. TCP clients can also send several individual message IDs in one acknowledgment. The broker validates the group and sends a receipt after the transaction commits.

`message.offset` is a zero-based `bigint` within a physical topic. Every logical record advances it by one. For example, a three-record TCP batch at entry 0 has offsets 0, 1 and 2. The next entry starts at offset 3. Appends assign offsets durably, and trimming keeps surviving positions stable.

Use `await consumer.seekOffsets(new Map([[0, 3n], [1, 5n]]))` to restore the next offset for each partition in one transaction. Partition zero represents an unpartitioned topic. Missing partitions start at zero. Use offsets in retained history or the current end. An invalid position leaves the previous subscription state intact. The [integration guide](INTEGRATIONS.md) describes how to use a writer snapshot.

Repeated restores on the same durable subscription reuse the untouched tail of the backlog, including across consumer reconnects. The broker rebuilds the affected entries and the exact batch mask at a partial offset. The first restore after broker startup establishes a fresh baseline.

On the first open of an earlier data directory, Pulsar adds the logical offset columns and index. The first retained entry starts at its existing entry ID. Later positions include every retained batch member. Keep a backup of the closed directory when upgrading.

## Recovery and retention

Each append commits the entry, subscription backlog rows and optional producer checkpoint in one SQLite transaction. File storage uses WAL and full synchronization. Each delivery reserves a pending entry. On startup the broker releases interrupted reservations, keeps acknowledgment masks and discards temporary cursors. The next delivery reports its retry count.

Delivery is at least once. For producer retries, enable deduplication, keep a stable producer name, and reuse the original sequence range, data and partition key. A repeated retained range returns the existing ID. A checkpoint protects against overlapping ranges and retries whose receipt has already been trimmed. Use increasing sequence IDs through `2^63 - 1` and supply a `bigint` above JavaScript's safe integer range.

The log retains history for replay. Call `server.trim("orders", 1000)` to keep at least the newest 1,000 entries per partition. The oldest pending entry of any subscription protects itself and every later entry. The return value counts removed entries. Monitor disk use and schedule trimming to suit your workload. For a backup, close the server and copy its data directory.

For an idempotent downstream write, store the delivery identifier together with the destination change. The [checkpoint example](examples/checkpoints.mjs) uses a dedicated SQLite receipt table. It maps each logical message to a checkpoint range and acknowledges Pulsar after the checkpoint commits.

## HTTP administration

Start with `--admin-port 8080`. This example creates two partitions, reads their metadata and inspects a physical topic.

```sh
base=http://127.0.0.1:8080/admin/v2/persistent/public/default
curl -fsS -X PUT -H 'Content-Type: application/json' --data '2' "$base/orders/partitions"
curl -fsS "$base/orders/partitions"
curl -fsS "$base/orders-partition-0/stats"
```

| Request | Result |
| --- | --- |
| `GET /healthz` or `GET /admin/v2/brokers/health` | Listener health |
| `GET /admin/v2/persistent/{tenant}/{namespace}` | Physical topics |
| `PUT .../{topic}` | Create an individual topic |
| `PUT .../{topic}/partitions` | Create a fixed partition count using an integer JSON body |
| `GET .../{topic}/partitions` | Partition count |
| `GET .../{topic}/subscriptions` | Subscription names |
| `GET .../{topic}/stats` | History, storage bytes, producers and subscription statistics |
| `GET /lookup/v2/topic/persistent/{tenant}/{namespace}/{topic}` | Advertised broker URL |

`server.listTopics(namespace)` and `server.topicStats(physicalTopic)` expose the same state locally. `messages` counts logical messages. `entries`, `msgBacklog` and `unackedMessages` count stored batches or individual entries. `unackedMessages` counts entries currently reserved by consumers.

## Protocol and verification

The broker implements the operations above using the [Pulsar binary protocol](https://pulsar.apache.org/docs/4.0.x/developing-binary-protocol/). The build uses [buffers-protocol](https://www.npmjs.com/package/buffers-protocol) to compile the [Apache Pulsar 4.0.6 schema](https://github.com/apache/pulsar/blob/v4.0.6/pulsar-common/src/main/proto/PulsarApi.proto) from the [local copy](spec/PulsarApi.proto). See [NOTICE](NOTICE) and [LICENSE](LICENSE). Protocol negotiation supports versions 6 through 21 for this subset. The schema registry stores one exact type and schema byte sequence per topic, shared across partitions. Applications own payload validation.

- `npm test` exercises the embedded API, Debezium, TCP, HTTP, recovery after a process kill and partial batch acknowledgments.
- `npm run test:interop` installs Apache's native Node client in a separate test directory. It checks compressed batches, partial acknowledgments across restart, tokens, partition discovery, readers and the Debezium sink.
- `npm run test:go` builds an Apache Go client in a temporary module. It checks LZ4 delivery, acknowledgment receipts and redelivery after reconnect.
- `npm run test:stress -- 10000` runs four shared consumers against an in-memory log.
- `npm run test:package` installs a fresh archive and runs the CLI, HTTP and TCP checks plus a strict TypeScript consumer.
- `npm run demo:cdc` runs change processing with the standalone broker.
- `npm run demo:checkpoints` runs Debezium and lakecheckpoints with persistent storage. `npm run test:ecosystem` adds the full set of [integration checks](INTEGRATIONS.md).

Set `NODE_DEBUG=pulsar` to trace incoming command names, payload lengths, outgoing commands and protocol errors.
