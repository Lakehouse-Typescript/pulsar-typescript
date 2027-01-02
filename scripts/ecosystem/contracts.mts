import {
  createPulsarServer,
  type Message,
  type ProducerMessage,
} from "pulsar-typescript";
import {
  airbyteRecords,
  airbyteWriter,
  debeziumRecords,
  seaTunnelChanges,
  seaTunnelSink,
} from "pulsar-typescript/pipelines";
import {
  checkpointBatch,
  pulsarPosition,
  pulsarRanges,
} from "pulsar-typescript/checkpoints";
import { pulsarBinding, type RoutedMessage } from "pulsar-typescript/events";
import { fromKafka, toKafka } from "pulsar-typescript/kafka";
import { type PulsarServerClient } from "debezium/server";
import { checkpointDestination } from "airbyte-typescript";
import {
  pipeline,
  Change,
  airbyteRows,
  debeziumChanges,
} from "seatunnel-typescript";
import { type InputBatch, kafkaRanges } from "lakeflow/checkpoints";
import { type ReplayOffset } from "lakeflow/replay";
import { type MessageCodec } from "asyncapi-typescript";
import {
  type KafkaConsumerRecord,
  type KafkaProduceMessage,
} from "kafka-platform/client";
import {
  cloudEvent,
  toStructuredObject,
  fromStructuredObject,
} from "cloudevents-typescript";
import { tableFromIPC, tableToIPC } from "arrow-typescript";

const server = createPulsarServer({ dataDirectory: ":memory:" });
const client = server.createClient();
const source: PulsarServerClient = client;
const producer = await client.createProducer({ topic: "events" });
declare const messages: readonly Message[];
declare const record: KafkaConsumerRecord;
const batch: InputBatch = checkpointBatch(messages);
const offsets: readonly ReplayOffset[] = pulsarRanges(messages);
kafkaRanges(messages.map(pulsarPosition));
checkpointDestination(airbyteWriter(producer));
await pipeline(airbyteRows(airbyteRecords(messages))).write(
  seaTunnelSink(producer),
);
await pipeline(debeziumChanges(debeziumRecords(messages))).write(
  seaTunnelSink(producer),
);
await pipeline(seaTunnelChanges(messages, Change)).collect();
const codec: MessageCodec<RoutedMessage, Message> = pulsarBinding();
const event = cloudEvent({ source: "/test", type: "test", id: "a" });
await producer.send(
  pulsarBinding().encode({
    address: "events",
    payload: toStructuredObject(event),
  }),
);
fromStructuredObject(codec.decode(messages[0]!).payload);
const incoming: ProducerMessage = fromKafka(record);
const outgoing: KafkaProduceMessage = toKafka(messages[0]!);
await producer.send({ data: tableToIPC(tableFromIPC(messages[0]!.data)) });
void [batch, offsets, source, incoming, outgoing];
