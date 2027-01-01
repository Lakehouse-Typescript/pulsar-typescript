import { check, integer } from "../common.js";
import type { Message } from "../message.js";
import type { ProducerMessage } from "../producer.js";
import { object, parse, stringify } from "./json.js";

type KafkaBytes = string | Uint8Array | null;

export interface KafkaRecord {
  readonly key?: KafkaBytes;
  readonly value: KafkaBytes;
  readonly headers?: readonly {
    readonly key: string;
    readonly value: KafkaBytes;
  }[];
  readonly timestamp?: number | bigint;
  readonly topic?: string;
  readonly partition?: number;
  readonly offset?: bigint;
}

export interface KafkaMessage {
  key: Buffer | null;
  value: Buffer | null;
  headers: { key: string; value: Buffer | null }[];
  timestamp: bigint;
  topic?: string;
  partition?: number;
  offset?: bigint;
}

const metadata = "pulsar.kafka.v1";

function encode(value: KafkaBytes) {
  return value === null ? null : Buffer.from(value).toString("base64");
}

function decode(value: unknown) {
  if (value === null) {
    return null;
  }
  check(typeof value === "string", "Expected a Kafka header value");
  const buffer = Buffer.from(value, "base64");
  check(buffer.toString("base64") === value, "Invalid Kafka header encoding");
  return buffer;
}

function numberText(value: unknown) {
  check(
    typeof value === "string" && /^-?\d+$/.test(value),
    "Expected a Kafka integer",
  );
  return BigInt(value);
}

/** Preserve repeated headers, binary keys, empty values and tombstones independently. */
export function fromKafka(record: KafkaRecord): ProducerMessage {
  const { key, value, timestamp, topic, partition, offset } = record;
  if (typeof timestamp === "number") {
    integer(timestamp, "Kafka timestamp", Number.MIN_SAFE_INTEGER);
  }
  if (partition !== undefined) {
    integer(partition, "Kafka partition");
  }
  const headers = (record.headers ?? []).map((h) => [h.key, encode(h.value)]);
  const info = {
    headers,
    ...(timestamp !== undefined && { timestamp: String(timestamp) }),
    ...(topic !== undefined && { topic }),
    ...(partition !== undefined && { partition }),
    ...(offset !== undefined && { offset: String(offset) }),
  };
  return {
    data: value,
    properties: { [metadata]: stringify(info) },
    ...(key != null && { partitionKey: Buffer.from(key) }),
    ...(timestamp !== undefined &&
      timestamp >= 0 &&
      timestamp <= Number.MAX_SAFE_INTEGER && {
        eventTimestamp: Number(timestamp),
      }),
  };
}

/** Return a kafka-platform producer message, plus the original source coordinates when present. */
export function toKafka(message: Message): KafkaMessage {
  const result: KafkaMessage = {
    key: message.partitionKeyBytes ?? null,
    value: message.nullValue ? null : message.data,
    timestamp: BigInt(message.eventTimestamp || message.publishTimestamp),
    headers: [],
  };
  const encoded = message.properties[metadata];
  if (encoded === undefined) {
    result.headers = Object.entries(message.properties).map(([key, value]) => ({
      key,
      value: Buffer.from(value),
    }));
    return result;
  }
  const info = parse(encoded);
  check(
    object(info) && Array.isArray(info.headers),
    "Invalid Kafka record metadata",
  );
  result.headers = info.headers.map((pair: unknown) => {
    check(
      Array.isArray(pair) && pair.length === 2 && typeof pair[0] === "string",
      "Invalid Kafka header",
    );
    return { key: pair[0], value: decode(pair[1]) };
  });
  if (info.topic !== undefined) {
    check(typeof info.topic === "string", "Expected a Kafka topic");
    result.topic = info.topic;
  }
  if (info.partition !== undefined) {
    check(typeof info.partition === "number", "Expected a Kafka partition");
    result.partition = integer(info.partition, "Kafka partition");
  }
  if (info.offset !== undefined) {
    result.offset = numberText(info.offset);
  }
  if (info.timestamp !== undefined) {
    result.timestamp = numberText(info.timestamp);
  }
  return result;
}
