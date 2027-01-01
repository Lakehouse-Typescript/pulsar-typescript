import { check, integer } from "../common.js";
import type { Message } from "../message.js";
import type { Producer, ProducerMessage } from "../producer.js";
import { pulsarPosition } from "./checkpoints.js";
import { object, parse, stringify } from "./json.js";

type Row = Record<string, unknown>;
export type RowKind = "INSERT" | "UPDATE_BEFORE" | "UPDATE_AFTER" | "DELETE";
type Routing = Pick<
  ProducerMessage,
  "partitionKey" | "orderingKey" | "sequenceId"
>;
type Publisher = Pick<Producer, "send">;
export interface AirbyteRecord {
  readonly stream: string;
  readonly namespace?: string | null;
  readonly emitted_at: number;
  readonly data: Row;
  readonly [key: string]: unknown;
}

/** Give SeaTunnel the original serialized envelope so its schema and change handling apply. */
export function* debeziumRecords(messages: Iterable<Message>) {
  for (const message of messages) {
    const { topic, partition, offset } = pulsarPosition(message);
    yield {
      topic: topic.slice(topic.lastIndexOf("/") + 1),
      partition,
      offset,
      key: message.partitionKey ?? null,
      value: message.data.length ? message.data : null,
      headers: message.properties,
    };
  }
}

function rowKind(kind: unknown): asserts kind is RowKind {
  check(
    kind === "INSERT" ||
      kind === "UPDATE_BEFORE" ||
      kind === "UPDATE_AFTER" ||
      kind === "DELETE",
    "Expected a SeaTunnel row kind",
  );
}

/** Supply directly to pipeline(...).write(). Each send completes before the next row. */
export function seaTunnelSink<T extends object = Row>(
  producer: Publisher,
  route?: (row: T, kind: RowKind) => Routing,
) {
  return async (
    row: T,
    context: { kind: RowKind; signal: AbortSignal },
  ): Promise<void> => {
    context.signal.throwIfAborted();
    rowKind(context.kind);
    await producer.send({
      ...route?.(row, context.kind),
      data: stringify(row),
      properties: {
        "content-type": "application/json",
        "seatunnel.kind": context.kind,
      },
    });
  };
}

/** Use the caller's Change constructor so the pipeline recognizes its own instances. */
export function* seaTunnelChanges<T>(
  messages: Iterable<Message>,
  Change: new (row: Row, kind: RowKind) => T,
) {
  for (const message of messages) {
    const kind = message.properties["seatunnel.kind"];
    rowKind(kind);
    const row = parse(message.data);
    check(object(row), "Expected a SeaTunnel row");
    yield new Change(row, kind);
  }
}

function validateRecord(input: unknown): asserts input is AirbyteRecord {
  check(
    object(input) &&
      typeof input.stream === "string" &&
      input.stream.trim() &&
      (input.namespace == null || typeof input.namespace === "string") &&
      typeof input.emitted_at === "number" &&
      object(input.data),
    "Expected an Airbyte record",
  );
  integer(input.emitted_at, "Airbyte emission time");
  check(
    input.file_reference == null,
    "Airbyte publication requires inline row data",
  );
}

/** Pass this callback to checkpointDestination. A STATE can advance after the last flush. */
export function airbyteWriter<T extends AirbyteRecord = AirbyteRecord>(
  producer: Pick<Producer, "send" | "flush">,
  route?: (record: T) => Routing,
) {
  return async (records: AsyncIterable<T>, signal: AbortSignal) => {
    signal.throwIfAborted();
    for await (const record of records) {
      signal.throwIfAborted();
      validateRecord(record);
      const properties: Record<string, string> = {
        "content-type": "application/json",
        "airbyte.stream": record.stream,
      };
      if (record.namespace != null) {
        properties["airbyte.namespace"] = record.namespace;
      }
      await producer.send({
        ...route?.(record),
        data: stringify(record),
        properties,
        eventTimestamp: record.emitted_at,
      });
    }
    signal.throwIfAborted();
    await producer.flush();
    signal.throwIfAborted();
  };
}

export function* airbyteRecords(
  messages: Iterable<Message>,
): Generator<AirbyteRecord> {
  for (const message of messages) {
    const record = parse(message.data);
    validateRecord(record);
    yield record;
  }
}
