import { randomUUID } from "node:crypto";
import type { Broker, Writer } from "./broker.js";
import {
  check,
  integer,
  javaHash,
  messageId,
  topicName,
  MAX_SEQUENCE,
  type MessageId,
} from "./common.js";
import {
  MessageMetadata,
  Schema_Type,
  type Schema,
} from "./generated/PulsarApi_pb.js";
import { pack } from "./payload.js";

export interface ProducerOptions {
  topic: string;
  producerName?: string;
  initialSequenceId?: number;
  schema?: { schemaType: string; name?: string; schema?: string };
  accessMode?: string;
}

export interface ProducerMessage {
  /** null writes a Pulsar tombstone. An empty buffer is a regular value. */
  data: Uint8Array | string | null;
  properties?: Record<string, string>;
  sequenceId?: number | bigint;
  partitionKey?: string | Uint8Array;
  orderingKey?: string;
  eventTimestamp?: number;
  deliverAt?: number;
  deliverAfter?: number;
}

function schemaFor(info: ProducerOptions["schema"]): Schema | undefined {
  if (!info || info.schemaType === "Bytes") {
    return;
  }
  const type = Schema_Type[info.schemaType as keyof typeof Schema_Type];
  check(typeof type === "number", "Unknown schema type");
  return {
    type,
    name: info.name ?? info.schemaType,
    schemaData: Buffer.from(info.schema ?? ""),
    properties: [],
  };
}

export class Producer {
  private writers: Writer[] = [];
  private sequence: bigint;
  readonly topic: string;
  readonly name: string;

  /** @internal */
  constructor(
    private broker: Broker,
    options: ProducerOptions,
    private release: () => void,
  ) {
    this.topic = topicName(options.topic);
    this.name = options.producerName ?? randomUUID();
    check(
      !options.accessMode ||
        ["Shared", "Exclusive"].includes(options.accessMode),
      "Expected Shared or Exclusive producer access",
    );
    this.sequence = BigInt(
      integer(options.initialSequenceId ?? -1, "initial sequence", -1),
    );
    const schema = schemaFor(options.schema);
    try {
      for (const name of broker.store.expand(this.topic)) {
        const writer = broker.producer(
          broker.store.topic(name),
          this.name,
          options.accessMode === "Exclusive",
          schema,
        );
        if (writer.lastSequence > this.sequence) {
          this.sequence = writer.lastSequence;
        }
        this.writers.push(writer);
      }
    } catch (error) {
      for (const writer of this.writers) {
        broker.release(writer);
      }
      throw error;
    }
  }

  async send(message: ProducerMessage): Promise<MessageId> {
    check(this.writers.length, "Producer is closed");
    check(
      typeof message.data === "string" ||
        message.data instanceof Uint8Array ||
        message.data === null,
      "Expected string, bytes or null",
    );
    const now = Date.now();
    const id = message.sequenceId;
    const sequence =
      typeof id === "number"
        ? BigInt(integer(id, "sequence ID"))
        : (id ?? this.sequence + 1n);
    check(sequence >= 0n && sequence <= MAX_SEQUENCE, "Invalid sequence ID");
    // Sequence-based rotation sends an unkeyed retry back to its original partition.
    const binary = message.partitionKey instanceof Uint8Array;
    const key =
      message.partitionKey instanceof Uint8Array
        ? Buffer.from(message.partitionKey).toString("base64")
        : message.partitionKey;
    const index =
      key === undefined
        ? Number(sequence % BigInt(this.writers.length))
        : javaHash(key) % this.writers.length;
    const writer = this.writers[index]!;
    const meta = MessageMetadata.create({
      producerName: this.name,
      sequenceId: sequence,
      publishTime: BigInt(now),
      properties: Object.entries(message.properties ?? {}).map(
        ([key, value]) => ({ key, value }),
      ),
    });
    if (key !== undefined) {
      meta.partitionKey = key;
      if (binary) {
        meta.partitionKeyB64Encoded = true;
      }
    }
    if (message.data === null) {
      meta.nullValue = true;
    }
    if (message.orderingKey !== undefined) {
      meta.orderingKey = Buffer.from(message.orderingKey);
    }
    if (message.eventTimestamp !== undefined) {
      meta.eventTime = BigInt(
        integer(message.eventTimestamp, "event timestamp"),
      );
    }
    check(
      message.deliverAfter === undefined || message.deliverAt === undefined,
      "Choose one delivery timestamp",
    );
    if (message.deliverAfter !== undefined) {
      meta.deliverAtTime = BigInt(
        now + integer(message.deliverAfter, "delivery delay"),
      );
    }
    if (message.deliverAt !== undefined) {
      meta.deliverAtTime = BigInt(
        integer(message.deliverAt, "delivery timestamp"),
      );
    }
    const data =
      typeof message.data === "string"
        ? Buffer.from(message.data)
        : (message.data ?? Buffer.alloc(0));
    const entry = this.broker.publish(writer, pack(meta, data), sequence);
    if (sequence > this.sequence) {
      this.sequence = sequence;
    }
    return messageId(writer.topic, entry);
  }

  async flush() {
    check(this.writers.length, "Producer is closed");
  }
  getProducerName() {
    return this.name;
  }
  getTopic() {
    return this.topic;
  }
  isConnected() {
    return this.writers.length > 0;
  }
  async close() {
    for (const writer of this.writers) {
      this.broker.release(writer);
    }
    this.writers = [];
    this.release();
  }
}
