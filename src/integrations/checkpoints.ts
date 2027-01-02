import { createHash } from "node:crypto";
import { check, integer, MAX_SEQUENCE, validName } from "../common.js";
import type { Message } from "../message.js";

export interface OffsetRange {
  readonly partition: number;
  readonly from: bigint;
  readonly to: bigint;
}

export interface CheckpointBatch {
  readonly id: string;
  readonly digest: string;
  readonly ranges: readonly OffsetRange[];
}

/** Reserve a fixed number of producer sequences per input offset, one producer per source partition. */
export function outputSequence(
  offset: bigint,
  index: number,
  width = 2,
): bigint {
  integer(width, "outputs per message", 1);
  integer(index, "output index", 0, width - 1);
  check(typeof offset === "bigint" && offset >= 0n, "Invalid source offset");
  const sequence = offset * BigInt(width) + BigInt(index);
  check(sequence <= MAX_SEQUENCE, "Output exceeds the Pulsar sequence range");
  return sequence;
}

/** A physical partition's cursor in the logical topic. Unpartitioned topics use partition zero. */
export function pulsarPosition(message: Message) {
  const { partition } = message.id;
  const topic =
    partition === -1
      ? message.topic
      : message.topic.slice(0, message.topic.lastIndexOf("-partition-"));
  return { topic, partition: Math.max(0, partition), offset: message.offset };
}

/** Validate continuity within each partition, optionally from a saved next-offset map. */
export function pulsarRanges(
  messages: Iterable<Message>,
  start?: ReadonlyMap<number, bigint>,
): OffsetRange[] {
  const ranges = new Map<number, OffsetRange>();
  const ledgers = new Map<number, bigint>();
  let source: string | undefined;
  for (const msg of messages) {
    const { topic, partition, offset } = pulsarPosition(msg);
    source ??= topic;
    check(source === topic, "Use a single Pulsar topic per checkpoint");
    const previous = ledgers.get(partition);
    check(
      previous === undefined || previous === msg.id.ledgerId,
      "Pulsar ledger changed within a partition",
    );
    ledgers.set(partition, msg.id.ledgerId);
    const range = ranges.get(partition);
    const expected =
      range?.to ?? (start ? (start.get(partition) ?? 0n) : offset);
    check(
      offset === expected,
      "Expected offset " +
        expected +
        " in partition " +
        partition +
        ", got " +
        offset,
    );
    ranges.set(partition, {
      partition,
      from: range?.from ?? offset,
      to: offset + 1n,
    });
  }
  return [...ranges.values()].sort((a, b) => a.partition - b.partition);
}

/** Build a LakeFlow checkpoint input from immutable message fields. Retries retain their identity. */
export function checkpointBatch(
  messages: readonly Message[],
  version = "1",
): CheckpointBatch {
  check(messages.length, "A checkpoint requires at least one message");
  validName(version, "transformation version");
  const ranges = pulsarRanges(messages);
  const identity = createHash("sha256");
  const content = createHash("sha256").update(JSON.stringify(version));
  for (const message of messages) {
    const { ledgerId, entryId, batchIndex } = message.id;
    identity.update(
      JSON.stringify([
        message.topic,
        String(ledgerId),
        String(entryId),
        batchIndex,
      ]),
    );
    content
      .update(
        JSON.stringify([
          message.producerName,
          String(message.sequenceId),
          message.publishTimestamp,
          message.eventTimestamp,
          message.partitionKeyBytes?.toString("base64"),
          message.nullValue,
          message.orderingKey,
          Object.entries(message.properties),
          message.data.byteLength,
        ]),
      )
      .update(message.data);
  }
  const id = "pulsar/" + identity.digest("hex");
  return { id, digest: content.update(id).digest("hex"), ranges };
}
