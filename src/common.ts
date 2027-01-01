import { ServerError } from "./generated/PulsarApi_pb.js";

export class PulsarError extends Error {
  override readonly name = "PulsarError";
  constructor(
    message: string,
    readonly code: ServerError = ServerError.NotAllowedError,
  ) {
    super(message);
  }
}

export function check(
  value: unknown,
  message: string,
  code?: ServerError,
): asserts value {
  if (!value) {
    throw new PulsarError(message, code);
  }
}

export function integer(
  value: number,
  label: string,
  min = 0,
  max = Number.MAX_SAFE_INTEGER,
) {
  check(
    Number.isSafeInteger(value) && value >= min && value <= max,
    "Invalid " + label,
  );
  return value;
}

export function validName(name: string, label: string) {
  check(
    typeof name === "string" &&
      name.trim() &&
      name.length <= 1024 &&
      !/[\p{Cc}]/u.test(name),
    "Invalid " + label,
  );
  return name;
}

export function topicName(input: string): string {
  const name = validName(input, "topic");
  const parts = name.replace(/^persistent:\/\//, "").split("/");
  if (parts.length === 1 && !name.includes("://")) {
    parts.unshift("public", "default");
  }
  check(
    parts.length === 3 &&
      parts.every((p) => p && p !== "." && p !== ".." && !/[\s?#:]/.test(p)),
    "Expected a persistent topic name or tenant/namespace/topic",
    ServerError.InvalidTopicName,
  );
  return "persistent://" + parts.join("/");
}

export function partitionIndex(name: string) {
  const suffix = /-partition-(0|[1-9]\d*)$/.exec(name);
  return suffix
    ? integer(Number(suffix[1]), "partition index", 0, 2147483647)
    : -1;
}

export function javaHash(key: string) {
  let hash = 0;
  for (let i = 0; i < key.length; i++) {
    hash = (Math.imul(hash, 31) + key.charCodeAt(i)) | 0;
  }
  return hash & 0x7fffffff;
}

export const MAX_SEQUENCE = (1n << 63n) - 1n;
export const UINT64_MAX = (1n << 64n) - 1n;

export type SubscriptionType =
  "Exclusive" | "Shared" | "Failover" | "KeyShared";
export const modes: readonly SubscriptionType[] = [
  "Exclusive",
  "Shared",
  "Failover",
  "KeyShared",
];

export interface MessageId {
  readonly ledgerId: bigint;
  readonly entryId: bigint;
  readonly partition: number;
  readonly batchIndex: number;
}

export function messageId(
  topic: Topic,
  entry: number,
  batchIndex = -1,
): MessageId {
  return Object.freeze({
    ledgerId: BigInt(topic.id),
    entryId: BigInt(entry),
    partition: partitionIndex(topic.name),
    batchIndex,
  });
}

export interface Topic {
  id: number;
  name: string;
}
export interface Subscription {
  id: number;
  topic: Topic;
  name: string;
  durable: boolean;
}
