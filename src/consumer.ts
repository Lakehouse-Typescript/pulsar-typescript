import type { KeyRange } from "./key-shared.js";
import { randomUUID } from "node:crypto";
import type { Broker } from "./broker.js";
import {
  check,
  integer,
  messageId,
  validName,
  type MessageId,
  type SubscriptionType,
} from "./common.js";
import { isPending, parseBody, remaining, splitBatch } from "./payload.js";
import type { Start } from "./store.js";
import { Message } from "./message.js";
import { type Delivery, Group, type Receiver } from "./subscription.js";

export interface ConsumerOptions {
  topic: string;
  subscription: string;
  subscriptionType?: SubscriptionType;
  subscriptionInitialPosition?: "Earliest" | "Latest";
  consumerName?: string;
  priorityLevel?: number;
  stickyRanges?: readonly KeyRange[];
  durable?: boolean;
  nAckRedeliverTimeoutMs?: number;
  ackTimeoutMs?: number;
}

export type BatchHandler = (messages: readonly Message[]) => unknown;
export type SeekPosition = "Earliest" | "Latest" | MessageId;

export interface BatchOptions {
  /** Maximum number of logical messages. Defaults to 100. */
  maxMessages?: number;
  /** Wait for the first message in milliseconds. Zero waits until canceled. */
  timeoutMs?: number;
  /** Time to collect more messages after the first. Defaults to 10 ms. */
  lingerMs?: number;
  signal?: AbortSignal;
}

export class ReceiveTimeoutError extends Error {
  override readonly name = "ReceiveTimeoutError";
  constructor() {
    super("Timed out waiting for a message");
  }
}

interface Waiting {
  resolve: (message: Message) => void;
  reject: (error: unknown) => void;
  timeout?: NodeJS.Timeout;
}

interface Receipt {
  group: Group;
  entry: number;
  attempt: number;
  count: number;
  timeout?: NodeJS.Timeout;
  pending: Set<Message>;
}

export class Consumer {
  private groups: Group[] = [];
  private receiver: Receiver;
  private waiting = new Set<Waiting>();
  private buffered: Message[] = [];
  private processing = false;
  private receipts = new Map<Message, Receipt>();
  private redeliveryDelay: number;
  private ackTimeout: number;

  /** @internal */
  constructor(
    broker: Broker,
    options: ConsumerOptions,
    private release: () => void,
  ) {
    this.redeliveryDelay = integer(
      options.nAckRedeliverTimeoutMs ?? 0,
      "negative acknowledgment delay",
      0,
      2147483647,
    );
    this.ackTimeout = integer(
      options.ackTimeoutMs ?? 0,
      "acknowledgment timeout",
      0,
      2147483647,
    );
    const position = options.subscriptionInitialPosition ?? "Latest";
    check(
      position === "Earliest" || position === "Latest",
      "Invalid initial position",
    );
    this.receiver = {
      name: validName(options.consumerName ?? randomUUID(), "consumer name"),
      priority: integer(options.priorityLevel ?? 0, "priority level"),
      ...(options.stickyRanges
        ? { ranges: structuredClone(options.stickyRanges) }
        : {}),
      ready: () => this.waiting.size > 0,
      deliver: (delivery, group) => this.accept(group, delivery),
      revoke: (group) => this.clearReceipts(group),
      error: (error) => this.finish(false, error),
    };
    try {
      for (const name of broker.store.expand(options.topic)) {
        const group = broker.subscribe(
          broker.store.topic(name),
          options.subscription,
          options.subscriptionType ?? "Exclusive",
          options.durable ?? true,
          position,
          this.receiver,
        );
        this.groups.push(group);
      }
    } catch (error) {
      for (const group of this.groups) {
        group.detach(this.receiver);
      }
      throw error;
    }
  }

  private accept(group: Group, delivery: Delivery) {
    const { entry, body, attempts, count, mask } = delivery;
    const { meta, data } = parseBody(body);
    const receipt: Receipt = {
      group,
      entry,
      attempt: attempts,
      count,
      pending: new Set(),
    };
    for (const part of splitBatch(meta, data)) {
      if (part.index >= 0 && !isPending(mask, part.index)) {
        continue;
      }
      const item = part.meta;
      const key =
        item.nullPartitionKey || item.partitionKey === undefined
          ? undefined
          : Buffer.from(
              item.partitionKey,
              item.partitionKeyB64Encoded ? "base64" : "utf8",
            );
      const message = new Message(
        messageId(group.sub.topic, entry, part.index),
        group.sub.topic.name,
        part.data,
        Object.fromEntries(item.properties.map((p) => [p.key, p.value])),
        key?.toString(),
        item.orderingKey ? Buffer.from(item.orderingKey).toString() : undefined,
        meta.producerName,
        item.sequenceId ?? meta.sequenceId + BigInt(part.index),
        Number(meta.publishTime),
        Number(item.eventTime ?? meta.eventTime ?? 0n),
        attempts,
        delivery.firstOffset + BigInt(Math.max(0, part.index)),
        item.nullValue ?? false,
        key,
      );
      this.receipts.set(message, receipt);
      receipt.pending.add(message);
      const waiter = this.waiting.values().next().value;
      if (waiter) {
        this.waiting.delete(waiter);
        clearTimeout(waiter.timeout);
        waiter.resolve(message);
      } else {
        this.buffered.push(message);
      }
    }
    if (this.ackTimeout) {
      receipt.timeout = setTimeout(
        () => this.retry(receipt, 0),
        this.ackTimeout,
      );
    }
  }

  async receive(timeoutMs = 0, signal?: AbortSignal): Promise<Message> {
    check(!this.processing, "Batch processing is active");
    return this.take(timeoutMs, signal);
  }

  private async take(
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<Message> {
    check(this.groups.length, "Consumer is closed");
    integer(timeoutMs, "receive timeout", 0, 2147483647);
    signal?.throwIfAborted();
    const buffered = this.buffered.shift();
    if (buffered) {
      return buffered;
    }
    let cancel: () => void;
    const pending = new Promise<Message>((resolve, reject) => {
      const waiter: Waiting = { resolve, reject };
      cancel = () => {
        this.waiting.delete(waiter);
        clearTimeout(waiter.timeout);
        reject(signal?.reason);
      };
      signal?.addEventListener("abort", cancel, { once: true });
      this.waiting.add(waiter);
      if (timeoutMs) {
        waiter.timeout = setTimeout(() => {
          this.waiting.delete(waiter);
          reject(new ReceiveTimeoutError());
        }, timeoutMs);
      }
      for (const group of this.groups) {
        group.schedule();
      }
    });
    try {
      return await pending;
    } finally {
      signal?.removeEventListener("abort", cancel!);
    }
  }

  /** Acknowledge only after the handler has committed all its effects. */
  async processBatch(
    handle: BatchHandler,
    options: BatchOptions = {},
  ): Promise<number> {
    check(typeof handle === "function", "Expected a batch handler");
    const messages = await this.collectBatch(options, handle);
    return messages.length;
  }

  /** Collect pending messages for a later acknowledgeBatch or individual decision. */
  async batchReceive(options: BatchOptions = {}): Promise<Message[]> {
    return this.collectBatch(options);
  }

  private async collectBatch(options: BatchOptions, handle?: BatchHandler) {
    check(
      !this.processing &&
        !this.waiting.size &&
        this.receipts.size === this.buffered.length,
      "Batch processing requires an idle consumer",
    );
    const max = integer(options.maxMessages ?? 100, "batch limit", 1);
    const linger = integer(
      options.lingerMs ?? 10,
      "batch linger",
      0,
      2147483647,
    );
    const { signal, timeoutMs = 0 } = options;
    const messages: Message[] = [];
    this.processing = true;
    try {
      let end = 0;
      while (messages.length < max) {
        const remainingMs = messages.length
          ? Math.ceil(end - performance.now())
          : timeoutMs;
        if (messages.length && remainingMs <= 0) {
          break;
        }
        try {
          messages.push(await this.take(remainingMs, signal));
        } catch (error) {
          signal?.throwIfAborted();
          if (error instanceof ReceiveTimeoutError) {
            break;
          }
          throw error;
        }
        if (messages.length === 1) {
          end = performance.now() + linger;
        }
      }
      signal?.throwIfAborted();
      if (messages.length) {
        this.assertPending(messages);
        if (handle) {
          await handle(Object.freeze(messages));
          signal?.throwIfAborted();
          this.assertPending(messages);
          this.commitBatch(messages);
        }
      }
      return messages;
    } catch (error) {
      for (const msg of messages) {
        const receipt = this.receipts.get(msg);
        if (receipt) {
          this.retry(receipt, this.redeliveryDelay);
        }
      }
      throw error;
    } finally {
      this.processing = false;
    }
  }

  private assertPending(messages: readonly Message[]) {
    check(
      messages.every((m) => this.receipts.has(m)),
      "Batch delivery expired or consumer closed",
    );
  }

  private commitBatch(messages: readonly Message[]) {
    const masks = new Map<Receipt, bigint[]>();
    for (const msg of messages) {
      const receipt = this.receipts.get(msg)!;
      const index = msg.id.batchIndex;
      const mask = masks.get(receipt);
      if (!mask) {
        masks.set(
          receipt,
          index < 0 ? [] : remaining(receipt.count, index, false),
        );
      } else if (index >= 0) {
        const word = index >>> 6;
        mask[word] = mask[word]! & ~(1n << BigInt(index & 63));
      }
    }
    Group.acknowledgeBatch(
      this.receiver,
      Array.from(masks, ([receipt, mask]) => ({
        group: receipt.group,
        entry: receipt.entry,
        attempt: receipt.attempt,
        mask,
      })),
    );
    for (const msg of messages) {
      this.forget(msg, this.receipts.get(msg)!);
    }
  }

  private forget(message: Message, receipt: Receipt) {
    this.receipts.delete(message);
    receipt.pending.delete(message);
    if (!receipt.pending.size) {
      clearTimeout(receipt.timeout);
    }
  }

  private ack(message: Message, cumulative: boolean) {
    const receipt = this.receipts.get(message);
    check(receipt, "Message is not pending on this consumer");
    const { group, count, entry, attempt } = receipt;
    const index = message.id.batchIndex;
    const mask = index === -1 ? [] : remaining(count, index, cumulative);
    check(
      group.acknowledge(this.receiver, entry, cumulative, mask, attempt),
      "Stale delivery",
    );
    if (cumulative) {
      for (const [msg, r] of this.receipts) {
        if (
          r.group === group &&
          (r.entry < entry || (r.entry === entry && msg.id.batchIndex <= index))
        ) {
          this.forget(msg, r);
        }
      }
      this.buffered = this.buffered.filter((msg) => this.receipts.has(msg));
    } else {
      this.forget(message, receipt);
    }
  }

  async acknowledge(message: Message) {
    check(!this.processing, "Batch processing is active");
    this.ack(message, false);
  }

  /** Commit any selection of this consumer's pending messages in one transaction. */
  async acknowledgeBatch(messages: readonly Message[]) {
    check(!this.processing, "Batch processing is active");
    check(this.groups.length, "Consumer is closed");
    if (messages.length) {
      const unique = [...new Set(messages)];
      this.assertPending(unique);
      this.commitBatch(unique);
    }
  }

  async acknowledgeCumulative(message: Message) {
    check(!this.processing, "Batch processing is active");
    this.ack(message, true);
  }

  private retry(receipt: Receipt, delay: number) {
    const { group, entry, attempt } = receipt;
    group.redeliver(this.receiver, [entry], delay, attempt);
    for (const msg of receipt.pending) {
      this.forget(msg, receipt);
    }
    this.buffered = this.buffered.filter((msg) => this.receipts.has(msg));
  }

  negativeAcknowledge(message: Message) {
    check(!this.processing, "Batch processing is active");
    const receipt = this.receipts.get(message);
    check(receipt, "Message is not pending on this consumer");
    this.retry(receipt, this.redeliveryDelay);
  }

  private reset(start: Start | { offsets: ReadonlyMap<number, bigint> }) {
    check(!this.processing, "Batch processing is active");
    check(this.groups.length, "Consumer is closed");
    Group.reposition(this.groups, start);
    this.clearReceipts();
  }

  async seek(position: SeekPosition) {
    if (typeof position === "string") {
      check(
        position === "Earliest" || position === "Latest",
        "Invalid position",
      );
      this.reset(position);
    } else {
      check(
        this.groups.length === 1 &&
          position.ledgerId === BigInt(this.groups[0]!.sub.topic.id),
        "Message ID belongs to another topic",
      );
      this.reset({
        entry: integer(Number(position.entryId), "entry"),
        batchIndex: integer(position.batchIndex, "batch index", -1),
      });
    }
  }

  /** Restore next logical offsets for this subscription. Unseen partitions start at zero. */
  async seekOffsets(offsets: ReadonlyMap<number, bigint>) {
    this.reset({ offsets });
  }

  async seekTimestamp(timestamp: number) {
    this.reset({ timestamp: integer(timestamp, "timestamp") });
  }
  isConnected() {
    return this.groups.length > 0;
  }

  private clearReceipts(group?: Group) {
    for (const [message, receipt] of this.receipts) {
      if (!group || receipt.group === group) {
        this.forget(message, receipt);
      }
    }
    this.buffered = this.buffered.filter((message) =>
      this.receipts.has(message),
    );
  }

  private finish(
    unsubscribe: boolean,
    error: unknown = new Error("Consumer is closed"),
  ) {
    if (unsubscribe) {
      check(
        this.groups.every((g) => g.size === 1),
        "Subscription has other consumers",
      );
    }
    for (const group of this.groups) {
      group.detach(this.receiver, unsubscribe);
    }
    this.groups = [];
    this.clearReceipts();
    for (const waiter of this.waiting) {
      clearTimeout(waiter.timeout);
      waiter.reject(error);
    }
    this.waiting.clear();
    this.release();
  }
  async unsubscribe() {
    this.finish(true);
  }
  async close() {
    this.finish(false);
  }
}
