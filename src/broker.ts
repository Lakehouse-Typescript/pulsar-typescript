import { checkRanges } from "./key-shared.js";
import { randomUUID } from "node:crypto";
import {
  check,
  integer,
  modes,
  validName,
  type Topic,
  type SubscriptionType,
} from "./common.js";
import { ServerError, type Schema } from "./generated/PulsarApi_pb.js";
import { envelope } from "./payload.js";
import { Group, type Receiver } from "./subscription.js";
import { Store, type Start } from "./store.js";

export interface BrokerOptions {
  dataDirectory?: string;
  maxMessageSize?: number;
  deduplication?: boolean;
}

export interface Writer {
  topic: Topic;
  name: string;
  exclusive: boolean;
  lastSequence: bigint;
}

export class Broker {
  readonly store: Store;
  readonly maxMessageSize: number;
  private producers = new Map<number, Map<string, Writer>>();
  private groups = new Map<number, Group>();
  private topics = new Map<number, Set<Group>>();
  private closed = false;

  constructor(options: BrokerOptions) {
    this.maxMessageSize = integer(
      options.maxMessageSize ?? 5 * 1024 * 1024,
      "maxMessageSize",
      64,
      64 * 1024 * 1024,
    );
    this.store = new Store(
      options.dataDirectory ?? "./pulsar-data",
      options.deduplication ?? false,
    );
  }

  assertOpen() {
    check(!this.closed, "Broker is closed", ServerError.ServiceNotReady);
  }

  producer(
    topic: Topic,
    name: string = randomUUID(),
    exclusive = false,
    schema?: Schema,
  ) {
    this.assertOpen();
    validName(name, "producer name");
    const writers = this.producers.get(topic.id) ?? new Map<string, Writer>();
    check(
      !writers.has(name) &&
        (!writers.size ||
          (!exclusive && ![...writers.values()].some((p) => p.exclusive))),
      "Producer name or topic already in use",
      ServerError.ProducerBusy,
    );
    if (schema) {
      this.store.registered(topic.name, schema);
    }
    const writer = {
      topic,
      name,
      exclusive,
      lastSequence: this.store.lastSequence(topic, name),
    };
    writers.set(name, writer);
    this.producers.set(topic.id, writers);
    return writer;
  }

  release(writer: Writer) {
    const writers = this.producers.get(writer.topic.id);
    if (writers?.get(writer.name) === writer) {
      writers.delete(writer.name);
    }
    if (!writers?.size) {
      this.producers.delete(writer.topic.id);
    }
  }

  publish(
    writer: Writer,
    body: Buffer,
    first: bigint,
    highest?: bigint,
    count?: number,
  ) {
    this.assertOpen();
    check(
      this.producers.get(writer.topic.id)?.get(writer.name) === writer,
      "Producer closed",
      ServerError.ProducerFenced,
    );
    const value = envelope(body, this.maxMessageSize);
    check(value.meta.producerName === writer.name, "Producer name mismatch");
    check(count === undefined || count === value.count, "Batch count mismatch");
    const last =
      highest ??
      value.meta.highestSequenceId ??
      first + BigInt(value.count - 1);
    const entry = this.store.append(
      writer.topic,
      writer.name,
      value,
      first,
      last,
    );
    if (last > writer.lastSequence) {
      writer.lastSequence = last;
    }
    for (const group of this.topics.get(writer.topic.id) ?? []) {
      group.schedule();
    }
    return entry;
  }

  subscribe(
    topic: Topic,
    name: string,
    mode: SubscriptionType,
    durable: boolean,
    start: Start,
    member: Receiver,
  ) {
    this.assertOpen();
    validName(name, "subscription");
    check(modes.includes(mode), "Unknown subscription type");
    if (member.ranges) {
      check(mode === "KeyShared", "Sticky ranges require KeyShared");
      checkRanges(member.ranges);
    }
    const sub = this.store.subscribe(topic, name, durable, start);
    let group = this.groups.get(sub.id);
    if (!group) {
      const set = this.topics.get(topic.id) ?? new Set<Group>();
      const created: Group = new Group(this.store, sub, mode, () => {
        set.delete(created);
        if (!set.size) {
          this.topics.delete(topic.id);
        }
        this.groups.delete(sub.id);
      });
      set.add(created);
      this.topics.set(topic.id, set);
      this.groups.set(sub.id, created);
      group = created;
    }
    check(
      group.mode === mode,
      "Subscription type differs from existing consumers",
      ServerError.ConsumerBusy,
    );
    group.add(member);
    return group;
  }

  stats(topic: Topic) {
    return this.store.stats(
      topic,
      this.producers.get(topic.id)?.size ?? 0,
      (id) => this.groups.get(id)?.size ?? 0,
    );
  }

  close() {
    if (this.closed) {
      return;
    }
    this.closed = true;
    this.store.close();
  }
}
