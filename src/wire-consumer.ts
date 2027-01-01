import type { KeyRange } from "./key-shared.js";
import { randomUUID } from "node:crypto";
import type { Broker } from "./broker.js";
import {
  check,
  integer,
  modes,
  partitionIndex,
  UINT64_MAX,
  MAX_SEQUENCE,
  type Topic,
} from "./common.js";
import {
  BaseCommand_Type as Type,
  type BaseCommand,
  type MessageIdData,
  type CommandSubscribe,
  type CommandAck,
  type CommandSeek,
  type CommandRedeliverUnacknowledgedMessages,
} from "./generated/PulsarApi_pb.js";
import { Group, type Delivery, type Receiver } from "./subscription.js";
import type { Start } from "./store.js";

export function wireId(topic: Topic, entry: number): MessageIdData {
  return {
    ledgerId: BigInt(topic.id),
    entryId: entry < 0 ? UINT64_MAX : BigInt(entry),
    partition: partitionIndex(topic.name),
    ackSet: [],
  };
}

function position(topic: Topic, id: MessageIdData): Start {
  if (id.ledgerId === UINT64_MAX && id.entryId === UINT64_MAX) {
    return "Earliest";
  }
  if (id.ledgerId === MAX_SEQUENCE && id.entryId === MAX_SEQUENCE) {
    return "Latest";
  }
  check(
    id.ledgerId === BigInt(topic.id),
    "Message ID belongs to another topic",
  );
  return {
    entry: integer(Number(id.entryId), "entry"),
    batchIndex: id.batchIndex ?? -1,
  };
}

export interface Transport {
  send(command: BaseCommand, body?: Buffer): void;
  writable(): boolean;
  error(error: unknown): void;
}

export class WireConsumer implements Receiver {
  readonly name: string;
  readonly priority: number;
  readonly ranges?: readonly KeyRange[];
  readonly group: Group;
  private epoch: bigint | undefined;
  permits = 0;

  constructor(
    broker: Broker,
    private transport: Transport,
    private config: CommandSubscribe,
  ) {
    this.name = config.consumerName || randomUUID();
    this.priority = config.priorityLevel ?? 0;
    this.epoch = config.consumerEpoch;
    const topic = broker.store.topic(
      config.topic,
      config.forceTopicCreation !== false,
    );
    const mode = modes[config.subType];
    check(mode, "Unknown subscription type");
    check(
      !config.readCompacted && !config.replicateSubscriptionState,
      "Expected a local, uncompacted subscription",
    );
    if (config.keySharedMeta?.keySharedMode === 1) {
      this.ranges = config.keySharedMeta.hashRanges;
    }
    if (config.schema) {
      broker.store.registered(topic.name, config.schema);
    }
    let start: Start = config.initialPosition === 1 ? "Earliest" : "Latest";
    if (config.startMessageId) {
      start = position(topic, config.startMessageId);
    }
    if (config.startMessageRollbackDurationSec) {
      start = {
        timestamp: Math.max(
          0,
          Date.now() - Number(config.startMessageRollbackDurationSec) * 1000,
        ),
      };
    }
    this.group = broker.subscribe(
      topic,
      config.subscription,
      mode,
      config.durable !== false,
      start,
      this,
    );
  }

  ready() {
    return this.permits > 0 && this.transport.writable();
  }
  error(error: unknown) {
    this.transport.error(error);
  }
  active(isActive: boolean) {
    this.transport.send({
      type: Type.ACTIVE_CONSUMER_CHANGE,
      activeConsumerChange: { consumerId: this.config.consumerId, isActive },
    });
  }

  flow(permits: number) {
    this.permits = Math.min(0x7fffffff, this.permits + permits);
    this.group.schedule();
  }

  deliver(delivery: Delivery) {
    const { entry, body, attempts, count, mask } = delivery;
    this.permits -= count;
    this.transport.send(
      {
        type: Type.MESSAGE,
        message: {
          consumerId: this.config.consumerId,
          messageId: wireId(this.group.sub.topic, entry),
          ackSet: mask,
          redeliveryCount: attempts,
          ...(this.epoch === undefined ? {} : { consumerEpoch: this.epoch }),
        },
      },
      body,
    );
  }

  private entry(id: MessageIdData) {
    check(
      id.ledgerId === BigInt(this.group.sub.topic.id),
      "Message ID belongs to another topic",
    );
    return integer(Number(id.entryId), "entry");
  }

  acknowledge(command: CommandAck) {
    check(
      command.txnidLeastBits === undefined &&
        command.txnidMostBits === undefined,
      "Expected a nontransactional acknowledgment",
    );
    check(
      command.ackType === 0 || command.ackType === 1,
      "Unknown acknowledgment type",
    );
    const ids = command.messageId;
    check(ids.length > 0, "Expected a message ID");
    if (ids.length === 1) {
      const id = ids[0]!;
      this.group.acknowledge(
        this,
        this.entry(id),
        command.ackType === 1,
        id.ackSet,
      );
      return;
    }
    check(
      command.ackType === 0,
      "Cumulative acknowledgment requires one message ID",
    );
    const masks = new Map<number, bigint[]>();
    for (const id of ids) {
      const entry = this.entry(id);
      const previous = masks.get(entry);
      if (!previous) {
        masks.set(entry, id.ackSet);
        continue;
      }
      // Bits are pending indexes. A full-entry ACK has no words and wins
      // over any partial ACK. Keep the widest mask for size validation.
      const length = Math.max(previous.length, id.ackSet.length);
      masks.set(
        entry,
        Array.from(
          { length },
          (_, i) => (previous[i] ?? 0n) & (id.ackSet[i] ?? 0n),
        ),
      );
    }
    Group.acknowledgeBatch(
      this,
      Array.from(masks, ([entry, mask]) => ({
        group: this.group,
        entry,
        mask,
      })),
    );
  }

  redeliver(command: CommandRedeliverUnacknowledgedMessages) {
    if (command.consumerEpoch !== undefined) {
      this.epoch = command.consumerEpoch;
    }
    this.group.redeliver(
      this,
      command.messageIds.length
        ? command.messageIds.map((id) => this.entry(id))
        : undefined,
    );
  }

  seek(command: CommandSeek) {
    if (command.messageId) {
      this.group.seek(position(this.group.sub.topic, command.messageId));
    } else {
      this.group.seek({
        timestamp: integer(
          Number(command.messagePublishTime),
          "seek timestamp",
        ),
      });
    }
  }

  close(unsubscribe = false) {
    this.group.detach(this, unsubscribe);
  }
}
