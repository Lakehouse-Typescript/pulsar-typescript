import type { MessageId } from "./common.js";

export class Message {
  /** @internal */
  constructor(
    readonly id: MessageId,
    readonly topic: string,
    readonly data: Buffer,
    readonly properties: Readonly<Record<string, string>>,
    readonly partitionKey: string | undefined,
    readonly orderingKey: string | undefined,
    readonly producerName: string,
    readonly sequenceId: bigint,
    readonly publishTimestamp: number,
    readonly eventTimestamp: number,
    readonly redeliveryCount: number,
    /** Zero-based logical position within this physical topic, including each member of a batch. */
    readonly offset: bigint,
    readonly nullValue: boolean,
    readonly partitionKeyBytes: Buffer | undefined,
  ) {}
  getData() {
    return this.data;
  }
  getTopicName() {
    return this.topic;
  }
  getMessageId() {
    return this.id;
  }
  getProperties() {
    return this.properties;
  }
  getPartitionKey() {
    return this.partitionKey ?? "";
  }
  getOrderingKey() {
    return this.orderingKey ?? "";
  }
  getPublishTimestamp() {
    return this.publishTimestamp;
  }
  getEventTimestamp() {
    return this.eventTimestamp;
  }
  getProducerName() {
    return this.producerName;
  }
  getRedeliveryCount() {
    return this.redeliveryCount;
  }
}
