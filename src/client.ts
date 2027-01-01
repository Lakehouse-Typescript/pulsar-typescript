import type { Broker } from "./broker.js";
import { check } from "./common.js";
import { Producer, type ProducerOptions } from "./producer.js";
import { Consumer, type ConsumerOptions } from "./consumer.js";

export class PulsarClient {
  private resources = new Set<Consumer | Producer>();
  private closed = false;
  /** @internal */
  constructor(
    private broker: Broker,
    private release: () => void,
  ) {}

  async createProducer(options: ProducerOptions) {
    check(!this.closed, "Client is closed");
    const producer: Producer = new Producer(this.broker, options, () =>
      this.resources.delete(producer),
    );
    this.resources.add(producer);
    return producer;
  }

  async subscribe(options: ConsumerOptions) {
    check(!this.closed, "Client is closed");
    const consumer: Consumer = new Consumer(this.broker, options, () =>
      this.resources.delete(consumer),
    );
    this.resources.add(consumer);
    return consumer;
  }

  async getPartitionsForTopic(topic: string) {
    check(!this.closed, "Client is closed");
    return this.broker.store.expand(topic);
  }

  async close() {
    this.closed = true;
    await Promise.all([...this.resources].map((resource) => resource.close()));
    this.release();
  }
}
