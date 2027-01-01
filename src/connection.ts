import type { Socket } from "node:net";
import { timingSafeEqual } from "node:crypto";
import { debuglog } from "node:util";
import { type Broker, type Writer } from "./broker.js";
import { check, PulsarError, topicName, UINT64_MAX } from "./common.js";
import {
  BaseCommand_Type as Type,
  type BaseCommand,
  ServerError,
  type CommandConnect,
} from "./generated/PulsarApi_pb.js";
import { encodeFrame, FrameReader, verifyPayload } from "./frames.js";
import { WireConsumer, wireId } from "./wire-consumer.js";

const debug = debuglog("pulsar");
const schemaVersion = Buffer.alloc(8);
const commandNames = new Map<number, string>(
  Object.entries(Type).map(([name, value]) => [value, name]),
);

function matches(data: Uint8Array | undefined, token: string) {
  const expected = Buffer.from(token);
  return (
    data && data.length === expected.length && timingSafeEqual(data, expected)
  );
}

export class Connection {
  private producers = new Map<bigint, Writer>();
  private consumers = new Map<bigint, WireConsumer>();
  private connected = false;
  private closed = false;
  private probing = false;

  constructor(
    private socket: Socket,
    private broker: Broker,
    private url: string,
    private token: string | undefined,
  ) {
    const reader = new FrameReader(broker.maxMessageSize + 65536);
    socket.setNoDelay(true);
    socket.setTimeout(15000);
    socket.on("timeout", () => {
      if (!this.connected || this.probing) {
        return this.close();
      }
      this.probing = true;
      this.send({ type: Type.PING, ping: {} });
    });
    socket.on("data", (data: Buffer) => {
      try {
        reader.push(data, (cmd, payload) => {
          if (this.closed) {
            return;
          }
          this.probing = false;
          debug("in %s (%d bytes)", commandNames.get(cmd.type), payload.length);
          try {
            this.handle(cmd, payload);
          } catch (error) {
            this.failure(cmd, error);
          }
        });
      } catch (error) {
        this.error(error);
      }
    });
    socket.on("drain", () => {
      socket.resume();
      for (const consumer of this.consumers.values()) {
        consumer.group.schedule();
      }
    });
    socket.on("error", (error) => this.error(error));
    socket.once("close", () => this.close());
  }

  send(cmd: BaseCommand, payload?: Buffer) {
    if (this.closed || this.socket.destroyed) {
      return;
    }
    debug("out %s", commandNames.get(cmd.type));
    if (!this.socket.write(encodeFrame(cmd, payload))) {
      this.socket.pause();
    }
  }

  writable() {
    return (
      !this.closed && this.socket.writable && !this.socket.writableNeedDrain
    );
  }

  private success(requestId: bigint) {
    this.send({ type: Type.SUCCESS, success: { requestId } });
  }

  private consumer(id: bigint) {
    const consumer = this.consumers.get(id);
    check(consumer, "Unknown consumer", ServerError.ConsumerNotFound);
    return consumer;
  }

  private connect(config: CommandConnect) {
    check(!this.connected, "Already connected");
    check(
      (config.protocolVersion ?? 0) >= 6,
      "Protocol version 6 or later required",
      ServerError.UnsupportedVersionError,
    );
    if (this.token) {
      check(
        config.authMethodName === "token" &&
          matches(config.authData, this.token),
        "Authentication failed",
        ServerError.AuthenticationError,
      );
    }
    this.connected = true;
    this.socket.setTimeout(60000);
    this.send({
      type: Type.CONNECTED,
      connected: {
        serverVersion: "Pulsar-TS",
        protocolVersion: Math.min(21, config.protocolVersion!),
        maxMessageSize: this.broker.maxMessageSize,
        featureFlags: {
          supportsGetPartitionedMetadataWithoutAutoCreation: true,
        },
      },
    });
  }

  private handle(cmd: BaseCommand, payload: Buffer) {
    check(this.connected || cmd.type === Type.CONNECT, "CONNECT expected");
    check(
      cmd.type === Type.SEND || !payload.length,
      "Unexpected command payload",
    );
    switch (cmd.type) {
      case Type.CONNECT:
        return this.connect(cmd.connect!);
      case Type.PING:
        return this.send({ type: Type.PONG, pong: {} });
      case Type.PONG:
        return;
      case Type.PARTITIONED_METADATA:
      case Type.LOOKUP:
      case Type.GET_TOPICS_OF_NAMESPACE:
      case Type.GET_SCHEMA:
      case Type.GET_OR_CREATE_SCHEMA:
        return this.discovery(cmd);
      case Type.PRODUCER:
      case Type.SEND:
      case Type.CLOSE_PRODUCER:
        return this.publish(cmd, payload);
      default:
        return this.consume(cmd);
    }
  }

  private consume(cmd: BaseCommand) {
    const { store } = this.broker;
    switch (cmd.type) {
      case Type.SUBSCRIBE: {
        const c = cmd.subscribe!;
        check(
          !this.consumers.has(c.consumerId),
          "Duplicate consumer ID",
          ServerError.ConsumerBusy,
        );
        const consumer = new WireConsumer(this.broker, this, c);
        this.consumers.set(c.consumerId, consumer);
        return this.success(c.requestId);
      }
      case Type.FLOW:
        return this.consumer(cmd.flow!.consumerId).flow(
          cmd.flow!.messagePermits,
        );
      case Type.ACK: {
        const { consumerId, requestId } = cmd.ack!;
        this.consumer(consumerId).acknowledge(cmd.ack!);
        if (requestId !== undefined) {
          this.send({
            type: Type.ACK_RESPONSE,
            ackResponse: { consumerId, requestId },
          });
        }
        return;
      }
      case Type.REDELIVER_UNACKNOWLEDGED_MESSAGES: {
        const c = cmd.redeliverUnacknowledgedMessages!;
        return this.consumer(c.consumerId).redeliver(c);
      }
      case Type.SEEK: {
        const c = cmd.seek!;
        this.consumer(c.consumerId).seek(c);
        return this.success(c.requestId);
      }
      case Type.GET_LAST_MESSAGE_ID: {
        const { consumerId, requestId } = cmd.getLastMessageId!;
        const topic = this.consumer(consumerId).group.sub.topic;
        const lastMessageId = wireId(topic, store.next(topic) - 1);
        return this.send({
          type: Type.GET_LAST_MESSAGE_ID_RESPONSE,
          getLastMessageIdResponse: { requestId, lastMessageId },
        });
      }
      case Type.CONSUMER_STATS: {
        const { consumerId, requestId } = cmd.consumerStats!;
        const c = this.consumer(consumerId);
        const sub = c.group.sub;
        const stats = this.broker
          .stats(sub.topic)
          .subscriptions.find((s) => s.name === sub.name)!;
        return this.send({
          type: Type.CONSUMER_STATS_RESPONSE,
          consumerStatsResponse: {
            requestId,
            consumerName: c.name,
            availablePermits: BigInt(Math.max(0, c.permits)),
            unackedMessages: BigInt(stats.unackedMessages),
            msgBacklog: BigInt(stats.msgBacklog),
            type: c.group.mode,
          },
        });
      }
      case Type.UNSUBSCRIBE:
      case Type.CLOSE_CONSUMER: {
        const { requestId, consumerId } =
          cmd.type === Type.UNSUBSCRIBE ? cmd.unsubscribe! : cmd.closeConsumer!;
        this.consumers.get(consumerId)?.close(cmd.type === Type.UNSUBSCRIBE);
        this.consumers.delete(consumerId);
        return this.success(requestId);
      }
      default:
        throw new PulsarError(
          "Unsupported command " + cmd.type,
          ServerError.UnsupportedVersionError,
        );
    }
  }

  private discovery(cmd: BaseCommand) {
    const { store } = this.broker;
    switch (cmd.type) {
      case Type.PARTITIONED_METADATA: {
        const { requestId, topic } = cmd.partitionMetadata!;
        const partitions = store.partitions(topic);
        return this.send({
          type: Type.PARTITIONED_METADATA_RESPONSE,
          partitionMetadataResponse: { requestId, partitions, response: 0 },
        });
      }
      case Type.LOOKUP: {
        const { requestId, topic } = cmd.lookupTopic!;
        topicName(topic);
        return this.send({
          type: Type.LOOKUP_RESPONSE,
          lookupTopicResponse: {
            requestId,
            brokerServiceUrl: this.url,
            authoritative: true,
            response: 1,
          },
        });
      }
      case Type.GET_TOPICS_OF_NAMESPACE: {
        const { requestId, namespace, mode } = cmd.getTopicsOfNamespace!;
        const topics = mode === 1 ? [] : store.listTopics(namespace);
        return this.send({
          type: Type.GET_TOPICS_OF_NAMESPACE_RESPONSE,
          getTopicsOfNamespaceResponse: {
            requestId,
            topics,
            filtered: false,
            changed: true,
          },
        });
      }
      case Type.GET_SCHEMA: {
        const c = cmd.getSchema!;
        const schema = store.registered(c.topic);
        check(
          schema && (!c.schemaVersion || schemaVersion.equals(c.schemaVersion)),
          "Schema not found",
          ServerError.TopicNotFound,
        );
        return this.send({
          type: Type.GET_SCHEMA_RESPONSE,
          getSchemaResponse: { requestId: c.requestId, schema, schemaVersion },
        });
      }
      case Type.GET_OR_CREATE_SCHEMA: {
        const c = cmd.getOrCreateSchema!;
        store.registered(c.topic, c.schema);
        return this.send({
          type: Type.GET_OR_CREATE_SCHEMA_RESPONSE,
          getOrCreateSchemaResponse: { requestId: c.requestId, schemaVersion },
        });
      }
    }
  }

  private publish(cmd: BaseCommand, payload: Buffer) {
    const { store } = this.broker;
    switch (cmd.type) {
      case Type.PRODUCER: {
        const c = cmd.producer!;
        check(
          !this.producers.has(c.producerId),
          "Duplicate producer ID",
          ServerError.ProducerBusy,
        );
        check(
          !c.encrypted && !c.txnEnabled && (c.producerAccessMode ?? 0) <= 1,
          "Use a plain Shared or Exclusive producer",
        );
        const topic = store.topic(c.topic);
        const writer = this.broker.producer(
          topic,
          c.producerName || undefined,
          c.producerAccessMode === 1,
          c.schema,
        );
        try {
          if (c.initialSubscriptionName) {
            store.subscribe(topic, c.initialSubscriptionName, true, "Latest");
          }
        } catch (error) {
          this.broker.release(writer);
          throw error;
        }
        this.producers.set(c.producerId, writer);
        return this.send({
          type: Type.PRODUCER_SUCCESS,
          producerSuccess: {
            requestId: c.requestId,
            producerName: writer.name,
            lastSequenceId: writer.lastSequence,
            ...(c.schema?.type ? { schemaVersion } : {}),
          },
        });
      }
      case Type.SEND: {
        const {
          producerId,
          sequenceId,
          highestSequenceId,
          numMessages,
          txnidLeastBits,
          txnidMostBits,
        } = cmd.send!;
        const writer = this.producers.get(producerId);
        check(writer, "Unknown producer", ServerError.ProducerFenced);
        check(
          txnidLeastBits === undefined && txnidMostBits === undefined,
          "Expected a nontransactional send",
        );
        const entry = this.broker.publish(
          writer,
          verifyPayload(payload),
          sequenceId,
          highestSequenceId,
          numMessages,
        );
        return this.send({
          type: Type.SEND_RECEIPT,
          sendReceipt: {
            producerId,
            sequenceId,
            messageId: wireId(writer.topic, entry),
            ...(highestSequenceId === undefined ? {} : { highestSequenceId }),
          },
        });
      }
      case Type.CLOSE_PRODUCER: {
        const { requestId, producerId } = cmd.closeProducer!;
        const writer = this.producers.get(producerId);
        if (writer) {
          this.broker.release(writer);
        }
        this.producers.delete(producerId);
        return this.success(requestId);
      }
    }
  }

  private failure(cmd: BaseCommand, cause: unknown) {
    debug("command error %s", cause);
    const error =
      cause instanceof PulsarError ? cause.code : ServerError.UnknownError;
    const message =
      cause instanceof PulsarError ? cause.message : "Command failed";
    if (cmd.type === Type.SEND && cmd.send) {
      const { producerId, sequenceId } = cmd.send;
      return this.send({
        type: Type.SEND_ERROR,
        sendError: { producerId, sequenceId, error, message },
      });
    }
    if (cmd.type === Type.ACK && cmd.ack?.requestId !== undefined) {
      const { consumerId, requestId } = cmd.ack;
      return this.send({
        type: Type.ACK_RESPONSE,
        ackResponse: { consumerId, requestId, error, message },
      });
    }
    if (cmd.type === Type.PARTITIONED_METADATA && cmd.partitionMetadata) {
      return this.send({
        type: Type.PARTITIONED_METADATA_RESPONSE,
        partitionMetadataResponse: {
          requestId: cmd.partitionMetadata.requestId,
          response: 1,
          error,
          message,
        },
      });
    }
    if (cmd.type === Type.LOOKUP && cmd.lookupTopic) {
      return this.send({
        type: Type.LOOKUP_RESPONSE,
        lookupTopicResponse: {
          requestId: cmd.lookupTopic.requestId,
          response: 2,
          error,
          message,
        },
      });
    }
    if (cmd.type === Type.GET_SCHEMA && cmd.getSchema) {
      return this.send({
        type: Type.GET_SCHEMA_RESPONSE,
        getSchemaResponse: {
          requestId: cmd.getSchema.requestId,
          errorCode: error,
          errorMessage: message,
        },
      });
    }
    if (cmd.type === Type.GET_OR_CREATE_SCHEMA && cmd.getOrCreateSchema) {
      return this.send({
        type: Type.GET_OR_CREATE_SCHEMA_RESPONSE,
        getOrCreateSchemaResponse: {
          requestId: cmd.getOrCreateSchema.requestId,
          errorCode: error,
          errorMessage: message,
        },
      });
    }
    const requestId = Object.values(cmd).find(
      (value) => value && typeof value === "object" && "requestId" in value,
    )?.requestId;
    this.send({
      type: Type.ERROR,
      error: { requestId: requestId ?? UINT64_MAX, error, message },
    });
    if (!this.connected || requestId === undefined) {
      this.close(true);
    }
  }

  error(error: unknown) {
    debug("connection closed %s", error);
    this.close();
  }

  close(flush = false) {
    if (this.closed) {
      return;
    }
    this.closed = true;
    for (const writer of this.producers.values()) {
      this.broker.release(writer);
    }
    for (const consumer of this.consumers.values()) {
      consumer.close();
    }
    if (flush) {
      this.socket.end(() => this.socket.destroy());
    } else {
      this.socket.destroy();
    }
  }
}
