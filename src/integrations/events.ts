import { check, topicName, validName } from "../common.js";
import type { Message } from "../message.js";
import type { ProducerMessage } from "../producer.js";
import { pulsarPosition } from "./checkpoints.js";
import { object, parse, stringify } from "./json.js";

export interface EventMessage {
  readonly address: string;
  readonly payload: unknown;
  readonly headers?: Readonly<Record<string, unknown>>;
  readonly messageId?: string;
  readonly contentType?: string;
}

export interface BindingOptions {
  /** Map a contract address to a short or fully qualified Pulsar topic. */
  topic?: (address: string) => string;
  partitionKey?: (message: EventMessage) => string | Uint8Array | undefined;
}

export interface RoutedMessage extends ProducerMessage {
  readonly topic: string;
}

const prefix = "asyncapi.";
const text = new TextDecoder("utf-8", { fatal: true });

function format(type: string | undefined) {
  const mime = type?.split(";", 1)[0]?.trim().toLowerCase();
  if (!mime || mime === "application/json" || mime.endsWith("+json")) {
    return "json";
  }
  return mime.startsWith("text/") ? "text" : "bytes";
}

function encodeBody(message: EventMessage) {
  const encoding = format(message.contentType);
  if (encoding === "json") {
    return stringify(message.payload);
  }
  if (encoding === "text") {
    check(typeof message.payload === "string", "Expected a text payload");
    return message.payload;
  }
  check(message.payload instanceof Uint8Array, "Expected a binary payload");
  return message.payload;
}

/** A codec for AsyncAPI.bind and structured CloudEvents JSON. */
export function pulsarBinding(options: BindingOptions = {}) {
  const topic = (address: string) =>
    topicName(options.topic?.(address) ?? address);
  return {
    encode(message: EventMessage): RoutedMessage {
      const address = validName(message.address, "event address");
      const properties: Record<string, string> = {
        [prefix + "address"]: address,
      };
      if (message.headers !== undefined) {
        check(object(message.headers), "Expected an event header map");
        properties[prefix + "headers"] = stringify(message.headers);
      }
      if (message.messageId !== undefined) {
        properties[prefix + "messageId"] = message.messageId;
      }
      if (message.contentType !== undefined) {
        properties["content-type"] = message.contentType;
      }
      const key = options.partitionKey?.(message);
      return {
        topic: topic(address),
        data: encodeBody(message),
        properties,
        ...(key !== undefined && { partitionKey: key }),
      };
    },
    decode(message: Message): EventMessage {
      check(!message.nullValue, "Expected an event payload");
      const source = pulsarPosition(message).topic;
      const props = message.properties;
      const local = source.slice(source.lastIndexOf("/") + 1);
      const address =
        props[prefix + "address"] ??
        (options.topic || topicName(local) === source ? local : source);
      check(
        topic(address) === source,
        "Event address does not match the delivery topic",
      );
      const contentType = props["content-type"];
      const messageId = props[prefix + "messageId"];
      const encoded = props[prefix + "headers"];
      const headers = encoded === undefined ? {} : parse(encoded);
      check(object(headers), "Expected an event header map");
      const encoding = format(contentType);
      let payload: unknown = message.data;
      if (encoding === "json") {
        payload = parse(message.data);
      } else if (encoding === "text") {
        payload = text.decode(message.data);
      }
      return {
        address,
        payload,
        headers,
        ...(messageId !== undefined && { messageId }),
        ...(contentType !== undefined && { contentType }),
      };
    },
  };
}
