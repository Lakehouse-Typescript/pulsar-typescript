import { timingSafeEqual } from "node:crypto";
import type { IncomingMessage, RequestListener } from "node:http";
import type { Broker } from "./broker.js";
import { check, PulsarError, topicName } from "./common.js";
import { ServerError } from "./generated/PulsarApi_pb.js";

export function admin(
  broker: Broker,
  serviceUrl: string,
  token?: string,
): RequestListener {
  return async (req, res) => {
    const send = (code: number, data?: unknown) => {
      res.writeHead(code, { "Content-Type": "application/json" });
      res.end(JSON.stringify(data));
    };
    try {
      if (token && !authorized(req.headers.authorization, token)) {
        return send(401, { reason: "Bearer token required" });
      }
      const path = new URL(req.url ?? "/", "http://localhost").pathname;
      const get = req.method === "GET";
      if (get && (path === "/healthz" || path === "/admin/v2/brokers/health")) {
        return send(200, { status: "ok" });
      }
      const lookup = /^\/lookup\/v2\/topic\/persistent\/(.+)$/.exec(path);
      if (get && lookup) {
        topicName(decodeURIComponent(lookup[1]!));
        return send(200, { brokerUrl: serviceUrl });
      }
      const match =
        /^\/admin\/v2\/persistent\/([^/]+)\/([^/]+)(?:\/([^/]+)(?:\/(partitions|stats|subscriptions))?)?\/?$/.exec(
          path,
        );
      if (!match) {
        return send(404, { reason: "Unknown route" });
      }
      const namespace = decodeURIComponent(match[1]! + "/" + match[2]!);
      const store = broker.store;
      if (!match[3] && get) {
        return send(200, store.listTopics(namespace));
      }
      const topic = topicName(
        namespace + "/" + decodeURIComponent(match[3] ?? ""),
      );
      if (match[4] === "partitions") {
        if (get) {
          return send(200, { partitions: store.partitions(topic) });
        }
        if (req.method === "PUT") {
          const count = await partitionCount(req);
          broker.assertOpen();
          store.createPartitionedTopic(topic, count);
          return send(204);
        }
      }
      if (get && (match[4] === "stats" || match[4] === "subscriptions")) {
        const stats = broker.stats(store.topic(topic, false));
        if (match[4] === "subscriptions") {
          return send(
            200,
            stats.subscriptions.map((s) => s.name),
          );
        }
        return send(200, {
          ...stats,
          subscriptions: Object.fromEntries(
            stats.subscriptions.map((s) => [s.name, s]),
          ),
        });
      }
      if (req.method === "PUT" && !match[4]) {
        store.topic(topic);
        return send(204);
      }
      send(405, { reason: "Unsupported operation" });
    } catch (error) {
      const { code, reason } = responseError(error);
      send(code, { reason });
    }
  };
}

function authorized(header: string | undefined, token: string) {
  const expected = Buffer.from("Bearer " + token);
  const actual = Buffer.from(header ?? "");
  return expected.length === actual.length && timingSafeEqual(expected, actual);
}

async function partitionCount(req: IncomingMessage): Promise<number> {
  let data = "";
  for await (const chunk of req) {
    check(data.length + chunk.length <= 64, "Expected a partition count");
    data += chunk;
  }
  return JSON.parse(data);
}

function responseError(error: unknown) {
  if (error instanceof PulsarError) {
    return {
      code: error.code === ServerError.TopicNotFound ? 404 : 400,
      reason: error.message,
    };
  }
  if (error instanceof URIError || error instanceof SyntaxError) {
    return { code: 400, reason: "Invalid request" };
  }
  return { code: 500, reason: "Broker operation failed" };
}
