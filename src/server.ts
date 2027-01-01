import { createServer, type Server, type AddressInfo } from "node:net";
import {
  createServer as createHttpServer,
  type Server as HttpServer,
} from "node:http";
import { Broker, type BrokerOptions } from "./broker.js";
import { check, integer, validName } from "./common.js";
import { PulsarClient } from "./client.js";
import { Connection } from "./connection.js";
import { admin } from "./admin.js";

export interface ServerOptions extends BrokerOptions {
  host?: string;
  port?: number;
  advertisedHost?: string;
  /** Enable the loopback HTTP listener. Zero selects an available port. */
  adminPort?: number;
  token?: string;
}

export interface PulsarAddress {
  host: string;
  port: number;
  serviceUrl: string;
  adminUrl?: string;
}

function listen(server: Server, port: number, host: string) {
  return new Promise<AddressInfo>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      server.off("error", reject);
      resolve(server.address() as AddressInfo);
    });
  });
}

function stop(server: Server | undefined) {
  if (!server?.listening) {
    return;
  }
  return new Promise<void>((resolve) => server.close(() => resolve()));
}

export class PulsarServer {
  private broker: Broker;
  private connections = new Set<Connection>();
  private clients = new Set<PulsarClient>();
  private tcp: Server | undefined;
  private http: HttpServer | undefined;
  private options: ServerOptions;
  private starting: Promise<PulsarAddress> | undefined;
  private stopping: Promise<void> | undefined;

  constructor(options: ServerOptions = {}) {
    if (options.token !== undefined) {
      validName(options.token, "token");
    }
    integer(options.port ?? 6650, "port", 0, 65535);
    if (options.adminPort !== undefined) {
      integer(options.adminPort, "adminPort", 0, 65535);
    }
    this.options = { ...options };
    this.broker = new Broker(options);
  }

  private assertOpen() {
    check(!this.stopping, "Server is closed");
  }

  createClient() {
    this.assertOpen();
    const client: PulsarClient = new PulsarClient(this.broker, () =>
      this.clients.delete(client),
    );
    this.clients.add(client);
    return client;
  }

  createPartitionedTopic(topic: string, partitions: number) {
    this.assertOpen();
    this.broker.store.createPartitionedTopic(topic, partitions);
  }

  listTopics(namespace?: string) {
    this.assertOpen();
    return this.broker.store.listTopics(namespace);
  }

  topicStats(topic: string) {
    this.assertOpen();
    return this.broker.stats(this.broker.store.topic(topic, false));
  }

  trim(topic: string, keepEntries = 0) {
    this.assertOpen();
    const store = this.broker.store;
    return store
      .expand(topic)
      .reduce(
        (n, name) => n + store.trim(store.topic(name, false), keepEntries),
        0,
      );
  }

  async listen(): Promise<PulsarAddress> {
    this.assertOpen();
    this.starting ??= this.start();
    try {
      return await this.starting;
    } catch (error) {
      this.starting = undefined;
      throw error;
    }
  }

  private async start(): Promise<PulsarAddress> {
    const {
      host = "127.0.0.1",
      port = 6650,
      advertisedHost = host,
      adminPort,
      token,
    } = this.options;
    const advertised = advertisedHost.includes(":")
      ? "[" + advertisedHost + "]"
      : advertisedHost;
    let serviceUrl = "";
    this.tcp = createServer((socket) => {
      const connection = new Connection(socket, this.broker, serviceUrl, token);
      this.connections.add(connection);
      socket.once("close", () => this.connections.delete(connection));
    });
    try {
      const bound = await listen(this.tcp, port, host);
      serviceUrl = "pulsar://" + advertised + ":" + bound.port;
      const result: PulsarAddress = {
        host: bound.address,
        port: bound.port,
        serviceUrl,
      };
      if (adminPort !== undefined) {
        this.http = createHttpServer(admin(this.broker, serviceUrl, token));
        const boundHttp = await listen(this.http, adminPort, "127.0.0.1");
        result.adminUrl = "http://127.0.0.1:" + boundHttp.port;
      }
      return Object.freeze(result);
    } catch (error) {
      for (const connection of this.connections) {
        connection.close();
      }
      await stop(this.tcp);
      throw error;
    }
  }

  close(): Promise<void> {
    this.stopping ??= this.shutdown();
    return this.stopping;
  }

  private async shutdown() {
    await this.starting?.catch(() => {});
    const listeners = [stop(this.tcp), stop(this.http)];
    this.http?.closeAllConnections();
    for (const connection of this.connections) {
      connection.close();
    }
    await Promise.all([...this.clients].map((client) => client.close()));
    await Promise.all(listeners);
    this.broker.close();
  }
}

export function createPulsarServer(options?: ServerOptions) {
  return new PulsarServer(options);
}
