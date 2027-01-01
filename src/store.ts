import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync, type StatementSync } from "node:sqlite";
import {
  check,
  integer,
  MAX_SEQUENCE,
  partitionIndex,
  topicName,
  type Topic,
  type Subscription,
} from "./common.js";
import { Schema, ServerError } from "./generated/PulsarApi_pb.js";
import { remaining, type Envelope } from "./payload.js";
import { initialize } from "./storage-schema.js";

export type Start =
  | "Earliest"
  | "Latest"
  | { timestamp: number }
  | { entry: number; batchIndex?: number };

interface Acknowledgment {
  sub: Subscription;
  entry: number;
  cumulative: boolean;
  mask: bigint[];
}
export interface Candidate {
  firstOffset: string;
  entry: number;
  slot: number;
  count: number;
  attempts: number;
  mask: string | null;
}

export interface SubscriptionStats {
  name: string;
  durable: boolean;
  msgBacklog: number;
  unackedMessages: number;
  consumers: number;
}
export interface TopicStats {
  name: string;
  entries: number;
  messages: number;
  storageSize: number;
  producers: number;
  subscriptions: SubscriptionStats[];
}

export function readMask(mask: string | null): bigint[] {
  return mask ? mask.split(",").map(BigInt) : [];
}

export class Store {
  private db: DatabaseSync;
  private statements = new Map<string, StatementSync>();
  // From this entry onward, pending rows still match the original log.
  // A new process establishes this invariant on its first offset restore.
  private cleanFrom = new Map<number, number>();
  constructor(
    directory: string,
    private deduplication: boolean,
  ) {
    if (directory !== ":memory:") {
      mkdirSync(directory, { recursive: true });
    }
    this.db = new DatabaseSync(
      directory === ":memory:" ? directory : join(directory, "pulsar.sqlite"),
    );
    try {
      initialize(this.db);
    } catch (error) {
      this.db.close();
      throw error;
    }
  }

  private sql(query: string) {
    let stmt = this.statements.get(query);
    if (!stmt) {
      stmt = this.db.prepare(query);
      this.statements.set(query, stmt);
    }
    return stmt;
  }

  private transaction<T>(fn: () => T) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = fn();
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      this.db.exec("ROLLBACK");
      throw error;
    }
  }

  listTopics(namespace?: string) {
    const rows = this.sql("SELECT name FROM topics ORDER BY name").all();
    return rows
      .map((row) => String(row.name))
      .filter(
        (name) =>
          !namespace || name.startsWith("persistent://" + namespace + "/"),
      );
  }

  partitions(input: string): number {
    return Number(
      this.sql("SELECT count FROM partitions WHERE name=?").get(
        topicName(input),
      )?.count ?? 0,
    );
  }

  expand(input: string) {
    const name = topicName(input);
    const count = this.partitions(name);
    return count
      ? Array.from({ length: count }, (_, i) => name + "-partition-" + i)
      : [name];
  }

  createPartitionedTopic(input: string, count: number) {
    const name = topicName(input);
    integer(count, "partition count", 1, 10000);
    check(partitionIndex(name) < 0, "Expected a partitioned topic base name");
    this.transaction(() => {
      check(
        !this.partitions(name) &&
          !this.sql(
            "SELECT id FROM topics WHERE name=? OR instr(name,?)=1",
          ).get(name, name + "-partition-"),
        "Topic already exists",
      );
      this.sql("INSERT INTO partitions VALUES (?,?)").run(name, count);
      for (const part of this.expand(name)) {
        this.topic(part);
      }
    });
  }

  topic(input: string, create = true): Topic {
    const name = topicName(input);
    const row = this.sql("SELECT id FROM topics WHERE name=?").get(name);
    if (row) {
      return { id: Number(row.id), name };
    }
    check(create, "Unknown topic", ServerError.TopicNotFound);
    check(
      !this.partitions(name),
      "Select a physical partition",
      ServerError.InvalidTopicName,
    );
    const index = partitionIndex(name);
    if (index >= 0) {
      const count = this.partitions(
        name.slice(0, name.lastIndexOf("-partition-")),
      );
      check(
        !count || index < count,
        "Invalid partition",
        ServerError.InvalidTopicName,
      );
    }
    const result = this.sql("INSERT INTO topics(name) VALUES(?)").run(name);
    return { id: Number(result.lastInsertRowid), name };
  }

  registered(input: string, candidate?: Schema) {
    const name = topicName(input);
    const base = name.slice(0, name.lastIndexOf("-partition-"));
    const key =
      partitionIndex(name) >= 0 && this.partitions(base) ? base : name;
    const row = this.sql("SELECT data FROM schemas WHERE name=?").get(key);
    const previous = row && Schema.decode(row.data as Uint8Array);
    if (!candidate || !candidate.type || candidate.type === 21) {
      return previous;
    }
    if (previous) {
      check(
        previous.type === candidate.type &&
          Buffer.from(previous.schemaData).equals(candidate.schemaData),
        "Schema differs from registered schema",
        ServerError.IncompatibleSchema,
      );
      return previous;
    }
    this.sql("INSERT INTO schemas VALUES(?,?)").run(
      key,
      Schema.encode(candidate),
    );
    return candidate;
  }

  lastSequence(topic: Topic, name: string) {
    if (!this.deduplication) {
      return -1n;
    }
    const row = this.sql(
      "SELECT highest FROM producers WHERE topic=? AND name=?",
    ).get(topic.id, name);
    return row ? BigInt(String(row.highest)) : -1n;
  }

  // The log entry, sequence checkpoint and fan-out become visible in one commit.
  append(
    topic: Topic,
    name: string,
    envelope: Envelope,
    first: bigint,
    highest: bigint,
  ) {
    check(
      first >= 0n && highest >= first && highest <= MAX_SEQUENCE,
      "Invalid sequence range",
    );
    const { meta, body, count, slot } = envelope;
    if (this.deduplication && first <= this.lastSequence(topic, name)) {
      const row = this.sql(
        "SELECT entry, highest FROM entries WHERE topic=? AND producer=? AND sequence=? ORDER BY entry DESC LIMIT 1",
      ).get(topic.id, name, String(first));
      check(
        row && row.highest === String(highest),
        "Sequence range overlaps an earlier publish",
      );
      return Number(row.entry);
    }
    return this.transaction(() => {
      // node:sqlite binds JS numbers as REAL. Keep offset arithmetic in SQLite's integer domain.
      const width = BigInt(count);
      const position = this.sql(
        `UPDATE topics SET next=next+1, next_offset=next_offset+?
         WHERE id=? AND next_offset<=?
         RETURNING next-1 AS entry, CAST(next_offset-? AS TEXT) AS start`,
      ).get(width, topic.id, MAX_SEQUENCE - width, width);
      check(position, "Logical offset range exhausted");
      const entry = Number(position.entry);
      const due = Number(meta.deliverAtTime ?? 0n);
      this.sql("INSERT INTO entries VALUES (?,?,?,?,?,?,?,?,?,?,?)").run(
        topic.id,
        entry,
        body,
        slot,
        count,
        Number(meta.publishTime),
        due,
        name,
        String(first),
        String(highest),
        position.start!,
      );
      if (this.deduplication) {
        this.sql("INSERT OR REPLACE INTO producers VALUES(?,?,?)").run(
          topic.id,
          name,
          String(highest),
        );
      }
      this.sql(
        "INSERT INTO pending(sub,entry,due) SELECT id,?,? FROM subscriptions WHERE topic=?",
      ).run(entry, due, topic.id);
      return entry;
    });
  }

  next(topic: Topic) {
    return Number(
      this.sql("SELECT next FROM topics WHERE id=?").get(topic.id)!.next,
    );
  }

  private populate(sub: Subscription, start: Start, end = MAX_SEQUENCE) {
    if (start === "Latest") {
      return;
    }
    let first = 0;
    if (start !== "Earliest") {
      first =
        "entry" in start
          ? start.entry
          : Number(
              this.sql(
                "SELECT min(entry) AS first FROM entries WHERE topic=? AND published>=?",
              ).get(sub.topic.id, start.timestamp)?.first ??
                this.next(sub.topic),
            );
    }
    this.sql(
      "INSERT INTO pending(sub,entry,due) SELECT ?,entry,due FROM entries WHERE topic=? AND entry>=? AND entry<?",
    ).run(sub.id, sub.topic.id, first, end);
    if (
      start !== "Earliest" &&
      "entry" in start &&
      start.batchIndex !== undefined &&
      start.batchIndex > 0
    ) {
      const count = Number(
        this.sql("SELECT count FROM entries WHERE topic=? AND entry=?").get(
          sub.topic.id,
          first,
        )?.count,
      );
      integer(start.batchIndex, "batch index", 0, count - 1);
      const mask = remaining(count, start.batchIndex - 1, true);
      this.sql("UPDATE pending SET mask=? WHERE sub=? AND entry=?").run(
        mask.join(","),
        sub.id,
        first,
      );
    }
  }

  subscribe(topic: Topic, name: string, durable: boolean, start: Start) {
    const row = this.sql(
      "SELECT id,durable FROM subscriptions WHERE topic=? AND name=?",
    ).get(topic.id, name);
    if (row) {
      check(
        Boolean(row.durable) === durable,
        "Subscription durability differs",
        ServerError.ConsumerBusy,
      );
      return { id: Number(row.id), topic, name, durable };
    }
    return this.transaction(() => {
      const result = this.sql(
        "INSERT INTO subscriptions(topic,name,durable) VALUES(?,?,?)",
      ).run(topic.id, name, Number(durable));
      const sub = { id: Number(result.lastInsertRowid), topic, name, durable };
      this.populate(sub, start);
      return sub;
    });
  }

  private atOffset(
    topic: Topic,
    offset: bigint,
  ): "Latest" | { entry: number; batchIndex: number } {
    check(
      typeof offset === "bigint" && offset >= 0n && offset <= MAX_SEQUENCE,
      "Invalid logical offset",
    );
    const next = this.sql(
      "SELECT CAST(next_offset AS TEXT) AS next_offset FROM topics WHERE id=?",
    ).get(topic.id)!.next_offset;
    const end = BigInt(String(next));
    check(offset <= end, "Offset outside retained history for " + topic.name);
    if (offset === end) {
      return "Latest";
    }
    const row = this.sql(
      "SELECT entry, ?-first_offset AS idx, count FROM entries WHERE topic=? AND first_offset<=? ORDER BY first_offset DESC LIMIT 1",
    ).get(offset, topic.id, offset);
    check(
      row && Number(row.idx) < Number(row.count),
      "Offset outside retained history for " + topic.name,
    );
    return {
      entry: Number(row.entry),
      batchIndex: Number(row.idx),
    };
  }

  private restoreOffset(sub: Subscription, offset: bigint) {
    const start = this.atOffset(sub.topic, offset);
    // A partial first batch needs a fresh mask even when its entry was untouched.
    const clean =
      start === "Latest"
        ? this.next(sub.topic)
        : start.entry + Number(start.batchIndex > 0);
    const end = Math.max(
      clean,
      this.cleanFrom.get(sub.id) ?? this.next(sub.topic),
    );
    this.sql("DELETE FROM pending WHERE sub=? AND entry<?").run(sub.id, end);
    this.populate(sub, start, BigInt(end));
    return clean;
  }

  seek(
    subs: readonly Subscription[],
    start: Start | { offsets: ReadonlyMap<number, bigint> },
  ) {
    const restored = new Map<number, number>();
    this.transaction(() => {
      const byPartition = typeof start === "object" && "offsets" in start;
      const unused = new Set(byPartition ? start.offsets.keys() : []);
      for (const sub of subs) {
        const partition = Math.max(0, partitionIndex(sub.topic.name));
        unused.delete(partition);
        if (byPartition) {
          restored.set(
            sub.id,
            this.restoreOffset(sub, start.offsets.get(partition) ?? 0n),
          );
        } else {
          this.sql("DELETE FROM pending WHERE sub=?").run(sub.id);
          this.populate(sub, start);
        }
      }
      check(!unused.size, "Unknown partition in checkpoint");
    });
    for (const sub of subs) {
      const clean = restored.get(sub.id);
      if (clean === undefined) {
        this.cleanFrom.delete(sub.id);
      } else {
        this.cleanFrom.set(sub.id, clean);
      }
    }
  }

  unsubscribe(sub: Subscription) {
    this.sql("DELETE FROM subscriptions WHERE id=?").run(sub.id);
    this.cleanFrom.delete(sub.id);
  }

  candidates(sub: Subscription, after: number, now: number): Candidate[] {
    return this.sql(
      `SELECT p.entry,CAST(e.first_offset AS TEXT) AS firstOffset,e.slot,e.count,p.attempts,p.mask FROM pending p
      JOIN entries e ON e.topic=? AND e.entry=p.entry
      WHERE p.sub=? AND p.leased=0 AND p.entry>? AND p.due<=? ORDER BY p.entry LIMIT 64`,
    ).all(sub.topic.id, sub.id, after, now) as unknown as Candidate[];
  }

  wakeAt(sub: Subscription, now: number) {
    return Number(
      this.sql(
        "SELECT min(due) AS due FROM pending WHERE sub=? AND leased=0 AND due>?",
      ).get(sub.id, now)?.due ?? 0,
    );
  }

  claim(sub: Subscription, entry: number): Buffer {
    const data = this.sql(
      "SELECT body FROM entries WHERE topic=? AND entry=?",
    ).get(sub.topic.id, entry)!.body as Uint8Array;
    this.sql(
      "UPDATE pending SET leased=1, attempts=attempts+1 WHERE sub=? AND entry=?",
    ).run(sub.id, entry);
    const clean = this.cleanFrom.get(sub.id);
    if (clean !== undefined && entry >= clean) {
      this.cleanFrom.set(sub.id, entry + 1);
    }
    return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  }

  release(sub: Subscription, entries: number[], due = 0) {
    if (!entries.length) {
      return;
    }
    this.transaction(() => {
      for (const entry of entries) {
        this.sql(
          "UPDATE pending SET leased=0,due=? WHERE sub=? AND entry=?",
        ).run(due, sub.id, entry);
      }
    });
  }

  acknowledge(updates: readonly Acknowledgment[]) {
    this.transaction(() => {
      for (const { sub, entry, cumulative, mask } of updates) {
        const partial = mask.some(Boolean);
        if (cumulative) {
          this.sql("DELETE FROM pending WHERE sub=? AND entry<?").run(
            sub.id,
            entry,
          );
        }
        if (partial) {
          this.sql("UPDATE pending SET mask=? WHERE sub=? AND entry=?").run(
            mask.join(","),
            sub.id,
            entry,
          );
        } else {
          this.sql("DELETE FROM pending WHERE sub=? AND entry=?").run(
            sub.id,
            entry,
          );
        }
      }
    });
  }

  // Retention is explicit. Every outstanding subscription protects its entries.
  trim(topic: Topic, keep: number) {
    const cutoff = this.next(topic) - integer(keep, "retained entries");
    return Number(
      this.sql(
        `DELETE FROM entries WHERE topic=? AND entry<? AND entry <
      COALESCE((SELECT min(p.entry) FROM pending p JOIN subscriptions s ON p.sub=s.id WHERE s.topic=?),?)`,
      ).run(topic.id, cutoff, topic.id, cutoff).changes,
    );
  }

  stats(
    topic: Topic,
    producers: number,
    consumers: (id: number) => number,
  ): TopicStats {
    const row = this.sql(
      "SELECT count(*) AS entries, sum(count) AS messages, sum(length(body)) AS bytes FROM entries WHERE topic=?",
    ).get(topic.id)!;
    const subs = this.sql(
      `SELECT s.id,s.name,s.durable,count(p.entry) AS backlog,sum(p.leased) AS inflight
      FROM subscriptions s LEFT JOIN pending p ON p.sub=s.id WHERE s.topic=? GROUP BY s.id ORDER BY s.name`,
    ).all(topic.id);
    return {
      name: topic.name,
      entries: Number(row.entries),
      messages: Number(row.messages),
      storageSize: Number(row.bytes),
      producers,
      subscriptions: subs.map((s) => ({
        name: String(s.name),
        durable: Boolean(s.durable),
        msgBacklog: Number(s.backlog),
        unackedMessages: Number(s.inflight),
        consumers: consumers(Number(s.id)),
      })),
    };
  }

  close() {
    this.statements.clear();
    this.db.close();
  }
}
