import { checkRanges, type KeyRange } from "./key-shared.js";
import {
  check,
  integer,
  partitionIndex,
  type Subscription,
  type SubscriptionType,
} from "./common.js";
import { ServerError } from "./generated/PulsarApi_pb.js";
import { readMask, type Start, type Store } from "./store.js";

export interface Delivery {
  firstOffset: bigint;
  entry: number;
  body: Buffer;
  count: number;
  attempts: number;
  mask: bigint[];
}
export interface Receiver {
  name: string;
  priority: number;
  ranges?: readonly KeyRange[];
  ready(): boolean;
  deliver(message: Delivery, group: Group): void;
  active?(active: boolean): void;
  revoke?(group: Group): void;
  error(error: unknown): void;
}

interface Lease {
  owner: Receiver;
  slot: number;
  count: number;
  mask: bigint[];
  attempts: number;
}

export class Group {
  private members: Receiver[] = [];
  private primary: Receiver | undefined;
  private inflight = new Map<number, Lease>();
  private owners = new Map<number, { owner: Receiver; count: number }>();
  private next = 0;
  private pumpTask: NodeJS.Immediate | undefined;
  private timer: NodeJS.Timeout | undefined;

  constructor(
    private store: Store,
    readonly sub: Subscription,
    readonly mode: SubscriptionType,
    private remove: () => void,
  ) {}

  get size() {
    return this.members.length;
  }

  add(member: Receiver) {
    check(
      !this.size || this.mode !== "Exclusive",
      "Exclusive subscription already has a consumer",
      ServerError.ConsumerBusy,
    );
    if (this.mode === "KeyShared" && this.members.length) {
      check(
        Boolean(member.ranges) === Boolean(this.members[0]?.ranges),
        "Use one KeyShared policy per subscription",
        ServerError.ConsumerAssignError,
      );
      if (member.ranges) {
        checkRanges([
          ...member.ranges,
          ...this.members.flatMap((m) => m.ranges ?? []),
        ]);
      }
    }
    const members = [...this.members, member].sort(
      (a, b) => a.priority - b.priority || a.name.localeCompare(b.name),
    );
    this.assign(members);
    this.schedule();
  }

  private assign(members: Receiver[]) {
    if (this.mode !== "Failover") {
      this.members = members;
      return;
    }
    const best = members.filter(
      (member) => member.priority === members[0]?.priority,
    );
    const partition = Math.max(0, partitionIndex(this.sub.topic.name));
    const primary = best.length ? best[partition % best.length] : undefined;
    if (this.primary && this.primary !== primary) {
      // Hand off earlier entries before a new primary can acknowledge cumulatively.
      this.redeliver(this.primary);
      this.primary.revoke?.(this);
    }
    this.primary = primary;
    this.members = members;
    for (const member of members) {
      member.active?.(member === primary);
    }
  }

  private select(slot: number) {
    if (this.mode === "Failover") {
      return this.primary;
    }
    if (this.mode === "KeyShared") {
      const pin = this.owners.get(slot);
      if (pin) {
        return pin.owner;
      }
      if (this.members[0]?.ranges) {
        return this.members.find((m) =>
          m.ranges?.some((range) => range.start <= slot && slot <= range.end),
        );
      }
      return this.members[Math.floor((slot * this.size) / 65536)];
    }
    const available = this.members.filter((m) => m.ready());
    if (!available.length) {
      return;
    }
    const best = available.filter((m) => m.priority === available[0]!.priority);
    return best[this.next++ % best.length];
  }

  private forget(entry: number) {
    const lease = this.inflight.get(entry);
    if (!lease) {
      return;
    }
    const pin = this.owners.get(lease.slot);
    if (pin && --pin.count === 0) {
      this.owners.delete(lease.slot);
    }
    this.inflight.delete(entry);
  }

  schedule() {
    if (this.pumpTask || !this.size) {
      return;
    }
    clearTimeout(this.timer);
    this.pumpTask = setImmediate(() => {
      this.pumpTask = undefined;
      try {
        this.dispatch();
      } catch (error) {
        for (const member of this.members) {
          member.error(error);
        }
      }
    });
  }

  private dispatch() {
    const now = Date.now();
    let after = -1,
      sent = 0;
    while (this.members.some((m) => m.ready())) {
      const rows = this.store.candidates(this.sub, after, now);
      for (const row of rows) {
        after = row.entry;
        const member = this.select(row.slot);
        if (!member?.ready()) {
          if (
            this.mode !== "KeyShared" ||
            !this.members.some((m) => m.ready())
          ) {
            return;
          }
          continue;
        }
        const body = this.store.claim(this.sub, row.entry);
        const mask = readMask(row.mask);
        this.inflight.set(row.entry, {
          owner: member,
          slot: row.slot,
          count: row.count,
          mask,
          attempts: row.attempts,
        });
        if (this.mode === "KeyShared") {
          const pin = this.owners.get(row.slot) ?? { owner: member, count: 0 };
          pin.count++;
          this.owners.set(row.slot, pin);
        }
        member.deliver(
          {
            body,
            firstOffset: BigInt(row.firstOffset),
            entry: row.entry,
            count: row.count,
            attempts: row.attempts,
            mask,
          },
          this,
        );
        if (++sent >= 128) {
          this.schedule();
          return;
        }
      }
      if (rows.length < 64) {
        break;
      }
    }
    const due = this.store.wakeAt(this.sub, now);
    if (due && this.members.some((m) => m.ready())) {
      this.timer = setTimeout(
        () => this.schedule(),
        Math.min(2147483647, Math.max(1, due - Date.now())),
      );
    }
  }

  acknowledge(
    member: Receiver,
    entry: number,
    cumulative: boolean,
    mask: bigint[] = [],
    attempt?: number,
  ) {
    const update = this.prepareAck(member, entry, cumulative, mask, attempt);
    if (!update) {
      return false;
    }
    this.store.acknowledge([update]);
    update.apply();
    return true;
  }

  static acknowledgeBatch(
    member: Receiver,
    deliveries: readonly {
      group: Group;
      entry: number;
      attempt?: number;
      mask: bigint[];
    }[],
  ) {
    const updates = [];
    for (const { group, entry, attempt, mask } of deliveries) {
      const update = group.prepareAck(member, entry, false, mask, attempt);
      // Wire retries can include IDs that have already committed. Embedded
      // receipts carry an attempt and must all still belong to this consumer.
      if (update) {
        updates.push(update);
      } else {
        check(attempt === undefined, "Stale delivery");
      }
    }
    if (!updates.length) {
      return;
    }
    deliveries[0]!.group.store.acknowledge(updates);
    for (const update of updates) {
      update.apply();
    }
  }

  private prepareAck(
    member: Receiver,
    entry: number,
    cumulative: boolean,
    mask: bigint[] = [],
    attempt?: number,
  ) {
    check(
      !cumulative || this.mode === "Exclusive" || this.mode === "Failover",
      "Cumulative acknowledgment requires Exclusive or Failover",
    );
    const lease = this.inflight.get(entry);
    if (
      !lease ||
      lease.owner !== member ||
      (attempt !== undefined && attempt !== lease.attempts)
    ) {
      return false;
    }
    let pending: bigint[] = [];
    if (mask.length) {
      check(
        mask.length <= Math.ceil(lease.count / 64),
        "Invalid batch acknowledgment",
      );
      pending = mask.map((word, i) => {
        const bits = Math.min(64, lease.count - 64 * i);
        const previous = lease.mask.length ? (lease.mask[i] ?? 0n) : -1n;
        return BigInt.asIntN(64, word & previous & ((1n << BigInt(bits)) - 1n));
      });
    }
    return {
      sub: this.sub,
      entry,
      cumulative,
      mask: pending,
      apply: () => {
        if (cumulative) {
          for (const id of this.inflight.keys()) {
            if (id < entry) {
              this.forget(id);
            }
          }
        }
        if (pending.some(Boolean)) {
          lease.mask = pending;
        } else {
          this.forget(entry);
        }
        this.schedule();
      },
    };
  }

  redeliver(member: Receiver, ids?: number[], delay = 0, attempt?: number) {
    integer(delay, "redelivery delay", 0, 2147483647);
    const entries = (ids ?? [...this.inflight.keys()]).filter((entry) => {
      const lease = this.inflight.get(entry);
      return (
        lease?.owner === member &&
        (attempt === undefined || attempt === lease.attempts)
      );
    });
    this.store.release(this.sub, entries, delay ? Date.now() + delay : 0);
    for (const entry of entries) {
      this.forget(entry);
    }
    this.schedule();
    return entries.length;
  }

  seek(start: Start) {
    Group.reposition([this], start);
  }

  static reposition(
    groups: readonly Group[],
    start: Start | { offsets: ReadonlyMap<number, bigint> },
  ) {
    check(
      groups.every((group) => group.size === 1),
      "Seek requires a single active consumer",
      ServerError.ConsumerBusy,
    );
    groups[0]!.store.seek(
      groups.map((group) => group.sub),
      start,
    );
    for (const group of groups) {
      group.inflight.clear();
      group.owners.clear();
      group.schedule();
    }
  }

  detach(member: Receiver, unsubscribe = false) {
    if (!this.members.includes(member)) {
      return;
    }
    check(
      !unsubscribe || this.size === 1,
      "Subscription has other consumers",
      ServerError.ConsumerBusy,
    );
    if (this.mode !== "Failover") {
      this.redeliver(member);
    }
    this.assign(this.members.filter((m) => m !== member));
    if (this.size) {
      return;
    }
    clearImmediate(this.pumpTask);
    clearTimeout(this.timer);
    if (unsubscribe || !this.sub.durable) {
      this.store.unsubscribe(this.sub);
    }
    this.remove();
  }
}
