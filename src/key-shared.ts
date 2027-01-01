import { check, integer } from "./common.js";
import { ServerError } from "./generated/PulsarApi_pb.js";

export interface KeyRange {
  readonly start: number;
  readonly end: number;
}

function mix(block: number) {
  const x = Math.imul(block, 0xcc9e2d51);
  return Math.imul((x << 15) | (x >>> 17), 0x1b873593);
}

// Pulsar uses seed-zero MurmurHash3 x86_32 and reserves slot zero.
export function keySharedSlot(key: Uint8Array | string): number {
  const bytes =
    typeof key === "string"
      ? Buffer.from(key)
      : Buffer.from(key.buffer, key.byteOffset, key.byteLength);
  let hash = 0;
  let offset = 0;
  for (; offset + 4 <= bytes.length; offset += 4) {
    hash ^= mix(bytes.readUInt32LE(offset));
    hash = (Math.imul((hash << 13) | (hash >>> 19), 5) + 0xe6546b64) | 0;
  }
  let tail = 0;
  for (let i = bytes.length - 1; i >= offset; i--) {
    tail = (tail << 8) | bytes[i]!;
  }
  hash ^= mix(tail) ^ bytes.length;
  hash = Math.imul(hash ^ (hash >>> 16), 0x85ebca6b);
  hash = Math.imul(hash ^ (hash >>> 13), 0xc2b2ae35);
  return (hash ^ (hash >>> 16)) & 0xffff || 1;
}

export function checkRanges(ranges: readonly KeyRange[]) {
  check(ranges.length, "Provide at least one sticky key range");
  let previous = -1;
  for (const { start, end } of [...ranges].sort((a, b) => a.start - b.start)) {
    integer(start, "key range start", 0, 65535);
    integer(end, "key range end", start, 65535);
    check(
      start > previous,
      "KeyShared ranges overlap",
      ServerError.ConsumerAssignError,
    );
    previous = end;
  }
}
