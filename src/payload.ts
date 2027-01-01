import { keySharedSlot } from "./key-shared.js";
import { inflateSync, zstdDecompressSync } from "node:zlib";
import { uncompress } from "snappyjs";
import {
  CompressionType,
  MessageMetadata,
  SingleMessageMetadata,
  ServerError,
} from "./generated/PulsarApi_pb.js";
import { check, integer, PulsarError } from "./common.js";

export function sized(data: Uint8Array) {
  const result = Buffer.allocUnsafe(data.length + 4);
  result.writeUInt32BE(data.length);
  result.set(data, 4);
  return result;
}

function readPrefix(body: Buffer) {
  check(body.length >= 4, "Missing metadata size");
  const end = body.readUInt32BE(0) + 4;
  check(end <= body.length, "Truncated message metadata");
  return { bytes: body.subarray(4, end), rest: body.subarray(end) };
}

// Pulsar uses raw LZ4 blocks. The metadata supplies the bounded output size.
function lz4(bytes: Buffer, size: number) {
  const out = Buffer.alloc(size);
  let src = 0,
    dst = 0;
  function length(n: number) {
    if (n === 15) {
      let extra;
      do {
        check(src < bytes.length, "Truncated LZ4 length");
        extra = bytes[src++]!;
        n += extra;
      } while (extra === 255);
    }
    return n;
  }
  while (src < bytes.length) {
    const token = bytes[src++]!;
    const literal = length(token >>> 4);
    check(
      src + literal <= bytes.length && dst + literal <= size,
      "Invalid LZ4 literals",
    );
    bytes.copy(out, dst, src, src + literal);
    src += literal;
    dst += literal;
    if (src === bytes.length) {
      break;
    }
    check(src + 2 <= bytes.length, "Truncated LZ4 offset");
    const distance = bytes.readUInt16LE(src);
    src += 2;
    const match = length(token & 15) + 4;
    check(
      distance > 0 && distance <= dst && dst + match <= size,
      "Invalid LZ4 match",
    );
    for (let i = 0; i < match; i++, dst++) {
      out[dst] = out[dst - distance]!;
    }
  }
  check(dst === size, "Invalid LZ4 output length");
  return out;
}

function decompress(type: CompressionType, data: Buffer, size: number) {
  const options = { maxOutputLength: Math.max(1, size) };
  switch (type) {
    case CompressionType.LZ4:
      return lz4(data, size);
    case CompressionType.ZLIB:
      return inflateSync(data, options);
    case CompressionType.ZSTD:
      return zstdDecompressSync(data, options);
    case CompressionType.SNAPPY:
      return Buffer.from(uncompress(data, size));
    default:
      throw new PulsarError("Unsupported compression");
  }
}

export interface Envelope {
  body: Buffer;
  meta: MessageMetadata;
  slot: number;
  count: number;
}

export function pack(meta: MessageMetadata, data: Uint8Array) {
  return Buffer.concat([sized(MessageMetadata.encode(meta)), data]);
}

export function parseBody(body: Buffer) {
  const { bytes, rest } = readPrefix(body);
  return { meta: MessageMetadata.decode(bytes), data: rest };
}

export function* splitBatch(meta: MessageMetadata, data: Buffer) {
  if (meta.numMessagesInBatch === undefined) {
    yield { meta, data, index: -1 };
    return;
  }
  for (let index = 0; index < meta.numMessagesInBatch; index++) {
    const { bytes, rest } = readPrefix(data);
    const single = SingleMessageMetadata.decode(bytes);
    integer(single.payloadSize, "batch payload size", 0, rest.length);
    yield { meta: single, data: rest.subarray(0, single.payloadSize), index };
    data = rest.subarray(single.payloadSize);
  }
  check(!data.length, "Unexpected bytes after batch");
}

function dispatchSlot(meta: MessageMetadata | SingleMessageMetadata) {
  if (meta.orderingKey !== undefined) {
    return keySharedSlot(meta.orderingKey);
  }
  if (meta.partitionKey !== undefined) {
    return keySharedSlot(
      Buffer.from(
        meta.partitionKey,
        meta.partitionKeyB64Encoded ? "base64" : "utf8",
      ),
    );
  }
  return undefined;
}

// Canonicalize at the storage boundary so embedded and TCP consumers see the same data.
export function envelope(body: Buffer, limit: number): Envelope {
  check(body.length <= limit, "Message exceeds maxMessageSize");
  const { meta, data } = parseBody(body);
  check(
    meta.txnidLeastBits === undefined && meta.txnidMostBits === undefined,
    "Transactions require a coordinator",
    ServerError.TransactionCoordinatorNotFound,
  );
  check(
    !meta.encryptionKeys.length &&
      meta.chunkId === undefined &&
      meta.markerType === undefined,
    "Expected a plain message or batch",
  );
  const count = integer(meta.numMessagesInBatch ?? 1, "batch size", 1, 100000);
  if (meta.deliverAtTime !== undefined) {
    integer(Number(meta.deliverAtTime), "delivery timestamp");
  }
  integer(Number(meta.publishTime), "publish timestamp");
  let raw = data;
  if (meta.compression) {
    const size = integer(
      meta.uncompressedSize ?? 0,
      "uncompressed size",
      0,
      limit,
    );
    raw = decompress(meta.compression, data, size);
    check(raw.length === size, "Uncompressed size mismatch");
    delete meta.compression;
    delete meta.uncompressedSize;
    body = pack(meta, raw);
    check(body.length <= limit, "Decoded message exceeds maxMessageSize");
  }
  let slot = dispatchSlot(meta);
  if (meta.numMessagesInBatch !== undefined) {
    for (const part of splitBatch(meta, raw)) {
      if (part.index === 0) {
        slot ??= dispatchSlot(part.meta);
      }
    }
  }
  slot ??= keySharedSlot(meta.producerName + "-" + meta.sequenceId);
  return { body, meta, slot, count };
}

export function isPending(mask: readonly bigint[], index: number) {
  return (
    !mask.length ||
    Boolean((mask[index >>> 6] ?? 0n) & (1n << BigInt(index & 63)))
  );
}

export function remaining(count: number, index: number, cumulative: boolean) {
  integer(index, "batch index", 0, count - 1);
  const words: bigint[] = [];
  for (let i = 0; i < count; i += 64) {
    const full = (1n << BigInt(Math.min(count - i, 64))) - 1n;
    let clear = 0n;
    if (cumulative) {
      clear = (1n << BigInt(Math.min(64, Math.max(0, index + 1 - i)))) - 1n;
    } else if (index >= i && index < i + 64) {
      clear = 1n << BigInt(index - i);
    }
    words.push(BigInt.asIntN(64, full & ~clear));
  }
  return words;
}
