import { BaseCommand, ServerError } from "./generated/PulsarApi_pb.js";
import { check } from "./common.js";

const table = Uint32Array.from({ length: 256 }, (_, i) => {
  let x = i;
  for (let bit = 0; bit < 8; bit++) {
    x = (x >>> 1) ^ (x & 1 ? 0x82f63b78 : 0);
  }
  return x;
});

export function crc32c(data: Uint8Array) {
  let crc = 0xffffffff;
  for (const byte of data) {
    crc = table[(crc ^ byte) & 255]! ^ (crc >>> 8);
  }
  return ~crc >>> 0;
}

export function verifyPayload(payload: Buffer) {
  if (payload.length >= 2 && payload.readUInt16BE() === 0x0e01) {
    check(
      payload.length >= 10,
      "Truncated checksum",
      ServerError.ChecksumError,
    );
    const body = payload.subarray(6);
    check(
      payload.readUInt32BE(2) === crc32c(body),
      "Message checksum mismatch",
      ServerError.ChecksumError,
    );
    return body;
  }
  return payload;
}

export function encodeFrame(command: BaseCommand, body?: Buffer) {
  const cmd = BaseCommand.encode(command);
  const frame = Buffer.allocUnsafe(
    8 + cmd.length + (body ? 6 + body.length : 0),
  );
  frame.writeUInt32BE(frame.length - 4);
  frame.writeUInt32BE(cmd.length, 4);
  frame.set(cmd, 8);
  if (body) {
    frame.writeUInt16BE(0x0e01, 8 + cmd.length);
    frame.writeUInt32BE(crc32c(body), 10 + cmd.length);
    frame.set(body, 14 + cmd.length);
  }
  return frame;
}

// Accumulate each byte once, even when a frame is split across many reads.
export class FrameReader {
  private header = Buffer.alloc(4);
  private buffer: Buffer = this.header;
  private used = 0;
  constructor(private limit: number) {}
  push(
    chunk: Buffer,
    receive: (command: BaseCommand, payload: Buffer) => void,
  ) {
    let pos = 0;
    while (pos < chunk.length) {
      const n = Math.min(this.buffer.length - this.used, chunk.length - pos);
      chunk.copy(this.buffer, this.used, pos, pos + n);
      this.used += n;
      pos += n;
      if (this.used < this.buffer.length) {
        return;
      }
      this.used = 0;
      if (this.buffer === this.header) {
        const length = this.header.readUInt32BE();
        check(length > 4 && length <= this.limit, "Invalid frame size");
        this.buffer = Buffer.allocUnsafe(length);
      } else {
        const frame = this.buffer;
        this.buffer = this.header;
        const end = 4 + frame.readUInt32BE();
        check(end > 4 && end <= frame.length, "Invalid command size");
        const command = BaseCommand.decode(frame.subarray(4, end), {
          checkRequired: true,
          recursionLimit: 24,
        });
        receive(command, frame.subarray(end));
      }
    }
  }
}
