import { connect } from "node:net";
import { once } from "node:events";
import assert from "node:assert/strict";
import { FrameReader, encodeFrame } from "../dist/frames.js";
import {
  MessageMetadata,
  SingleMessageMetadata,
  BaseCommand_Type as Type,
} from "../dist/generated/PulsarApi_pb.js";
import { sized, pack } from "../dist/payload.js";

export { Type, encodeFrame };

export async function dial(port) {
  const socket = connect(port, "127.0.0.1");
  const frames = new FrameReader(8 * 1024 * 1024);
  const responses = [];
  socket.on("data", (chunk) =>
    frames.push(chunk, (command, body) => {
      responses.push({ command, body });
      socket.emit("response");
    }),
  );
  await once(socket, "connect");
  async function next() {
    if (!responses.length) {
      await once(socket, "response", { signal: AbortSignal.timeout(3000) });
    }
    return responses.shift();
  }
  async function request(command, body) {
    socket.write(encodeFrame(command, body));
    return (await next()).command;
  }
  async function open(token) {
    const connect = { clientVersion: "test", protocolVersion: 21 };
    if (token) {
      Object.assign(connect, {
        authMethodName: "token",
        authData: Buffer.from(token),
      });
    }
    const result = await request({ type: Type.CONNECT, connect });
    assert.equal(result.type, Type.CONNECTED);
  }
  async function producer(topic = "orders") {
    const created = await request({
      type: Type.PRODUCER,
      producer: {
        topic,
        producerId: 1n,
        requestId: 2n,
        producerName: "events",
      },
    });
    assert.equal(created.type, Type.PRODUCER_SUCCESS);
    return created.producerSuccess;
  }
  return { socket, open, next, request, producer, responses };
}

export function batch(values, sequenceId = 0n) {
  const parts = values.flatMap((data, index) => {
    const bytes = Buffer.from(data);
    return [
      sized(
        SingleMessageMetadata.encode({
          payloadSize: bytes.length,
          sequenceId: sequenceId + BigInt(index),
          properties: [{ key: "index", value: String(index) }],
          partitionKey: "abc",
        }),
      ),
      bytes,
    ];
  });
  const highestSequenceId = sequenceId + BigInt(values.length - 1);
  const meta = MessageMetadata.create({
    producerName: "events",
    sequenceId,
    highestSequenceId,
    publishTime: BigInt(Date.now()),
    numMessagesInBatch: values.length,
  });
  const command = {
    type: Type.SEND,
    send: {
      producerId: 1n,
      sequenceId,
      highestSequenceId,
      numMessages: values.length,
    },
  };
  return { command, body: pack(meta, Buffer.concat(parts)) };
}
