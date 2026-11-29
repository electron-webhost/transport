import { type PortSocket, opened, socketFromPort, socketFromWebSocket } from "@electron-webhost/port-socket";
import type { WebSocket } from "ws";

import { bounded, delay, equal, hash, listeners, until } from "./checks.ts";
import { LanePort } from "./port-bus.ts";
import type { SocketOp } from "./types.ts";
export const windowBytes = 32 * 1024;
export const maxFrame = 16 * 1024;

export function endpoint(raw: WebSocket | LanePort, op: SocketOp, side: string) {
  const baseline = listeners(raw);
  let ackBytes = 0;
  let peak = 0;
  const opts = {
    windowBytes,
    lowWaterBytes: windowBytes / 4,
    maxMessageBytes: maxFrame,
    credit: { windowBytes },
    ackCoalesce: op.coalesce ? { bytes: 4096, frames: 4, delayMs: 2 } : false,
  } as const;
  let socket: PortSocket;
  if (!(raw instanceof LanePort)) {
    const send = raw.send.bind(raw);
    raw.send = (
      data,
      options?: Parameters<WebSocket["send"]>[1] | ((err?: Error) => void),
      callback?: (err?: Error) => void,
    ) => {
      if (typeof data === "string" && data.startsWith('\0{"t":"ack"')) ackBytes += JSON.parse(data.slice(1)).bytes;
      return !options || typeof options === "function" ? send(data, options) : send(data, options, callback);
    };
    socket = socketFromWebSocket(raw, opts);
  } else {
    const port = raw;
    socket = socketFromPort(
      {
        start: () => port.start(),
        close: () => port.close(),
        onClose: (fn) => port.onClose(fn),
        onMessage: (fn) => port.onMessage(fn),
        postMessage(frame) {
          if (frame.t === "ack") ackBytes += frame.bytes;
          if (op.kind === "heartbeat" && side === "peer" && frame.t === "pong") return;
          port.postMessage(frame);
        },
      },
      { ...opts, idleTimeoutMs: op.kind === "heartbeat" && side === "client" ? 250 : undefined },
    );
  }
  const send = socket.send.bind(socket);
  socket.send = (frame) => {
    send(frame);
    peak = Math.max(peak, socket.bufferedAmount);
  };
  return {
    socket,
    snapshot() {
      bounded("peak bufferedAmount", peak, windowBytes + maxFrame);
      const stats = socket.stats();
      for (const k of ["acksClamped", "protocolErrors", "overloadCloses"] as const) equal("socket " + k, stats[k], 0);
      return { ...stats, buffered: socket.bufferedAmount, ackBytes };
    },
    detached() {
      equal("socket state", socket.state, "closed");
      equal(side + " underlying socket listeners", listeners(raw), baseline);
    },
  };
}

function payload(op: SocketOp, seq: number, reverse: boolean) {
  const { binary, size } = op.frames[seq];
  const header = op.index + "/" + Number(reverse) + "/" + seq + "/";
  if (!size) return binary ? new Uint8Array() : "";
  if (!binary) return ("\0" + header).padEnd(size, String(seq % 10));
  const data = Buffer.alloc(size, seq & 255);
  data.write(header);
  return data;
}

export function socketPeer(raw: WebSocket | LanePort, op: SocketOp, side = "peer") {
  const ep = endpoint(raw, op, side);
  const { socket } = ep;
  if (side === "client" && op.index === 1 && process.env.SOAK_FAULT === "listener") raw.on("message", () => {});
  const gate = Promise.withResolvers<void>();
  let failure: unknown;
  let received = 0;
  let consumed = 0;
  let throws = 0;
  const closes: (number | undefined)[] = [];
  socket.onClose((info) => {
    closes.push(info.code);
    try {
      equal(
        "close carries a transport error",
        info.error instanceof Error,
        op.code === 1006 || (side === "client" && op.kind === "heartbeat"),
      );
    } catch (error) {
      failure ??= error;
    }
  });
  if (op.kind === "throwing")
    socket.onMessage(() => {
      throws++;
      throw new Error("soak listener");
    });
  socket.onMessage(async (actual) => {
    try {
      const seq = received++;
      bounded("last delivered sequence", seq, op.frames.length - 1);
      const expected = payload(op, seq, side === "client");
      equal("frame type and hash, sequence " + seq, [typeof actual, hash(actual)], [typeof expected, hash(expected)]);
      if (side === "peer") {
        if (op.kind === "stalled" || op.code === 1006) await gate.promise;
        if (op.kind === "slow" || op.link === "relay") await delay(4);
      }
      consumed += Buffer.byteLength(actual);
    } catch (err) {
      failure ??= err;
    } // Message listeners deliberately isolate exceptions.
  });
  return {
    ready: () => opened(socket),
    async send(start: number, end: number, closeInFlight = false) {
      for (let seq = start; seq < end; seq++) {
        const aggressive = ["aggressive", "local-close", "peer-close"].includes(op.kind);
        if (aggressive ? socket.bufferedAmount >= windowBytes : socket.bufferedAmount > windowBytes / 2) {
          await socket.whenDrained();
        }
        socket.send(payload(op, seq, side === "peer"));
      }
      if (closeInFlight) {
        if (op.link !== "ws") equal("close with outstanding credit", socket.bufferedAmount > 0, true);
        socket.close(op.code, "soak");
      }
    },
    waitForDrain: () => socket.whenDrained(),
    release: () => gate.resolve(),
    received: () => received,
    async drained(n: number) {
      await until("ordered frame count", () => received, n);
      await until("receiver released every handler and ACK", () => socket.stats().heldFrames, 0);
      await until("sender outstanding bytes", () => socket.bufferedAmount, 0);
    },
    snapshot() {
      if (failure) throw failure;
      if (op.kind === "throwing") equal("throwing listener invocations", throws, received);
      return { ...ep.snapshot(), received, consumed, closes };
    },
    close: () => socket.close(op.code, "soak"),
    async disposed() {
      await until("socket closed", () => socket.state, "closed");
      await until("closed handlers settled", () => socket.stats().heldFrames, 0);
      ep.detached();
      return this.snapshot();
    },
  };
}
