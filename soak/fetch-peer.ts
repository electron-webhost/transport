import { createHash } from "node:crypto";
import type { MessagePort } from "node:worker_threads";

import {
  type Port,
  type PortStats,
  type PortMessage,
  isPortMessage,
  fromNodePort,
  servePort,
} from "@electron-webhost/port-fetch";

import { bounded, delay, equal, listeners, until } from "./checks.ts";

export const chunkSize = 8192;
export const windowBytes = 4 * chunkSize;
export const budget = 4;
export const cookies = ["a=1; Path=/", "b=2; HttpOnly"];

export function options(coalesce: boolean) {
  return {
    windowBytes,
    maxChunkBytes: chunkSize,
    maxConcurrentRequests: budget,
    ackCoalesce: coalesce ? { bytes: 2 * chunkSize, delayMs: 2 } : undefined,
  };
}

// Account at the sender, keyed by the transport request ID. Capture violations outside the
// runtime callback, since the transport translates exceptions from postMessage into errors.
export function meteredPort(raw: MessagePort, ownSubscriptions = false) {
  const port = fromNodePort(raw);
  type Meter = { sent: number; received: number; ack: number };
  const streams = new Map<number, Meter>();
  const subscriptions: (() => void)[] = [];
  let closed = false;
  function subscription(off: () => void) {
    if (ownSubscriptions) subscriptions.push(off);
    return off;
  }
  const byToken = new Map<string | null, Meter>();
  let violation: { id: number; outstanding: number } | undefined;
  function observe(frame: PortMessage, sending: boolean) {
    if (frame.type === "request") {
      const meter = { sent: 0, ack: 0, received: 0 };
      streams.set(frame.id, meter);
      byToken.set(new URL(frame.url).searchParams.get("token"), meter);
    }
    const meter = streams.get(frame.id);
    if (!meter) return;
    if (frame.type === "request-chunk" || frame.type === "response-chunk") {
      if (sending) meter.sent += frame.chunk.length;
      else meter.received += frame.chunk.length;
    }
    if (!sending && frame.type === "ack") meter.ack += frame.bytes;
    if (meter) {
      const outstanding = meter.sent - meter.ack;

      if (outstanding < 0 || outstanding > windowBytes + chunkSize) violation ??= { id: frame.id, outstanding };
    }
  }
  return {
    port: {
      ...port,
      postMessage(frame) {
        observe(frame, true);
        port.postMessage(frame);
      },
      onMessage(fn) {
        return subscription(
          port.onMessage((frame) => {
            if (isPortMessage(frame)) observe(frame, false);
            fn(frame);
          }),
        );
      },
      onClose(fn) {
        return subscription(
          port.onClose(() => {
            closed = true;
            fn();
          }),
        );
      },
    } satisfies Port,
    closed: () => closed,
    detach() {
      equal("client connection subscriptions", subscriptions.length, 2);
      for (const off of subscriptions) off();
    },
    meter: (token: number) => byToken.get(String(token)),
    check() {
      equal("per-body outstanding bytes in [0, window + chunk]", violation, undefined);
    },
  };
}

export function record(token: number, seq: number, size: number, sse: boolean) {
  if (sse) return Buffer.from("id: " + seq + "\ndata: " + token + "\n\n");
  const bytes = Buffer.alloc(size, (token + 37 * seq) & 255);
  bytes.writeUInt32LE(token);
  bytes.writeUInt32LE(seq, 4);
  return bytes;
}

export function stream(token: number, count: number, size: number, wire: ReturnType<typeof meteredPort>, sse = false) {
  let seq = 0;
  let sent = 0;
  return new ReadableStream<Uint8Array<ArrayBuffer>>(
    {
      async pull(controller) {
        if (seq === count) {
          // Keep the sender live through the final ACK. Ended bodies legitimately retire tail credit.
          await until("consumed bytes acknowledged for stream " + token, () => wire.meter(token)?.ack ?? 0, sent);
          controller.close();
        } else {
          if (sse) await delay(40);
          const data = record(token, seq++, size, sse);
          sent += data.length;
          controller.enqueue(data);
        }
      },
    },
    { highWaterMark: 0 },
  );
}

export async function verifyBody(
  body: NonNullable<Request["body"]>,
  token: number,
  count: number,
  size: number,
  sse = false,
  slow = false,
) {
  const actual = createHash("sha256");
  let bytes = 0;
  for await (const data of body) {
    actual.update(data);
    bytes += data.length;
    if (slow) await delay(1);
  }
  const expected = createHash("sha256");
  let length = 0;
  for (let seq = 0; seq < count; seq++) {
    const data = record(token, seq, size, sse);
    expected.update(data);
    length += data.length;
  }
  equal("ordered body " + token, [bytes, actual.digest("hex")], [length, expected.digest("hex")]);
  return bytes;
}

export function checkFetch(stats: PortStats) {
  for (const key of [
    "activeRequests",
    "queuedBytes",
    "acksClamped",
    "protocolErrors",
    "invalidFrames",
    "ignoredFrames",
  ] as const) {
    equal("fetch " + key, stats[key], 0);
  }
  bounded("peak queued bytes", stats.peakQueuedBytes, budget * (windowBytes + chunkSize));
}

export function fetchPeer(raw: MessagePort, coalesce: boolean) {
  const baseline = listeners(raw);
  const wire = meteredPort(raw);
  // A Request has a dependent signal. Keep the observed signal alive until the assertion,
  // including when the handler has returned and GC runs while its response is still streaming.
  const signals = new Map<number, AbortSignal>();
  const aborted = new Set<number>();

  let uploadBytes = 0;
  const server = servePort(
    wire.port,
    async (req) => {
      const p = new URL(req.url).searchParams;
      const kind = p.get("kind");
      const token = Number(p.get("token"));
      const count = Number(p.get("count"));
      const size = Number(p.get("size"));
      equal("handler request method", req.method, kind === "post" ? "POST" : "GET");
      equal("request Set-Cookie sequence", req.headers.getSetCookie(), cookies);
      signals.set(token, req.signal);
      const stopped = Promise.withResolvers<void>();
      req.signal.addEventListener(
        "abort",
        () => {
          aborted.add(token);
          stopped.resolve();
        },
        { once: true },
      );
      if (p.get("cut") === "headers" || ["headers", "abort-head"].includes(kind ?? "")) await stopped.promise;

      if (kind === "throw") throw new TypeError("handler failed");
      if (kind === "post") {
        if (!req.body) throw new Error("missing upload");
        const consumed = await verifyBody(req.body, token, count, size);
        uploadBytes += consumed;
      }
      let body;
      if (
        p.get("cut") === "body" ||
        ["idle", "total", "abort-body", "cancel", "drop", "throw-body", "error-body"].includes(kind ?? "")
      ) {
        // Let a slow cut lane fill its own window. Keep the source live until the physical close.
        const prefix = p.get("cut") === "body" && kind === "slow" ? windowBytes / size : 1;
        let seq = 0;
        body = new ReadableStream<Uint8Array<ArrayBuffer>>(
          {
            async pull(c) {
              if (seq < prefix) {
                if (kind === "sse") await delay(40);
                c.enqueue(record(token, seq++, size, kind === "sse"));
                return;
              }
              if (kind === "throw-body") throw new RangeError("body pull failed");
              if (kind === "error-body") {
                c.error(new TypeError("body errored"));
                return;
              }
              await stopped.promise;
            },
          },
          { highWaterMark: 0 },
        );
      } else {
        body = stream(token, count, size, wire, kind === "sse");
      }
      return new Response(body, {
        headers: [
          ...cookies.map((v): [string, string] => ["set-cookie", v]),
          ["content-type", kind === "sse" ? "text/event-stream" : "application/octet-stream"],
        ],
      });
    },
    options(coalesce),
  );
  return {
    started: (token: number) => signals.has(token),
    aborted: (token: number) => signals.get(token)?.aborted === true && aborted.has(token),
    snapshot() {
      wire.check();
      return { stats: server.stats(), uploadBytes, handlers: signals.size };
    },
    dispose() {
      server.close();
      raw.close();
      equal("server port listeners", listeners(raw), baseline);
    },
  };
}
