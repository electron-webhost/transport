import { DEFAULT_MAX_CONCURRENT_REQUESTS } from "@electron-webhost/port-fetch";

import type { RunConfig } from "./config.ts";

export const axes = {
  payload: {
    case: "fetch-stream-256k",
    link: "worker",
    values: [0, 1, 16, 256, 4096, 65536, 1048576, 16777216, 67108864],
  },
  concurrency: {
    case: "fetch-json-4k",
    link: "worker",
    values: [1, 2, 4, 8, 16, 32, 64, 128, DEFAULT_MAX_CONCURRENT_REQUESTS],
  },
  window: { case: "bulk-64k", link: "worker", values: [65536, 262144, 1048576, 4194304] },
  ack: { case: "small-256b", link: "worker", values: [0, 1024, 8192, 32768, 131072] },
  chunk: { case: "fetch-stream-256k", link: "worker", values: [256, 1024, 4096, 16384, 65536, 262144] },
  channels: { case: "fetch-json-4k", link: "same-thread", values: [1, 2, 4, 8, 16, 32, 64] },
  hops: { case: "terminal", link: "relay", values: [1, 2, 3] },
  credit: { case: "bulk-64k", link: "ws", values: [0, 1] },
} as const;

export type Axis = keyof typeof axes;
export function sweepValues(axis: Axis, text?: string, budget = DEFAULT_MAX_CONCURRENT_REQUESTS): number[] {
  const defaults =
    axis === "concurrency"
      ? [...new Set([...axes.concurrency.values.filter((v) => v < budget), budget])]
      : axes[axis].values;
  const values = text === undefined ? [...defaults] : text.split(",").map((v) => (v.trim() === "" ? NaN : Number(v)));
  if (
    values.some(
      (n) =>
        !Number.isSafeInteger(n) ||
        n < 0 ||
        (n === 0 && !["ack", "credit", "payload"].includes(axis)) ||
        (axis === "hops" && n > 3) ||
        (axis === "credit" && n > 1) ||
        (axis === "payload" && n > 67108864) ||
        (axis === "concurrency" && n > budget),
    )
  )
    throw new Error("Invalid values for " + axis);
  return [...new Set(values)];
}

export function sweepPoint(base: RunConfig, axis: Axis, value: number): RunConfig {
  const c = structuredClone(base);
  c.point = { axis, value };
  const f = c.caseSpec.fetch;
  if (axis === "payload" && c.caseSpec.stream) {
    c.caseSpec.stream.frameBytes = value;
    return c;
  }
  if (axis === "payload" || axis === "chunk" || axis === "concurrency" || axis === "channels") {
    if (!f) throw new Error(axis + " requires a fetch case");
    if (axis === "payload" && c.caseSpec.stream) {
      c.caseSpec.stream.frameBytes = value;
      return c;
    }
    if (axis === "payload" || axis === "chunk") {
      if (!["download", "stream", "upload"].includes(f.kind)) throw new Error(axis + " requires a streaming body");
      if (axis === "chunk") f.chunkBytes = value;
      else f.bytes = value;
    } else if (axis === "concurrency") f.concurrency = value;
    else {
      if (c.link !== "same-thread") throw new Error("channels uses same-thread to keep the isolate count fixed");
      c.channels = value;
    }
  } else if (axis === "window") {
    c.windowBytes = value;
    if (c.options.socket) {
      delete c.options.socket.windowBytes;
      if (c.options.socket.credit)
        c.options.socket.credit = {
          ...(typeof c.options.socket.credit === "object" ? c.options.socket.credit : {}),
          windowBytes: value,
        };
    }
    if (c.options.portFetch) delete c.options.portFetch.windowBytes;
  } else if (axis === "ack") {
    const ack = value ? { bytes: value, delayMs: 1 } : undefined;
    if (f) c.options.portFetch = { ...c.options.portFetch, ackCoalesce: ack };
    else {
      if (c.link === "ws" || c.link === "relay") throw new Error("ACK byte sweep requires a port link");
      c.options.socket = {
        ...c.options.socket,
        ackCoalesce: ack ? { ...ack, frames: value === 8192 ? 32 : 65536 } : false,
      };
    }
  } else if (axis === "hops") {
    if (c.link !== "relay") throw new Error("hops requires relay");
    c.relayHops = value;
  } else {
    if (c.link !== "ws" && c.link !== "relay") throw new Error("credit requires ws or relay");
    c.options.socket = { ...c.options.socket, credit: value ? { windowBytes: c.windowBytes } : undefined };
  }
  return c;
}
