import {
  createPortFetch,
  DEFAULT_MAX_CONCURRENT_REQUESTS,
  fromNodePort,
  PortBusyError,
  PortClosedError,
} from "@electron-webhost/port-fetch";

import { type RunConfig, type LinkName } from "./config.ts";
import { Histogram } from "./histogram.ts";
import { setupLink, type LinkHandle } from "./links/index.ts";
import { forceGc, snapshot, type ProcessMetrics } from "./metrics.ts";
import { HEADER_BYTES } from "./protocol.ts";
import { sleep } from "./scheduler.ts";
import { findCase, type CaseSpec } from "./workload.ts";

const MiB = 1048576;
const closedError = (e: unknown) => e instanceof PortClosedError;
const limitMs = 2000;
/** Whole frames that fit either on admission or immediately after a low-water drain. */
export function firehoseLimits(payloadBytes: number, windowBytes: number, lowWaterBytes: number) {
  const wireBytes = payloadBytes + HEADER_BYTES;
  const frames = Math.max(Math.floor(windowBytes / wireBytes), Math.floor(lowWaterBytes / wireBytes) + 1);
  return { frames, queueBytes: frames * payloadBytes, bufferBytes: frames * wireBytes };
}
export const stressCases = {
  "fetch-churn": ["worker", "fetch-json-4k-c8"],
  knee: ["worker", "fetch-json-4k"],
  channels: ["same-thread", "terminal"],
  bodies: ["worker", "fetch-stream-256k"],
  firehose: ["worker", "sustained-slow"],
  storm: ["worker", "small-256b"],
  "body-64m": ["worker", "fetch-download-32m"],
  "worker-death": ["worker", "fetch-download-32m"],
  "socket-death": ["ws", "terminal"],
  "relay-stall": ["relay", "sustained-slow"],
} as const;
export type StressName = keyof typeof stressCases;
export const stressBounds: Record<StressName, string> = {
  "fetch-churn":
    "After 1 s warm-up: process RSS growth <= 384 MiB and heapUsed growth in each isolate <= 256 MiB, without forced GC.",
  channels:
    "Every additional channel opens within 2 s and closes. Stop at +96 MiB RSS, 10 s or cap, fail above +128 MiB.",
  storm: "One-byte frames all received, completion barrier within 2 s.",
  "socket-death":
    "Full credit window. All 32 blocked drains settle on abnormal close 1006 within 2 s. Post-GC array buffers within +1 MiB and heap within +4 MiB.",
  knee: "First batch with PortBusyError or completion p99 >100 ms. Every accepted request settles, activeRequests returns to 0.",
  "body-64m": "Single response ends at exactly 67,108,864 B, with 0 active requests.",
  "worker-death":
    "Pending headers and reads at the full request budget reject with PortClosedError within 2 s, active requests = 0, post-GC heap within +4 MiB and array buffers within +1 MiB.",
  bodies:
    "Hold simultaneous unread streaming bodies to +96 MiB RSS, busy, 10 s or cap. Cancel all within 2 s, active requests = 0 and RSS growth <128 MiB.",
  firehose:
    "Port backpressure contract: ACK follows completion of every message handler (packages/port-socket/README.md, Backpressure). Positive goodput and clean drain. For payload P, wire frame F=P+8, admission window W and drain low water L, N=max(floor(W/F),floor(L/F)+1). Peak queued payload over all enqueues in (0,N*P]. At least two samples per isolate: backing-store growth after two same-turn full GCs <= N*F and heap growth <= W + 4 MiB.",
  "relay-stall":
    "Exactly one half-window consumer stall, queued payload >0 and <= window + one frame, positive goodput and all submitted frames confirmed at the drain barrier.",
};
export function isStressName(v: unknown): v is StressName {
  return typeof v === "string" && Object.hasOwn(stressCases, v);
}
export interface StressResult {
  pass: boolean;
  knownIssue?: { reason: string; link: string };
  bounds: string;
  measurements: Record<string, number | string | boolean>;
}
export function churnResult(sender: ProcessMetrics, worker: ProcessMetrics, requests: number): StressResult {
  if (
    !requests ||
    sender.memory.samples < 2 ||
    worker.memory.samples < 2 ||
    !sender.heapSizeLimit ||
    !worker.heapSizeLimit
  )
    throw new Error("Incomplete fetch-churn samples");
  const rssDelta = sender.memory.peak.rss - sender.memory.baseline.rss;
  const senderHeapDelta = sender.memory.peak.heapUsed - sender.memory.baseline.heapUsed;
  const workerHeapDelta = worker.memory.peak.heapUsed - worker.memory.baseline.heapUsed;
  return {
    pass: rssDelta <= 384 * MiB && Math.max(senderHeapDelta, workerHeapDelta) <= 256 * MiB,
    bounds: stressBounds["fetch-churn"],
    knownIssue: {
      reason: "Undici can defer cleanup of native Request signal followers at high request rates.",
      link: "https://github.com/electron-webhost/transport/blob/main/docs/spec.md#known-limitations",
    },
    measurements: {
      requests,
      rssDelta,
      senderHeapDelta,
      workerHeapDelta,
      senderHeapSizeLimit: sender.heapSizeLimit,
      workerHeapSizeLimit: worker.heapSizeLimit,
    },
  };
}
export function stressSpec(name: StressName, measureMs: number): { link: LinkName; caseSpec: CaseSpec } {
  const [link, source] = stressCases[name];
  const caseSpec = structuredClone(findCase(source));
  caseSpec.name = name;
  caseSpec.description = stressBounds[name];
  if (name === "firehose" || name === "relay-stall") {
    caseSpec.stream!.ratePerSec = 0;
    delete caseSpec.rpc;
    delete caseSpec.cancelAtEnd;
    if (name === "relay-stall") {
      delete caseSpec.consumer;
      caseSpec.slowConsumer = { everyMs: 2147483647, pauseMs: Math.floor(measureMs / 2) };
    }
  }
  return { link, caseSpec };
}

async function deadline<T>(work: Promise<T>, ms = limitMs): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      work,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error("stress deadline exceeded: " + ms + " ms")), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function collected() {
  if (!forceGc()) throw new Error("forced GC unavailable");
  await sleep(30);
  forceGc();
  return snapshot();
}
export async function probe(config: RunConfig, link: LinkHandle): Promise<StressResult> {
  const name = config.caseSpec.name;
  const before = await collected();
  if (name === "channels") {
    const active: LinkHandle[] = [];
    const closures: Promise<void>[] = [];
    const cap = config.suite === "smoke" ? 128 : 4096;
    let reason = "cap";
    let rssDelta = 0;
    const begin = performance.now();
    try {
      while (active.length < cap) {
        const next = await setupLink("same-thread", config);
        active.push(next);
        closures.push(new Promise((resolve) => next.endpoint!.onClose(() => resolve())));
        await deadline(next.endpoint!.ready());
        rssDelta = snapshot().rss - before.rss;
        if (rssDelta >= 96 * MiB || performance.now() - begin > 10000) {
          reason = rssDelta >= 96 * MiB ? "memory" : "time";
          break;
        }
      }
    } catch (e) {
      reason = String(e);
    } finally {
      await Promise.all(active.map((l) => l.teardown()));
      await deadline(Promise.all(closures));
    }
    return {
      pass: ["cap", "memory", "time"].includes(reason) && active.length > 0 && rssDelta < 128 * MiB,
      bounds: stressBounds["channels"],
      measurements: { additionalOpen: active.length, cap, rssDelta, reason },
    };
  }
  if (name === "storm") {
    const end = link.endpoint!;
    await end.ready();
    const count = config.suite === "smoke" ? 8192 : 262144;
    const reply = new Promise<number>((resolve) => end.onMessage((data) => resolve(Number(data))));
    const byte = new Uint8Array(1);
    for (let i = 0; i < count; i++) {
      end.send(byte);
      if ((i + 1) % 256 === 0) await sleep(0);
    }
    end.send("count");
    const received = await deadline(reply);
    return {
      pass: received === count,
      bounds: stressBounds["storm"],
      measurements: { count, received },
    };
  }
  if (name === "socket-death") {
    const end = link.endpoint!;
    await end.ready();
    const closed = new Promise<number | undefined>((resolve) => end.onClose((info) => resolve(info.code)));
    const chunk = new Uint8Array(65536);
    for (let n = 0; n < Math.ceil(config.windowBytes / chunk.length); n++) end.send(chunk);
    const buffered = end.bufferedAmount ?? 0;
    let premature = 0;
    let killed = false;
    const drains = Array.from({ length: 32 }, async () => {
      await end.whenDrained!();
      if (!killed) premature++;
    });
    await sleep(20);
    const start = performance.now();
    killed = true;
    await link.breakPeer!();
    const [code] = await deadline(Promise.all([closed, ...drains]));
    const elapsedMs = performance.now() - start;
    const after = await collected();
    const bufferDelta = after.arrayBuffers - before.arrayBuffers;
    const heapDelta = after.heapUsed - before.heapUsed;
    return {
      pass:
        buffered >= config.windowBytes &&
        premature === 0 &&
        code === 1006 &&
        elapsedMs <= limitMs &&
        bufferDelta <= MiB &&
        heapDelta <= 4 * MiB,
      bounds: stressBounds["socket-death"],
      measurements: { buffered, premature, drains: drains.length, code: code ?? 0, elapsedMs, bufferDelta, heapDelta },
    };
  }
  const fetch = createPortFetch(fromNodePort(link.port!), {
    windowBytes: config.windowBytes,
    ...config.options.portFetch,
  });
  const get = (path: string) => fetch(new Request("http://bench.local/" + path));
  // Warm native fetch/stream code before measuring retention.
  await (await get("download?bytes=1")).arrayBuffer();
  const baseline = await collected();
  const budget = config.options.portFetch?.maxConcurrentRequests ?? DEFAULT_MAX_CONCURRENT_REQUESTS;
  if (name === "knee") {
    const sloMs = 100;
    for (let concurrency = 1; ; concurrency = Math.min(budget + 1, concurrency * 2)) {
      const lat = new Histogram();
      let busy = 0;
      await deadline(
        Promise.all(
          Array.from({ length: concurrency }, async () => {
            const start = performance.now();
            try {
              await (await get("json")).arrayBuffer();
              lat.record(performance.now() - start);
            } catch (e) {
              if (e instanceof PortBusyError) busy++;
              else throw e;
            }
          }),
        ),
        10000,
      );
      const p99Ms = lat.percentile(0.99);
      if (busy || p99Ms > sloMs || concurrency === budget + 1)
        return {
          pass: (busy > 0 || p99Ms > sloMs) && fetch.stats().activeRequests === 0,
          bounds: stressBounds["knee"],
          measurements: { concurrency, budget, busy, p99Ms, sloMs },
        };
    }
  }
  if (name === "body-64m") {
    // Read exactly one body without concatenating it into another 64 MiB allocation.
    const reader = (await get("download?bytes=67108864")).body!.getReader();
    let bytes = 0;
    for (;;) {
      const part = await reader.read();
      if (part.done) break;
      bytes += part.value.length;
    }
    return {
      pass: bytes === 64 * MiB && fetch.stats().activeRequests === 0,
      bounds: stressBounds["body-64m"],
      measurements: { bytes, peakQueuedBytes: fetch.stats().peakQueuedBytes },
    };
  }
  if (name === "worker-death") {
    const bodies = Math.floor(budget / 2);
    const readers = await deadline(
      Promise.all(
        Array.from({ length: bodies }, async () => {
          const reader = (await get("stall-body")).body!.getReader();
          await reader.read();
          return reader;
        }),
      ),
    );
    const pending = [
      ...readers.map((reader) => reader.read().then(() => false, closedError)),
      ...Array.from({ length: budget - bodies }, () => get("stall").then(() => false, closedError)),
    ];
    const active = fetch.stats().activeRequests;
    await sleep(30);
    const start = performance.now();
    await link.breakPeer!();
    const closed = (await deadline(Promise.all(pending))).filter(Boolean).length;
    const elapsedMs = performance.now() - start;
    const after = await collected();
    const heapDelta = after.heapUsed - baseline.heapUsed;
    const bufferDelta = after.arrayBuffers - baseline.arrayBuffers;
    return {
      pass:
        active === budget &&
        closed === budget &&
        elapsedMs <= limitMs &&
        fetch.stats().activeRequests === 0 &&
        heapDelta <= 4 * MiB &&
        bufferDelta <= MiB,
      bounds: stressBounds["worker-death"],
      measurements: { active, bodies, closed, elapsedMs, heapDelta, bufferDelta },
    };
  }
  const bodies: Response[] = [];
  const cap = Math.min(budget + 1, config.suite === "smoke" ? 64 : 1024);
  let reason = "cap";
  let rssDelta = 0;
  const begin = performance.now();
  try {
    while (bodies.length < cap) {
      try {
        bodies.push(await deadline(get("download?bytes=67108864")));
      } catch (e) {
        if (e instanceof PortBusyError) {
          reason = e.name;
          break;
        }
        reason = String(e);
        break;
      }
      rssDelta = snapshot().rss - baseline.rss;
      if (rssDelta >= 96 * MiB || performance.now() - begin > 10000) {
        reason = rssDelta >= 96 * MiB ? "memory" : "time";
        break;
      }
    }
  } finally {
    await deadline(Promise.all(bodies.map((r) => r.body!.cancel())));
  }
  return {
    pass:
      ["cap", "memory", "time", "PortBusyError"].includes(reason) &&
      bodies.length > 0 &&
      rssDelta < 128 * MiB &&
      fetch.stats().activeRequests === 0,
    bounds: stressBounds["bodies"],
    measurements: { open: bodies.length, cap, rssDelta, reason, peakQueuedBytes: fetch.stats().peakQueuedBytes },
  };
}
