import assert from "node:assert/strict";
import { createHook } from "node:async_hooks";
import { createHash } from "node:crypto";
import { setImmediate as turn, setTimeout as delay } from "node:timers/promises";

import type { Draw, Report, Sample } from "./types.ts";

export { delay };

export function equal(label: string, actual: unknown, expected: unknown) {
  // Put the label in the compared values so Node prints it alongside the structural diff.
  assert.deepStrictEqual({ [label]: actual }, { [label]: expected });
}

export function bounded(label: string, actual: number, limit: number) {
  if (actual > limit) equal(label + " (maximum)", actual, limit);
}

export async function until<T>(label: string, read: () => T | Promise<T>, expected: T, ms = 3000) {
  const end = performance.now() + ms;
  let actual;
  while ((actual = await read()) !== expected && performance.now() < end) await delay(2);
  equal(label, actual, expected);
}

export async function deadline<T>(label: string, fn: () => Promise<T>, ms = 10_000) {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      fn(),
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(label + ": expected completion within " + ms + "ms, still pending")),
          ms,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export function durationMs(input = "10m") {
  const match = /^(\d+(?:\.\d+)?)([smh])$/.exec(input);
  const ms = match && Number(match[1]) * ({ s: 1000, m: 60_000, h: 3_600_000 }[match[2]] ?? 0);
  if (ms === null || !Number.isSafeInteger(ms) || ms < 1 || ms > 2 ** 30)
    throw new Error("Invalid SOAK_DURATION: " + input);
  return ms;
}

export function generator(seed: string): Draw {
  let state = createHash("sha256").update(seed).digest().readUInt32LE();
  return function draw(limit) {
    state = (state + 0x6d2b79f5) >>> 0;
    let x = Math.imul(state ^ (state >>> 15), state | 1);
    x ^= x + Math.imul(x ^ (x >>> 7), x | 61);
    return Math.floor((((x ^ (x >>> 14)) >>> 0) / 2 ** 32) * limit);
  };
}

export const hash = (data: string | Uint8Array) => createHash("sha256").update(data).digest("hex");

export function listeners(raw: { listenerCount(name: string): number }) {
  return ["open", "message", "error", "close"].map((name) => raw.listenerCount(name));
}

// getActiveResourcesInfo omits unref'ed timers. Track Timeout ids, without retaining the timers.
const timers = new Set<number>();
createHook({
  init(id, type) {
    if (type === "Timeout") timers.add(id);
  },
  destroy(id) {
    timers.delete(id);
  },
}).enable();

export async function resources() {
  // Allow a final coalescing tick and libuv close/destroy callbacks.
  await delay(12);
  await turn();
  await turn();
  const active = process
    .getActiveResourcesInfo()
    .filter((s) => /TCP|MessagePort|Timeout|Worker/i.test(s))
    .toSorted();
  return { active, timers: timers.size };
}

export async function memory() {
  if (!globalThis.gc) throw new Error("Run with --expose-gc");
  globalThis.gc();
  await turn();
  globalThis.gc();
  const { heapUsed, external, arrayBuffers } = process.memoryUsage();
  return { heapUsed, external, arrayBuffers };
}

export function recordHeap(report: Report, main: Sample, worker: Sample, rss: number) {
  report.heap.push({ index: report.index, main, worker, rss });
  const warm = report.heap[0];
  const tail = report.heap.slice(-3);
  if (tail.length < 3) return;
  const MiB = 1024 ** 2;
  const rssLimit = warm.rss + Math.max(256 * MiB, warm.rss / 4);
  if (tail.every((entry) => entry.rss > rssLimit) && (report.heap.at(-4)?.rss ?? 0) <= rssLimit) {
    const warning = `checkpoint ${report.index}: three consecutive post-GC RSS samples above ${rssLimit} bytes`;
    report.warnings.push(warning);
    console.warn(warning);
  }
  for (const side of ["main", "worker"] as const) {
    for (const metric of ["heapUsed", "external", "arrayBuffers"] as const) {
      const baseline = warm[side][metric];
      const limit = baseline + (metric === "arrayBuffers" ? 4 * MiB : Math.max(baseline / 4, 16 * MiB));
      const samples = tail.map((entry) => entry[side][metric]);
      if (samples.every((bytes) => bytes > limit))
        equal(side + " consecutive post-GC " + metric + " above " + limit, samples, []);
    }
  }
}

export function weighted(weights: Record<string, number>, draw: Draw) {
  const bag = Object.entries(weights).flatMap(([kind, n]) => Array<string>(n).fill(kind));
  return () => bag[draw(bag.length)];
}
