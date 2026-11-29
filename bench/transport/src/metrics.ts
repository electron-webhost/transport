import {
  constants,
  monitorEventLoopDelay,
  performance,
  PerformanceObserver,
  type PerformanceEntry,
} from "node:perf_hooks";
import { getHeapStatistics, setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";

import { startAllocationCount } from "./allocation-count.ts";
import { round } from "./histogram.ts";

/**
 * Process-level cost of a run: CPU time (user + system deltas over the window, for the process and
 * for the calling thread alone), memory sampled
 * every `intervalMs` with the peak kept, GC events and event-loop delay from `perf_hooks`. The
 * sampler is cheap enough to leave on during measurement; per-frame instrumentation is not.
 */
export interface MemorySample {
  rss: number;
  heapUsed: number;
  external: number;
  arrayBuffers: number;
}

export interface CpuMetrics {
  userMs: number;
  systemMs: number;
  totalMs: number;
  /** CPU seconds per wall second. */
  utilization: number;
}

export interface ProcessMetrics {
  heapSizeLimit?: number;
  wallMs: number;
  /**
   * The whole process: on the `worker` link the sender's and the peer's numbers are the same
   * process (both threads, plus V8's GC and compiler threads). Use `threadCpu` to tell them apart.
   */
  cpu: CpuMetrics;
  /** The calling thread only (`process.threadCpuUsage()`, Node 23.9+; absent on older Node). */
  threadCpu?: CpuMetrics;
  memory: { samples: number; peak: MemorySample; last: MemorySample; baseline: MemorySample };
  allocationSamples?: number;
  allocatedBytes?: number;
  eventLoopUtilization?: number;
  gc: { count: number; totalMs: number; maxMs: number; byKind?: Record<string, { count: number; totalMs: number }> };
  eventLoopDelay: { p50Ms: number; p99Ms: number; maxMs: number };
}

const KEYS = ["rss", "heapUsed", "external", "arrayBuffers"] as const;

const allocated = () => {
  const value: unknown = Reflect.get(getHeapStatistics(), "total_allocated_bytes");
  return typeof value === "number" ? value : undefined;
};

export function startMetrics(intervalMs = 250, countAllocations = false): { stop(): ProcessMetrics } {
  const baseline = snapshot();
  const peak: MemorySample = { ...baseline };
  let last: MemorySample = baseline;
  let samples = 1;
  const timer = setInterval(() => {
    last = snapshot();
    samples++;
    for (const key of KEYS) {
      if (last[key] > peak[key]) peak[key] = last[key];
    }
  }, intervalMs);
  timer.unref();

  const beforeAllocated = allocated();
  const elu = performance.eventLoopUtilization();
  const byKind: Record<string, { count: number; totalMs: number }> = {};
  const kinds: Record<number, string> = {
    [constants.NODE_PERFORMANCE_GC_MINOR]: "minor",
    [constants.NODE_PERFORMANCE_GC_MAJOR]: "major",
    [constants.NODE_PERFORMANCE_GC_INCREMENTAL]: "incremental",
    [constants.NODE_PERFORMANCE_GC_WEAKCB]: "weakcb",
  };
  const gc = { count: 0, totalMs: 0, maxMs: 0 };
  const record = (entries: PerformanceEntry[]) => {
    for (const entry of entries) {
      const detail: unknown = Reflect.get(entry, "detail");
      const kind =
        typeof detail === "object" && detail && "kind" in detail && typeof detail.kind === "number"
          ? kinds[detail.kind]
          : undefined;
      const bucket = (byKind[kind ?? "unknown"] ??= { count: 0, totalMs: 0 });
      bucket.count++;
      bucket.totalMs += entry.duration;
      gc.count++;
      gc.totalMs += entry.duration;
      if (entry.duration > gc.maxMs) gc.maxMs = entry.duration;
    }
  };
  const observer = new PerformanceObserver((list) => record(list.getEntries()));
  observer.observe({ entryTypes: ["gc"] });

  const loop = monitorEventLoopDelay({ resolution: 10 });
  loop.enable();
  const cpuStart = process.cpuUsage();
  const threadCpuStart = process.threadCpuUsage?.();
  const finishAllocationCount = countAllocations ? startAllocationCount() : undefined;
  const wallStart = performance.now();

  return {
    stop() {
      const cpu = process.cpuUsage(cpuStart);
      const threadCpu = threadCpuStart && process.threadCpuUsage(threadCpuStart);
      const wallMs = performance.now() - wallStart;
      clearInterval(timer);
      record(observer.takeRecords());
      observer.disconnect();
      loop.disable();
      last = snapshot();
      for (const key of KEYS) {
        if (last[key] > peak[key]) peak[key] = last[key];
      }
      return {
        heapSizeLimit: getHeapStatistics().heap_size_limit,
        allocationSamples: finishAllocationCount?.(),
        wallMs: round(wallMs),
        cpu: cpuMetrics(cpu, wallMs),
        threadCpu: threadCpu && cpuMetrics(threadCpu, wallMs),
        memory: { samples, peak, last, baseline },
        eventLoopUtilization: performance.eventLoopUtilization(elu).utilization,
        allocatedBytes: beforeAllocated === undefined ? undefined : allocated()! - beforeAllocated,
        gc: { byKind, count: gc.count, totalMs: round(gc.totalMs), maxMs: round(gc.maxMs) },
        eventLoopDelay: {
          p50Ms: round(loop.percentile(50) / 1e6),
          p99Ms: round(loop.percentile(99) / 1e6),
          maxMs: round(loop.max / 1e6),
        },
      };
    },
  };
}

function cpuMetrics(usage: NodeJS.CpuUsage, wallMs: number): CpuMetrics {
  const userMs = usage.user / 1000;
  const systemMs = usage.system / 1000;
  return {
    userMs: round(userMs),
    systemMs: round(systemMs),
    totalMs: round(userMs + systemMs),
    utilization: round((userMs + systemMs) / wallMs),
  };
}

let collectGarbage: (() => void) | undefined;

/**
 * Request a synchronous major GC in this isolate. Native backing-store sweeping can continue
 * after it returns. Cache the exposed function so sampling does not allocate another VM context.
 */
export function forceGc(): boolean {
  try {
    if (!collectGarbage) {
      setFlagsFromString("--expose-gc");
      const gc: unknown = runInNewContext("gc");
      if (typeof gc !== "function") return false;
      collectGarbage = () => gc({ type: "major", execution: "sync" });
    }
    collectGarbage();
    return true;
  } catch {
    return false;
  }
}

export function snapshot(): MemorySample {
  const m = process.memoryUsage();
  return { rss: m.rss, heapUsed: m.heapUsed, external: m.external, arrayBuffers: m.arrayBuffers };
}

function liveMemory() {
  if (!forceGc()) throw new Error("forced GC unavailable for retained-buffer bound");
  return snapshot();
}

/**
 * The first full GC marks dead frames. Its backing-store sweep can still be running when
 * process.memoryUsage() reads Node's allocator. A second full GC on the same JS turn finishes
 * the previous sweep; no producer, handler or consumer callback runs between the two readings.
 * Collect the baseline the same way so outstanding warmup frees cannot mask retained growth.
 */
export function retainedBuffers(onImmediatePeak?: (baseline: number, before: number, sample: number) => void) {
  liveMemory();
  const baseline = liveMemory();
  const result = { baseline, peakImmediateBufferDelta: 0, peakBufferDelta: 0, peakHeapDelta: 0, samples: 0 };
  return {
    result,
    sample() {
      const before = liveMemory().arrayBuffers;
      const immediateDelta = before - baseline.arrayBuffers;
      result.samples++;
      if (result.samples === 1 || immediateDelta > result.peakImmediateBufferDelta) {
        result.peakImmediateBufferDelta = Math.max(result.peakImmediateBufferDelta, immediateDelta);
        onImmediatePeak?.(baseline.arrayBuffers, before, result.samples);
      }
      const current = liveMemory();
      result.peakBufferDelta = Math.max(result.peakBufferDelta, current.arrayBuffers - baseline.arrayBuffers);
      result.peakHeapDelta = Math.max(result.peakHeapDelta, current.heapUsed - baseline.heapUsed);
    },
  };
}
