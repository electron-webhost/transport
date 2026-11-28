import type { ResultFile, RunResult } from "./result.ts";
import { flattenStats } from "./stats.ts";
import { xorshift32 } from "./workload.ts";

export interface Estimate {
  n: number;
  median: number;
  ci: [number, number];
  cv: number | null;
}
export const noiseLimit = 0.1;
export const changeLimit = 0.05;
export function median(values: number[]) {
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}
export function estimate(values: number[]): Estimate | undefined {
  if (!values.length) return undefined;
  const n = values.length;
  const mean = values.reduce((a, b) => a + b, 0) / n;
  const sd = n > 1 ? Math.sqrt(values.reduce((sum, v) => sum + (v - mean) ** 2, 0) / (n - 1)) : 0;
  const random = xorshift32(0x635f4253);
  const m = median(values);
  let ci: [number, number] = [m, m];
  if (sd > 0) {
    const boot = Array.from({ length: 2000 }, () =>
      median(Array.from({ length: n }, () => values[Math.floor((random() / 2 ** 32) * n)])),
    ).toSorted((a, b) => a - b);
    ci = [boot[49], boot[1949]];
  }
  return { n, median: m, ci, cv: n < 2 ? null : mean === 0 ? 0 : sd / Math.abs(mean) };
}

const ratio = (v: number | undefined, d: number) => (d && v !== undefined ? v / d : undefined);
export function cost(r: RunResult) {
  const bytes = r.fetch?.goodput.bytes ?? r.stream?.goodput.bytes ?? 0;
  const messages = r.fetch?.requests.completed ?? r.stream?.goodput.messages ?? 0;
  const peer = r.fetch?.peer.metrics ?? r.stream?.peer.metrics;
  const separateProcess = r.link === "ws" || r.link === "relay";
  const cpuMs = separateProcess ? peer && r.sender.cpu.totalMs + peer.cpu.totalMs : r.sender.cpu.totalMs;
  const alloc = r.sender.allocatedBytes;
  const peerAlloc = peer?.allocatedBytes;
  const allocated =
    alloc === undefined
      ? undefined
      : r.link === "same-thread"
        ? alloc
        : peerAlloc === undefined
          ? undefined
          : alloc + peerAlloc;
  const flat = flattenStats(r.stats ?? {});
  const sum = (pattern: RegExp) => {
    const entries = Object.entries(flat).filter(([path]) => pattern.test(path));
    return entries.length ? entries.reduce((s, [, v]) => s + v, 0) : undefined;
  };
  const copies = sum(/\.bodyBytesSent$/);
  const chunks = sum(/\.framesSent\.(request|response)-chunk$/);
  const wire = sum(/\.framesSent(\.[^.]+)?$/);
  const rawHeads = sum(/\.raw(Request|Reply)Heads$/);
  const unaryHeads = r.params.workload?.fetch?.kind === "json" ? rawHeads : undefined;
  const acks = unaryHeads !== undefined ? 0 : sum(/\.acksSent$|\.framesSent\.ack$|\.rawCreditAcksSent$/);
  const transportMessages =
    wire === undefined ? (sum(/\.rawMessagesSent$/) ?? unaryHeads) : wire + (r.stream ? (acks ?? 0) : 0);

  const perSide = (ms: number | undefined) => ({
    cpuMsPerByte: ratio(ms, bytes),
    cpuMsPerMessage: ratio(ms, messages),
  });
  return {
    payloadBytes: bytes,
    messages,
    exactCopyBytes: copies,
    exactCopyBuffers: chunks,
    copiedPerByte: ratio(copies, bytes),
    ackCount: acks,
    acksPerByte: ratio(acks, bytes),
    rawFetchHeads: rawHeads,
    transportMessages,
    messagesPerByte: ratio(transportMessages, bytes),
    allocatedBytesPerMessage: ratio(allocated, messages),
    copyBuffersPerMessage: ratio(chunks, messages),
    cpuMsPerMiB: ratio(cpuMs, bytes / 1048576),
    cpuMsPerMessage: ratio(cpuMs, messages),
    sender: perSide(r.sender.cpu.totalMs),
    peer: perSide(peer?.cpu.totalMs),
    senderThread: perSide(r.sender.threadCpu?.totalMs),
    peerThread: perSide(peer?.threadCpu?.totalMs),
  };
}

export function observations(r: RunResult) {
  const h = r.fetch?.completeMs ?? r.stream?.stream?.fromIntended;
  return {
    rate: r.fetch?.goodput.requestsPerSec ?? r.stream?.goodput.messagesPerSec,
    bytesPerSec: r.fetch?.goodput.bytesPerSec ?? r.stream?.goodput.bytesPerSec,
    p50: h?.samples ? h.p50Ms : undefined,
    p99: h?.samples ? h.p99Ms : undefined,
    p999: h?.samples ? h.p999Ms : undefined,
  };
}
export const metrics = ["rate", "bytesPerSec", "p50", "p99", "p999"] as const;
export type Metric = (typeof metrics)[number];
export type Estimates = Partial<Record<Metric, Estimate>>;
export function runKey(r: RunResult) {
  const p = r.params?.point;
  return [r.link, r.case, r.variant].join("/") + (p ? "@" + p.axis + "=" + p.value : "");
}
export interface Group {
  key: string;
  runs: RunResult[];
  metrics: Estimates;
  noisy: boolean;
  invalid: boolean;
}
export function groups(file: ResultFile): Group[] {
  const byKey = new Map<string, RunResult[]>();
  for (const run of file.runs) {
    if (run.stress) continue;
    const key = runKey(run);
    const bucket = byKey.get(key) ?? [];
    bucket.push(run);
    byKey.set(key, bucket);
  }
  return [...byKey].map(([key, runs]) => {
    const valid = runs.filter((r) => !r.error && !r.stream?.closed && !r.fetch?.requests.failed);
    const samples = valid.map(observations);
    const estimates: Estimates = {};
    for (const m of metrics) estimates[m] = estimate(samples.flatMap((s) => (s[m] === undefined ? [] : [s[m]])));
    const noisy = metrics.some((m) => (estimates[m]?.cv ?? 0) > noiseLimit);
    return { key, runs, metrics: estimates, noisy, invalid: valid.length !== runs.length };
  });
}
export function verdict(a: Group | undefined, b: Group | undefined) {
  if (
    !a ||
    !b ||
    a.noisy ||
    b.noisy ||
    a.invalid ||
    b.invalid ||
    JSON.stringify(a.runs[0]?.params) !== JSON.stringify(b.runs[0]?.params) ||
    a.runs[0]?.seed !== b.runs[0]?.seed
  )
    return "noisy";
  let improved = false;
  for (const m of metrics) {
    const x = a.metrics[m],
      y = b.metrics[m];
    if (!x || !y || Math.min(x.n, y.n) < 3) return "noisy";
  }
  for (const m of metrics) {
    const x = a.metrics[m]!,
      y = b.metrics[m]!;
    const delta = y.median - x.median;
    if (Math.abs(delta) <= changeLimit * Math.abs(x.median) || !(x.ci[0] > y.ci[1] || y.ci[0] > x.ci[1])) continue;
    if (m.startsWith("p") ? delta > 0 : delta < 0) return "regressed";
    improved = true;
  }
  return improved ? "improved" : "unchanged";
}
export const fmt = (v: number | undefined) => (v === undefined ? "—" : Number(v.toPrecision(5)).toString());
export function formatEstimate(e?: Estimate) {
  return e
    ? fmt(e.median) +
        " [" +
        fmt(e.ci[0]) +
        ", " +
        fmt(e.ci[1]) +
        "] CV " +
        (e.cv === null ? "—" : fmt(e.cv * 100) + "%")
    : "—";
}
