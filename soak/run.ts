import { createHash, randomBytes } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import { setImmediate as turn } from "node:timers/promises";
import { parseArgs } from "node:util";

import { deadline, delay, durationMs, equal, generator, memory, recordHeap, resources } from "./checks.ts";
import * as fetchSuite from "./fetch.ts";
import { peerHost } from "./host.ts";
import type { Host } from "./host.ts";
import * as socketSuite from "./socket.ts";
import type { Draw, Launch, Operation, Report, Workload } from "./types.ts";

const { values } = parseArgs({ options: { project: { type: "string" }, "ports-only": { type: "boolean" } } });
const suites = { "port-fetch": fetchSuite, "port-socket": socketSuite };
const projects = values.project ? [values.project] : Object.keys(suites);
if (projects.some((name) => !Object.hasOwn(suites, name))) throw new Error("Unknown --project " + values.project);
const summary = {
  seed: process.env.SOAK_SEED || randomBytes(8).toString("hex"),
  node: process.version,
  durationMs: durationMs(process.env.SOAK_DURATION),
  portsOnly: Boolean(values["ports-only"]),
  projects: {} as Record<string, Report>,
};
console.log("SOAK_SEED=" + summary.seed + " Node=" + summary.node + " duration=" + summary.durationMs + "ms");
function save() {
  const file = process.env.SOAK_REPORT;
  if (file) {
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(file, JSON.stringify(summary, null, 2) + "\n");
  }
}

let current: Report;
function fail(error: unknown): never {
  current.status = "failed";
  current.failure = error instanceof Error ? (error.stack ?? error.message) : String(error);
  try {
    save();
  } catch (reportError) {
    console.error("Writing SOAK_REPORT failed", reportError);
  }
  const { project, index, phase, counts, recent, inFlight, failedIndex, failure } = current;
  writeFileSync(
    2,
    JSON.stringify(
      { seed: summary.seed, node: summary.node, project, index, phase, counts, recent, inFlight, failedIndex, failure },
      null,
      2,
    ) + "\n",
  );
  process.exit(1); // A wedged peer or leaked handle must not keep a failed CI job alive.
}
process.on("uncaughtException", fail);
process.on("unhandledRejection", fail);

async function run<T extends Operation>(
  name: string,
  make: (host: Host, draw: Draw, portsOnly: boolean) => Workload<T>,
) {
  const report: Report = {
    project: name,
    index: 0,
    phase: "setup",
    counts: {},
    outcomes: {},
    recent: [],
    inFlight: [],
    peakLanes: 0,
    heap: [],
    waveRss: [],
    warnings: [],
    status: "running",
  };
  summary.projects[name] = current = report;
  save();
  const cold = await resources();
  const host = peerHost(fail);
  const load = make(host, generator(summary.seed + "/" + name), summary.portsOnly);
  const live = await resources();
  const workerBase = await deadline("worker startup", host.resources);
  const planHash = createHash("sha256");
  const launch: Launch = async (op, fn) => {
    report.inFlight.push(op);
    report.peakLanes = Math.max(report.peakLanes, report.inFlight.length);
    report.counts[op.kind] = (report.counts[op.kind] ?? 0) + 1;
    try {
      const timed = ["headers", "idle", "total", "heartbeat"].includes(op.kind);
      const outcome = await deadline(name + " operation " + op.index, fn, timed ? 2250 : 10_000);
      report.outcomes[outcome] = (report.outcomes[outcome] ?? 0) + 1;
      report.inFlight.splice(report.inFlight.indexOf(op), 1);
    } catch (error) {
      report.failedIndex = op.index;
      fail(error);
    } // Snapshot siblings before another completion changes the set.
  };
  async function wave(limit: number, warm?: number) {
    const ops = load.plan(report.index + 1, limit, warm);
    if (!ops.length || ops.length > limit) throw new Error("invalid wave width " + ops.length);
    report.index += ops.length;
    report.phase = "wave " + ops[0].index + "–" + report.index;
    report.recent = [...report.recent, ...ops].slice(-32);
    if (warm === undefined) planHash.update(JSON.stringify(ops) + "\n");
    const sample = { index: report.index, peakRss: process.memoryUsage.rss() };
    report.waveRss.push(sample);
    const observe = () => {
      sample.peakRss = Math.max(sample.peakRss, process.memoryUsage.rss());
    };
    const timer = setInterval(observe, 25);
    try {
      await deadline(report.phase, () => load.wave(ops, launch), 15_000);
    } finally {
      clearInterval(timer);
      observe();
    }
    equal("all wave lanes settled", report.inFlight.length, 0);
    return ops.length;
  }
  async function checkpoint() {
    report.phase = "checkpoint";
    await deadline("quiesce", () => load.close());
    const actual = { main: await resources(), worker: await deadline("worker resources", host.resources) };
    equal("live handles and timers", actual, report.resources ?? { main: live, worker: workerBase });
    report.resources ??= actual;
    equal(
      "started vs terminal outcomes",
      Object.values(report.outcomes).reduce((a, b) => a + b, 0),
      report.index,
    );
    const [main, worker] = await Promise.all([memory(), deadline("worker GC", host.memory)]);
    await turn();
    recordHeap(report, main, worker, process.memoryUsage.rss());
    if (report.heap.length % 20 === 1) save();
  }
  for (let i = 0; i < load.warmWaves; i++) await wave(16, i);
  await checkpoint();
  const start = performance.now();
  const rate = name === "port-fetch" ? 12 : 16;
  const target = Math.ceil((summary.durationMs * rate) / 1000);
  let done = 0,
    waves = 0;
  while (done < target) {
    done += await wave(target - done);
    if (++waves % 8 === 0 || done === target) await checkpoint();
    const remaining = start + Math.min((done * 1000) / rate, summary.durationMs) - performance.now();
    if (remaining > 0) await delay(remaining);
  }
  const elapsedMs = performance.now() - start;
  report.load = {
    operations: done,
    elapsedMs,
    opsPerSecond: (done * 1000) / elapsedMs,
    planHash: planHash.digest("hex"),
  };
  await deadline("worker shutdown", () => host.stop());
  equal("resources after worker shutdown", await resources(), cold);
  report.phase = "finished";
  report.status = "passed";
  console.log(
    name +
      " SOAK_SEED=" +
      summary.seed +
      " counts=" +
      JSON.stringify(report.counts) +
      " load=" +
      report.load.opsPerSecond.toFixed(2) +
      " ops/s",
  );
  save();
}

for (const name of projects) {
  try {
    if (name === "port-fetch") await run(name, fetchSuite.workload);
    else await run(name, socketSuite.workload);
  } catch (error) {
    fail(error);
  }
}
