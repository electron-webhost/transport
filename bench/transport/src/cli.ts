import { spawn } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { parseArgs as parseFlags } from "node:util";

import { allocationResult } from "./allocation-count.ts";
import { cost, groups, metrics } from "./analysis.ts";
import { compare } from "./compare.ts";
import {
  type BenchOptions,
  LINKS,
  type LinkName,
  type RunConfig,
  type Suite,
  SUITES,
  supports,
  type Variant,
  type WsReceiver,
} from "./config.ts";
import { environment } from "./environment.ts";
import {
  expect,
  isBenchOptions,
  isLinkName,
  isRunResult,
  isSuite,
  isVariant,
  isWsReceiver,
  parseJson,
} from "./guards.ts";
import type { StreamResult } from "./producer.ts";
import { report } from "./report.ts";
import type { ResultFile, RunResult } from "./result.ts";
import { DEFAULT_SEND_BUDGET, type SendBudget } from "./scheduler.ts";
import { stressCases, stressSpec, stressBounds, isStressName } from "./stress.ts";
import { axes, sweepPoint, sweepValues, type Axis } from "./sweep.ts";
import { CASES, findCase } from "./workload.ts";

/**
 * `pnpm bench --suite smoke|full [--link <name>] [--case <name>] [--allocation-count] [--profile cpu|heap] [--variant raw|package]
 * [--seed n] [--repeat n] [--window bytes] [--send-budget bytes,ms] [--options json | --options-file file.json]
 * [--ws-receiver pausable|standard] [--label text]
 * [--out results/file.json]`. Every (link, case, variant)
 * runs in a fresh Node process so one run's heap, timers and JIT state never leak into the next.
 */
interface Args {
  allocationCount: boolean;
  axis?: Axis;
  values?: string;
  stress: boolean;
  profile?: "cpu" | "heap";
  suite: Suite;
  links: LinkName[];
  cases: string[];
  variants: Variant[];
  seed: number;
  repeat: number;
  windowBytes: number;
  sendBudget: SendBudget;
  options: BenchOptions;
  wsReceiver?: WsReceiver;
  label?: string;
  out: string;
}

const usage = `Usage: pnpm bench [sweep --axis payload|concurrency|window|ack|chunk|channels|hops|credit [--values n,n] | stress] [--suite smoke|full] [--link names] [--case names]
  [--allocation-count] [--profile cpu|heap] [--variant raw|package] [--seed n] [--repeat n] [--window bytes] [--send-budget bytes,ms]
  [--options json | --options-file path] [--ws-receiver pausable|standard] [--label text] [--out file]
pnpm bench report <results-dir>
pnpm bench compare <baseline.json> <candidate.json>
`;

function parseArgs(argv: string[]): Args | undefined {
  const command = argv[0];
  const sweep = command === "sweep";
  if (sweep || command === "stress") argv = argv.slice(1);
  const { values } = parseFlags({
    args: argv[0] === "--" ? argv.slice(1) : argv,
    options: {
      "allocation-count": { type: "boolean" },
      axis: { type: "string" },
      values: { type: "string" },
      profile: { type: "string" },
      help: { type: "boolean", short: "h" },
      suite: { type: "string" },
      link: { type: "string" },
      case: { type: "string" },
      variant: { type: "string" },
      seed: { type: "string" },
      repeat: { type: "string" },
      window: { type: "string" },
      "send-budget": { type: "string" },
      options: { type: "string" },
      "options-file": { type: "string" },
      "ws-receiver": { type: "string" },
      label: { type: "string" },
      out: { type: "string" },
    },
  });
  if (values.help) return undefined;
  const stress = command === "stress" || values.suite === "stress";
  if (sweep && stress) throw new Error("choose sweep or stress");
  if (sweep !== !!values.axis || (!sweep && values.values))
    throw new Error("sweep requires --axis; --values requires sweep");
  const axis =
    values.axis === undefined
      ? undefined
      : expect(values.axis, (v): v is Axis => typeof v === "string" && Object.hasOwn(axes, v), "sweep axis");
  const profile = values.profile;
  if (profile && ((profile !== "cpu" && profile !== "heap") || stress))
    throw new Error("use --profile cpu|heap on a performance case");
  const suite = expect(
    values.suite === "stress" ? "smoke" : (values.suite ?? "smoke"),
    isSuite,
    `suite (known: ${Object.keys(SUITES).join(", ")})`,
  );
  const link = values.link ?? (axis ? axes[axis].link : undefined);
  const links: LinkName[] = link
    ? link.split(",").map((l) => expect(l, isLinkName, `link (known: ${LINKS.join(", ")})`))
    : [...LINKS];
  const caseArg =
    values.case ??
    (stress ? Object.keys(stressCases).join(",") : axis ? axes[axis].case : undefined) ??
    (suite === "smoke" ? "terminal,fetch-json-4k" : undefined);
  const cases = caseArg
    ? caseArg.split(",").map((c) => {
        if (!stress) return findCase(c).name;
        if (!isStressName(c)) throw new Error("unknown stress case " + c);
        return c;
      })
    : CASES.map((c) => c.name);
  const wsReceiverArg = values["ws-receiver"];
  const variant = values.variant ?? (stress || axis === "ack" || axis === "credit" ? "package" : undefined);
  const variants: Variant[] = variant
    ? variant.split(",").map((v) => expect(v, isVariant, "variant (raw or package)"))
    : ["raw", "package"];
  const repeat = Number(values.repeat ?? (suite === "full" && !stress && !profile ? 7 : 1));
  const windowBytes = Number(values.window ?? 1048576);
  if (!Number.isSafeInteger(repeat) || repeat < 1 || !Number.isSafeInteger(windowBytes) || windowBytes < 1)
    throw new Error("repeat and window must be positive integers");
  if (stress && variants.some((v) => v !== "package")) throw new Error("stress uses the package variant");
  return {
    suite,
    axis,
    allocationCount: !stress && !profile && (suite === "full" || values["allocation-count"] === true),
    values: values.values,
    stress,
    profile: profile === "cpu" || profile === "heap" ? profile : undefined,
    links,
    cases,
    variants,
    seed: Number(values.seed ?? 20261027),
    repeat,
    windowBytes,
    sendBudget: parseSendBudget(values["send-budget"]),
    options: parseOptions(values.options, values["options-file"]),
    wsReceiver:
      wsReceiverArg === undefined
        ? undefined
        : expect(wsReceiverArg, isWsReceiver, "ws receiver (pausable or standard)"),
    label: values.label,
    out:
      values.out ??
      `results/${axis ?? (stress ? "stress" : suite)}-${new Date().toISOString().replace(/[:.]/g, "-")}.json`,
  };
}

function parseSendBudget(text: string | undefined): SendBudget {
  if (text === undefined) return DEFAULT_SEND_BUDGET;
  const [bytes, ms] = text.split(",").map(Number);
  if (bytes === undefined || ms === undefined || !isPositive(bytes) || !isPositive(ms)) {
    // Finite, since the config reaches the run processes as JSON (Infinity would become null).
    throw new Error(`--send-budget takes "bytes,ms", both finite and positive: ${text}`);
  }
  return { bytes, ms };
}

function isPositive(n: number): boolean {
  return Number.isFinite(n) && n > 0;
}

function parseOptions(inline: string | undefined, file: string | undefined): BenchOptions {
  if (inline !== undefined && file !== undefined) throw new Error("pass --options or --options-file, not both");
  const text = inline ?? (file === undefined ? "{}" : readFileSync(file, "utf8"));
  return expect(parseJson(text), isBenchOptions, "options ({ socket?, portFetch?, relay? }, each an object)");
}

function runOne(config: RunConfig, repeat: number): Promise<RunResult> {
  return new Promise((resolvePromise, reject) => {
    const child = spawn(
      process.execPath,
      [
        ...process.execArgv,
        fileURLToPath(new URL("./run-one.ts", import.meta.url)),
        JSON.stringify(config),
        String(repeat),
      ],
      {
        stdio: ["ignore", "pipe", "inherit"],
      },
    );
    const timeoutMs = Math.max(45000, (config.warmupMs + config.measureMs) * 4 + 30000);
    const timeout = setTimeout(() => child.kill("SIGKILL"), timeoutMs);
    let result: RunResult | undefined;
    const lines = createInterface({ input: child.stdout });
    lines.on("line", (line) => {
      if (line.startsWith("RESULT ")) result = expect(parseJson(line.slice(7)), isRunResult, "run result");
      else process.stderr.write(`${line}\n`);
    });
    child.once("error", reject);
    child.once("close", (code, signal) => {
      clearTimeout(timeout);
      if (!result)
        reject(
          new Error(
            signal === "SIGKILL"
              ? `run exceeded supervisor deadline of ${timeoutMs} ms or was killed`
              : `run exited with ${signal ?? code} without a result`,
          ),
        );
      else if (code !== 0 && !result.error) resolvePromise({ ...result, error: `run exited with ${signal ?? code}` });
      else resolvePromise(result);
    });
  });
}

function summarize(r: RunResult): string {
  if (r.error) return `ERROR ${r.error.split("\n")[0]}`;
  if (r.stress)
    return (
      (r.stress.pass ? "PASS " : "FAIL ") +
      (r.stress.knownIssue
        ? "[known upstream issue] " + r.stress.knownIssue.reason + " " + r.stress.knownIssue.link + " "
        : "") +
      JSON.stringify(r.stress.measurements)
    );
  if (r.fetch) {
    const f = r.fetch;
    return `${f.requests.completed} req, ttfb p50 ${f.ttfbMs.p50Ms} p99 ${f.ttfbMs.p99Ms} ms, complete p50 ${f.completeMs.p50Ms} ms, ${mib(f.goodput.bytesPerSec)} MiB/s, thread cpu ${r.sender.threadCpu?.utilization ?? "-"}, process cpu ${r.sender.cpu.utilization}${f.cancel ? `, cancel p50 ${f.cancel.cancelToSettledMs.p50Ms} ms` : ""}`;
  }
  const s = r.stream;
  if (!s) return "no result";
  const lat = s.stream?.fromIntended;
  const rpc = s.rpc?.fromIntended;
  const closed = s.closed
    ? `CLOSED ${s.closed.code ?? "-"}${s.closed.reason ? ` (${s.closed.reason})` : ""} in ${s.closed.phase} after ${s.closed.afterMs} ms; `
    : "";
  return `${closed}${s.goodput.messagesPerSec} msg/s ${mib(s.goodput.bytesPerSec)} MiB/s, lat p50 ${lat?.p50Ms ?? "-"} p99 ${lat?.p99Ms ?? "-"} ms, late ${s.stream?.late ?? 0}, yields ${s.stream?.yields ?? "-"} max burst ${s.stream?.maxBurstMs ?? "-"} ms${rpc ? `, rpc p50 ${rpc.p50Ms} p99 ${rpc.p99Ms} ms${s.rpc?.censored ? ` (${s.rpc.censored} censored)` : ""}` : ""}, sender thread cpu ${r.sender.threadCpu?.utilization ?? "-"}, peer thread cpu ${s.peer.metrics?.threadCpu?.utilization ?? "-"}, process cpu ${r.sender.cpu.utilization}${s.cancel ? `, cancel ${s.cancel.closeToClosedMs} ms` : ""}${backlogSummary(s)}`;
}

/** The `consumer` cases' backlog, recovery and cancel release, in MiB. */
function backlogSummary(s: StreamResult): string {
  const parts: string[] = [];
  const b = s.backlog;
  if (b) {
    parts.push(
      `e2e backlog max ${mib(b.maxEndToEndBytes)} end ${mib(b.endEndToEndBytes)} MiB, in flight max ${mib(b.maxInFlightBytes)} end ${mib(b.endInFlightBytes)} MiB, abandoned ${b.abandonedFrames}`,
    );
    if (b.recovery)
      parts.push(
        `recovery cleared after ${b.recovery.clearedAfterMs ?? "never"} ms, then ${mib(b.recovery.consumedBytesPerSecAfter ?? 0)} MiB/s`,
      );
  }
  const c = s.peer.consumer;
  if (c) {
    parts.push(`peer queue max ${mib(c.maxQueuedBytes)} end ${mib(c.endQueuedBytes)} MiB`);
    if (c.recovery) parts.push(`peer queue empty ${c.recovery.queueEmptyAfterMs ?? "never"} ms after recovery`);
  }
  const m = s.peer.metrics?.memory;
  if (m && c)
    parts.push(
      `peer heap ${mib(m.baseline.heapUsed)}→${mib(m.last.heapUsed)} (max ${mib(m.peak.heapUsed)}) MiB, rss max ${mib(m.peak.rss)} MiB`,
    );
  const r = s.release;
  if (r) {
    parts.push(
      `peer saw close after ${r.peerSawCloseAfterMs} ms, consumed ${r.consumedAfterCancel ?? "-"} after cancel, dropped ${r.droppedAtPeer}, never delivered ${r.neverDelivered}, peer arrayBuffers ${mib(r.peerArrayBuffersAtClose)}→${mib(r.peerArrayBuffersAfter)} MiB`,
    );
  } else if (s.peerClose) {
    parts.push(`peer closed ${s.peerClose.code ?? "-"}, dropped ${s.peerClose.droppedAtClose.frames} frames`);
  }
  return parts.length > 0 ? `; ${parts.join(", ")}` : "";
}

function mib(bytesPerSec: number): number {
  return Math.round((bytesPerSec / 1048576) * 10) / 10;
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  if (argv[0] === "--") argv.shift();
  if (argv[0] === "compare") return compare(argv.slice(1));
  if (argv[0] === "report") {
    if (argv.length !== 2) throw new Error("usage: report <results-dir>");
    return report(resolve(argv[1]));
  }
  const args = parseArgs(argv);
  if (!args) {
    process.stdout.write(usage);
    return;
  }
  const { warmupMs, measureMs } = SUITES[args.suite];
  const file: ResultFile = { environment: environment(), label: args.label, options: args.options, runs: [] };
  const out = resolve(process.cwd(), args.out);
  mkdirSync(dirname(out), { recursive: true });
  for (const warning of file.environment.warnings) process.stderr.write("Warning: " + warning + "\n");
  const configs: RunConfig[] = [];
  for (const link of args.links) {
    for (const caseName of args.cases) {
      for (const variant of args.variants) {
        const stressCase = args.stress
          ? stressSpec(expect(caseName, isStressName, "stress case"), measureMs)
          : undefined;
        if (stressCase && link !== stressCase.link) continue;
        const config: RunConfig = {
          link,
          variant,
          suite: args.suite,
          seed: args.seed,
          caseSpec: stressCase?.caseSpec ?? findCase(caseName),
          stress: args.stress,
          windowBytes: args.windowBytes,
          sendBudget: args.sendBudget,
          warmupMs,
          measureMs,
          options:
            args.stress && (caseName === "socket-death" || caseName === "relay-stall")
              ? { ...args.options, socket: { ...args.options.socket, credit: { windowBytes: args.windowBytes } } }
              : args.options,
          wsReceiver: args.wsReceiver,
        };
        if (args.stress && caseName === "fetch-churn") {
          config.warmupMs = 1000;
          config.measureMs = args.suite === "full" ? 60000 : 15000;
        }
        if (args.stress && caseName === "worker-death")
          config.options = { ...config.options, portFetch: { maxConcurrentRequests: 32, ...config.options.portFetch } };
        const reason = supports(config);
        if (reason) {
          process.stdout.write(`skip  ${link}/${caseName}/${variant}: ${reason}\n`);
          continue;
        }
        if (args.axis)
          configs.push(
            ...sweepValues(args.axis, args.values, args.options.portFetch?.maxConcurrentRequests).map((value) =>
              sweepPoint(config, args.axis!, value),
            ),
          );
        else configs.push(config);
      }
    }
  }
  if (!configs.length) throw new Error("No supported cases selected");
  for (let repeat = 0; repeat < args.repeat; repeat++) {
    for (const config of configs) {
      if (args.profile)
        config.profile = {
          kind: args.profile,
          prefix:
            out.replace(/\.json$/, "") +
            "-" +
            [config.link, config.caseSpec.name, config.variant, config.point?.value ?? "base", repeat].join("-"),
        };
      const identity = {
        link: config.link,
        case: config.caseSpec.name,
        variant: config.variant,
        suite: config.suite,
        seed: config.seed,
        repeat,
        params: {
          point: config.point,
          workload: config.caseSpec,
          windowBytes: config.windowBytes,
          measureMs: config.measureMs,
          warmupMs: config.warmupMs,
          sendBudget: config.sendBudget,
          profile: args.profile,
          wsReceiver: config.wsReceiver,
        },
        options: config.options,
      };
      let result: RunResult;
      try {
        result = await runOne(config, repeat);
      } catch (e) {
        result = expect({ ...identity, error: String(e) }, isRunResult, "failed run");
      }
      if (result.error) Object.assign(result, identity);
      if (args.stress && !result.stress)
        result.stress = {
          pass: false,
          bounds: stressBounds[expect(config.caseSpec.name, isStressName, "stress case")],
          measurements: { error: result.error?.split("\n")[0] ?? "missing result" },
        };
      if (
        result.error ||
        result.fetch?.requests.failed ||
        result.stream?.closed ||
        (result.stress?.pass === false && !result.stress.knownIssue)
      )
        process.exitCode = 1;
      if (!result.error && !result.stress) result.cost = cost(result);
      if (args.allocationCount && result.cost && !result.stream?.closed && !result.fetch?.requests.failed) {
        try {
          const diagnostic = await runOne({ ...config, countAllocations: true, measureMs: 100 }, repeat);
          result.allocations = allocationResult(diagnostic);
        } catch (e) {
          result.allocationError = String(e);
          process.stderr.write("Allocation repeat failed: " + String(e) + "\n");
          process.exitCode = 1;
        }
      }
      file.runs.push(result);
      process.stdout.write(
        `${config.link}/${config.caseSpec.name}/${config.variant}${config.point ? "@" + config.point.value : ""}#${repeat}: ${summarize(result)}\n`,
      );
      writeFileSync(out, JSON.stringify(file, null, 2));
    }
  }
  file.summary = groups(file).map(({ key, metrics: estimates, noisy, invalid }) => ({
    key,
    metrics: estimates,
    noisy,
    invalid,
  }));
  writeFileSync(out, JSON.stringify(file, null, 2));
  if (args.axis) {
    const csv = ["axis,value,link,case,variant,metric,n,median,ciLow,ciHigh,cv,noisy,invalid"];
    for (const g of groups(file))
      for (const m of metrics) {
        const e = g.metrics[m];
        const r = g.runs[0];
        if (e)
          csv.push(
            [
              args.axis,
              r.params.point?.value,
              r.link,
              r.case,
              r.variant,
              m,
              e.n,
              e.median,
              ...e.ci,
              e.cv,
              g.noisy,
              g.invalid,
            ].join(","),
          );
      }
    writeFileSync(out.replace(/\.json$/, "") + ".csv", csv.join("\n") + "\n");
  }
  process.stdout.write(`wrote ${out}\n`);
}

main().catch((err: unknown) => {
  process.stderr.write(`${err instanceof Error ? (err.stack ?? err.message) : String(err)}\n`);
  process.exit(1);
});
