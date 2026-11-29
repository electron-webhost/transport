import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, relative } from "node:path";

import { cost, fmt, formatEstimate, groups, median, metrics, type Group } from "./analysis.ts";
import { isRecord, isResultFile, parseJson } from "./guards.ts";
import type { RunResult, ResultFile } from "./result.ts";

const md = (s: unknown) => String(s).replaceAll("|", "&#124;").replaceAll("\n", " ");
const row = (cells: unknown[]) => "| " + cells.map(md).join(" | ") + " |";
const xml = (s: string) =>
  s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;");
interface Point {
  x: number;
  y: number;
}
interface Series {
  label: string;
  points: Point[];
}
export function chart(axis: string, unit: string, series: Series[]) {
  const colors = ["#0072B2", "#D55E00", "#009E73", "#AA4499", "#242424", "#A36300"];
  const points = series.flatMap((s) => s.points);
  const logX = axis === "payload";
  const transform = (n: number) => (logX ? Math.log2(1 + n) : n);
  const maxX = Math.max(1, ...points.map((p) => transform(p.x))),
    maxY = Math.max(0.001, ...points.map((p) => p.y));
  const x = (n: number) => 86 + (transform(n) / maxX) * 690,
    y = (n: number) => 276 - (n / maxY) * 225;
  const height = 354 + series.length * 20;
  const parts = [
    `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 840 ${height}" role="img"><title>${xml(unit)} versus ${xml(axis)}</title><rect width="100%" height="100%" fill="white"/><g font-family="sans-serif" font-size="12"><text x="16" y="24">${xml(unit)}</text>`,
  ];
  for (let i = 0; i <= 4; i++) {
    const val = (i * maxY) / 4,
      yy = y(val);
    parts.push(
      `<path d="M80 ${yy}h700" stroke="#ddd"/><text x="76" y="${yy + 4}" text-anchor="end">${fmt(val)}</text>`,
    );
  }
  for (let i = 0; i <= 5; i++) {
    const value = logX ? 2 ** ((maxX * i) / 5) - 1 : (maxX * i) / 5;
    parts.push(`<text x="${x(value)}" y="298" text-anchor="middle">${fmt(value)}</text>`);
  }
  parts.push(
    `<text x="430" y="322" text-anchor="middle">${xml(axis)}${logX ? " bytes (log2(1+B))" : axis === "window" ? " bytes" : ""}</text>`,
  );
  series.forEach(({ label, points: ps }, i) => {
    const color = colors[i % colors.length];
    const sorted = ps.toSorted((a, b) => a.x - b.x);
    parts.push(
      `<polyline fill="none" stroke="${color}" stroke-width="2" points="${sorted.map((p) => x(p.x) + "," + y(p.y)).join(" ")}"/>`,
    );
    for (const p of ps)
      parts.push(
        `<circle cx="${x(p.x)}" cy="${y(p.y)}" r="3" fill="${color}"><title>${xml(label)}: ${p.x}, ${fmt(p.y)}</title></circle>`,
      );
    parts.push(`<text x="36" y="${347 + i * 20}" fill="${color}">${xml(label)}</text>`);
  });
  return parts.join("") + "</g></svg>";
}
function mid(g: Group, pick: (r: RunResult) => number | undefined) {
  const values = g.runs.flatMap((r) => {
    const v = pick(r);
    return v === undefined ? [] : [v];
  });
  return values.length ? median(values) : undefined;
}
const difference = (a?: number, b?: number) => (a === undefined || b === undefined ? undefined : a - b);
export function renderReport(files: { name: string; file: ResultFile }[], profiles: string[] = []) {
  const lines = [
    "# Transport performance",
    "",
    "Each row summarizes fresh processes. Shared CI runners are noisy. Their numbers are indicative.",
    "",
    "## Environment",
    "",
  ];
  const overhead = [
    row([
      "File / link / case / point",
      "Δ p50 ms",
      "Δ p99 ms",
      "Δ p99.9 ms",
      "Throughput loss % (ops/s)",
      "Δ CPU ms/MiB",
      "Δ V8 allocated B/op",
      "Δ sampled allocations/op",
      "Extra exact-copy buffers/op",
    ]),
    "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
  ];
  const summary = [
    row(["File / case", "N", "Quality", "ops/s", "B/s", "p50 ms", "p99 ms", "p99.9 ms"]),
    "|---|---:|---|---|---|---|---|---|",
  ];
  const stress = [row(["Case / repeat", "Result", "Bounds", "Measurements"]), "|---|---|---|---|"];
  const breakdown = [
    row([
      "Case",
      "Process CPU ms/MiB",
      "V8 allocated B/op",
      "Copy B/payload B",
      "Frames/payload B",
      "ACKs/payload B",
      "ELU sender / peer",
      "GC ms sender / peer",
      "peak heapUsed MiB, sender / peer",
      "process peak RSS MiB",
    ]),
    "|---|---:|---:|---:|---:|---:|---|---|---|---:|",
  ];
  const findings: string[] = [];
  const recommendations = new Set<string>();
  const plots: Record<string, Map<string, Point[]>> = { payload: new Map(), concurrency: new Map(), window: new Map() };
  const svg: Record<string, string> = {};
  for (const { name, file } of files) {
    const env = file.environment;
    lines.push(
      "- " +
        md(name) +
        " · " +
        [
          env.recordedAt,
          env.platform + " " + env.osRelease,
          env.arch,
          env.cpu,
          env.cores + " logical cores",
          env.availableCores + " available",
          env.speedMHz + " MHz",
          env.governor,
          env.power,
          "Node " + env.node,
          "V8 " + env.v8,
          "git " + env.commit + (env.dirty ? "+dirty" : ""),
          "load " + (env.loadAverage?.join("/") ?? "unavailable"),
          env.ci ? "shared CI" : "local",
          ...(env.warnings ?? []),
        ]
          .filter(Boolean)
          .map(md)
          .join(" · "),
    );
    for (const r of file.runs)
      if (r.allocationError)
        findings.push(
          name +
            " / " +
            r.case +
            " repeat " +
            r.repeat +
            " allocation diagnostic failed: " +
            md(r.allocationError.split("\n")[0]),
        );
    const all = groups(file);
    const candidates = new Map<string, Group[]>();
    for (const g of all) {
      const r = g.runs[0],
        p = r.params?.point;
      const label = name + " / " + g.key;
      summary.push(
        row([
          label,
          g.runs.length,
          g.invalid ? "failed" : g.noisy ? "noisy" : g.runs.length < 3 ? "insufficient repeats" : "ok",
          ...metrics.map((m) => formatEstimate(g.metrics[m])),
        ]),
      );
      if (g.invalid) {
        findings.push(
          label +
            " has " +
            g.runs.filter((run) => run.error || run.stream?.closed || run.fetch?.requests.failed).length +
            " failed or closed repeats. " +
            md(g.runs.find((run) => run.error)?.error?.split("\n")[0] ?? ""),
        );
        continue;
      }
      const c = (
        key: keyof Pick<
          ReturnType<typeof cost>,
          | "cpuMsPerMiB"
          | "allocatedBytesPerMessage"
          | "copiedPerByte"
          | "messagesPerByte"
          | "acksPerByte"
          | "copyBuffersPerMessage"
        >,
      ) => mid(g, (run) => cost(run)[key]);
      const side = (pick: (m: RunResult["sender"]) => number | undefined) =>
        [
          mid(g, (run) => pick(run.sender)),
          mid(g, (run) => {
            const m = run.fetch?.peer.metrics ?? run.stream?.peer.metrics;
            return m && pick(m);
          }),
        ]
          .map(fmt)
          .join(" / ");
      breakdown.push(
        row([
          label,
          ...(
            ["cpuMsPerMiB", "allocatedBytesPerMessage", "copiedPerByte", "messagesPerByte", "acksPerByte"] as const
          ).map((k) => fmt(c(k))),
          side((m) => m.eventLoopUtilization),
          side((m) => m.gc.totalMs),
          side((m) => m.memory.peak.heapUsed / 1048576),
          fmt(mid(g, (run) => run.sender.memory.peak.rss / 1048576)),
        ]),
      );
      if (r.variant === "package") {
        const raw = all.find(
          (other) =>
            other.runs[0].variant === "raw" &&
            other.runs[0].link === r.link &&
            other.runs[0].case === r.case &&
            JSON.stringify(other.runs[0].params) === JSON.stringify(r.params) &&
            !other.invalid,
        );
        if (raw) {
          const loss =
            raw.metrics.rate?.median && g.metrics.rate
              ? 100 * (1 - g.metrics.rate.median / raw.metrics.rate.median)
              : undefined;
          const delta = (k: "cpuMsPerMiB" | "allocatedBytesPerMessage") =>
            difference(
              c(k),
              mid(raw, (run) => cost(run)[k]),
            );
          overhead.push(
            row([
              label +
                " (" +
                (raw.noisy || g.noisy
                  ? "noisy"
                  : g.runs.length < 3 || raw.runs.length < 3
                    ? "insufficient repeats"
                    : "ok") +
                ")",
              ...(["p50", "p99", "p999"] as const).map((k) =>
                fmt(difference(g.metrics[k]?.median, raw.metrics[k]?.median)),
              ),
              fmt(loss),
              fmt(delta("cpuMsPerMiB")),
              fmt(delta("allocatedBytesPerMessage")),
              fmt(
                difference(
                  mid(g, (run) => run.allocations?.perMessage),
                  mid(raw, (run) => run.allocations?.perMessage),
                ),
              ),
              fmt(c("copyBuffersPerMessage")),
            ]),
          );
          if (!p && loss !== undefined)
            findings.push(
              label +
                " measured " +
                fmt(g.metrics.rate?.median) +
                " ops/s versus " +
                fmt(raw.metrics.rate?.median) +
                " raw (" +
                fmt(loss) +
                "% throughput loss, " +
                g.runs.length +
                " package repeats).",
            );
        }
        if (!p && r.fetch && c("copiedPerByte") !== undefined && !r.params.profile)
          findings.push(
            label +
              " posted " +
              fmt(c("copiedPerByte")) +
              " exact-copy B/payload B across " +
              fmt(c("copyBuffersPerMessage")) +
              " posted copy buffers per completed request." +
              (r.link === "worker"
                ? " An A/B candidate for the Node port adapter is transferring those private chunk buffers after copying. Measure CPU/MiB and test cancellation and caller-buffer ownership before changing it."
                : ""),
          );
        if (!raw) overhead.push(row([label + " (no matched raw)", ...Array<string>(8).fill("—")]));
        if (
          p &&
          (p.axis === "window" || p.axis === "ack") &&
          g.metrics.rate?.cv != null &&
          g.metrics.rate.cv <= 0.1 &&
          g.runs.length >= 3 &&
          !r.params.profile &&
          g.metrics.rate?.median &&
          g.metrics.p99
        ) {
          const k = [name, r.link, r.case, p.axis].join(" / ");
          const list = candidates.get(k) ?? [];
          list.push(g);
          candidates.set(k, list);
        }
      }
      if (p && plots[p.axis]) {
        const values =
          p.axis === "payload"
            ? [["MiB/s", (g.metrics.bytesPerSec?.median ?? 0) / 1048576] as const]
            : p.axis === "window"
              ? [["CPU ms/MiB", c("cpuMsPerMiB")] as const]
              : (["p50", "p99", "p999"] as const).map((k) => [k, g.metrics[k]?.median] as const);
        for (const [metric, y] of values) {
          if (y === undefined) continue;
          const key = [name, r.link, r.case, r.variant, metric].join(" / ");
          const series = plots[p.axis].get(key) ?? [];
          series.push({ x: p.value, y });
          plots[p.axis].set(key, series);
        }
      }
    }
    for (const [key, list] of candidates) {
      if (list.length < 2) continue;
      const best = Math.max(...list.map((g) => g.metrics.rate!.median));
      const eligible = list.filter((g) => g.metrics.rate!.median >= 0.95 * best);
      const axis = list[0].runs[0].params.point!.axis;
      const ackCost = (g: Group) => mid(g, (r) => cost(r).acksPerByte);
      const lowestAck = Math.min(...eligible.map((g) => ackCost(g) ?? Infinity));
      const finalists =
        axis === "ack"
          ? eligible.filter((g) => (ackCost(g) ?? Infinity) <= lowestAck * 1.05 && ackCost(g) !== undefined)
          : eligible;
      const choice = finalists.toSorted((a, b) => a.runs[0].params.point!.value - b.runs[0].params.point!.value)[0];
      if (!choice) continue;
      recommendations.add(axis);
      const value = choice.runs[0].params.point!.value;
      findings.push(
        key +
          " — " +
          (axis === "window" ? "capacity" : "ACK traffic") +
          " starting value " +
          (value === 0 ? "off" : value + " B") +
          ". Across " +
          list.length +
          " settings with throughput CV ≤10%, this is the smallest within 5% of peak rate (" +
          fmt(choice.metrics.rate?.median) +
          " vs " +
          fmt(best) +
          " ops/s)" +
          (axis === "ack"
            ? " and within 5% of the lowest ACKs/B (" + fmt(ackCost(choice)) + " vs " + fmt(lowestAck) + ")"
            : "") +
          ". Observed p99 " +
          fmt(choice.metrics.p99?.median) +
          " ms; case quality " +
          (choice.noisy ? "noisy" : "ok") +
          ".",
      );
    }
    for (const r of file.runs)
      if (r.stress)
        stress.push(
          row([
            name + " / " + r.case + " #" + r.repeat,
            (r.stress.pass ? "PASS" : "FAIL") + (r.stress.knownIssue ? " (known upstream issue)" : ""),
            r.stress.bounds +
              (r.stress.knownIssue ? " " + r.stress.knownIssue.reason + " " + r.stress.knownIssue.link : ""),
            JSON.stringify(r.stress.measurements),
          ]),
        );
  }
  lines.push(
    "",
    "## Package overhead",
    "",
    "Package minus raw median, with positive throughput loss indicating lower package throughput. Allocated B/op measures V8 heap traffic. Sampled allocations/op comes from a separate 100 ms diagnostic at a 1-byte sampling interval. Exact-copy buffers count known port-fetch body pump allocations. Missing counters appear as —.",
    "",
    ...overhead,
    "",
    "## Repeats",
    "",
    "Median [bootstrap 95% CI], sample CV. Fewer than three repeats cannot decide a regression.",
    "",
    ...summary,
    "",
    "## Resource and protocol costs",
    "",
    "RSS is sampled in the sender process; worker threads share that process. Heap values are per isolate.",
    "",
    ...breakdown,
    "",
    "## Scaling",
    "",
  );
  for (const [axis, series] of Object.entries(plots)) {
    if (!series.size) {
      lines.push("No " + axis + " sweep supplied.", "");
      continue;
    }
    svg[axis + ".svg"] = chart(
      axis,
      axis === "payload" ? "MiB/s" : axis === "window" ? "CPU ms/MiB" : "Latency (ms)",
      [...series].map(([label, points]) => ({ label, points })),
    );
    lines.push("![" + axis + " sweep](" + axis + ".svg)", "");
  }
  lines.push(
    "## Stress",
    "",
    ...stress,
    "",
    "## CPU profile hotspots",
    "",
    ...(profiles.length ? profiles : ["No CPU profiles supplied."]),
    "",
    "## Findings",
    "",
    ...findings.map((s) => "- " + s),
  );
  for (const axis of ["window", "ack"])
    if (!recommendations.has(axis))
      lines.push(
        "- No " +
          axis +
          " recommendation. This requires two or more qualifying settings for the same workload, each with at least three repeats and throughput CV ≤10%.",
      );
  return { markdown: lines.join("\n") + "\n", svg };
}
export function report(dir: string) {
  const files: { name: string; file: ResultFile }[] = [];
  const profiles: string[] = [];
  for (const item of readdirSync(dir, { withFileTypes: true, recursive: true }).toSorted((a, b) =>
    a.name.localeCompare(b.name),
  )) {
    if (!item.isFile() || !item.name.endsWith(".json")) continue;
    const path = join(item.parentPath, item.name),
      name = relative(dir, path);
    const data = parseJson(readFileSync(path, "utf8"));
    if (isResultFile(data)) files.push({ name, file: data });
    else if (item.name.endsWith(".hotspots.json") && isRecord(data) && Array.isArray(data.hotspots)) {
      profiles.push(
        "### " + md(name),
        "",
        ...data.hotspots.filter(isRecord).map((h) => "- " + fmt(Number(h.selfMs)) + " ms · " + md(h.frame)),
        "",
      );
    }
  }
  if (!files.length) throw new Error("No benchmark result files under " + dir);
  const output = renderReport(files, profiles);
  for (const [name, svg] of Object.entries(output.svg)) writeFileSync(join(dir, name), svg);
  writeFileSync(join(dir, "report.md"), output.markdown);
}
