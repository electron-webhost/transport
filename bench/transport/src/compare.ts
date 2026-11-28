import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

import { groups, metrics, formatEstimate, verdict, median, fmt } from "./analysis.ts";
import { expect, isResultFile, parseJson } from "./guards.ts";
import type { RunResult } from "./result.ts";
import { flattenStats } from "./stats.ts";

function diagnostics(r: RunResult) {
  const peer = r.fetch?.peer.metrics ?? r.stream?.peer.metrics;
  const fields: Record<string, number | undefined> = {
    "rpc p99 ms": r.stream?.rpc?.fromIntended.p99Ms,
    yields: r.stream?.stream?.yields,
    "max burst ms": r.stream?.stream?.maxBurstMs,
    "sender thread cpu": r.sender.threadCpu?.utilization,
    "peer thread cpu": peer?.threadCpu?.utilization,
    "sender process cpu": r.sender.cpu.utilization,
    "peer process cpu": peer?.cpu.utilization,
    "sender peak rss MiB": r.sender.memory.peak.rss / 1048576,
    "peer peak rss MiB": peer && peer.memory.peak.rss / 1048576,
    ...flattenStats(r.stats ?? {}),
  };
  return fields;
}
export function compare(paths: string[]) {
  if (paths.length !== 2) throw new Error("usage: compare <baseline.json> <candidate.json>");
  const files = paths.map((path) => expect(parseJson(readFileSync(path, "utf8")), isResultFile, "result file"));
  const [a, b] = files.map((file) => new Map(groups(file).map((g) => [g.key, g])));
  const lines = files.map((f, i) =>
    [paths[i], f.environment.commit + (f.environment.dirty ? "+dirty" : ""), f.label, JSON.stringify(f.options)].join(
      " ",
    ),
  );
  lines.push(
    "",
    "| Case | Verdict | " + metrics.join(" | ") + " |",
    "|---|---|" + metrics.map(() => "---").join("|") + "|",
  );
  const counters = ["", "| Case | Counter | Baseline | Candidate |", "|---|---|---:|---:|"];
  for (const key of new Set([...a.keys(), ...b.keys()])) {
    const x = a.get(key),
      y = b.get(key);
    lines.push(
      "| " +
        [
          key,
          verdict(x, y),
          ...metrics.map((m) => formatEstimate(x?.metrics[m]) + " → " + formatEstimate(y?.metrics[m])),
        ].join(" | ") +
        " |",
    );
    const [left, right] = [x, y].map((g) => g?.runs.filter((r) => !r.error).map(diagnostics) ?? []);
    for (const path of new Set([...left, ...right].flatMap((row) => Object.keys(row)))) {
      const [before, after] = [left, right].map((rows) => {
        const values = rows.flatMap((row) => (row[path] === undefined ? [] : [row[path]]));
        return values.length ? median(values) : undefined;
      });
      if (before || after) counters.push("| " + [key, path, fmt(before), fmt(after)].join(" | ") + " |");
    }
  }
  process.stdout.write([...lines, ...counters].join("\n") + "\n");
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) compare(process.argv.slice(2));
