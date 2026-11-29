import { expect, it } from "vitest";

import { cost, groups } from "./analysis.ts";
import { environment } from "./environment.ts";
import { Histogram } from "./histogram.ts";
import { startMetrics } from "./metrics.ts";
import { renderReport } from "./report.ts";
import type { RunResult, ResultFile } from "./result.ts";

function fixture(): ResultFile {
  const h = new Histogram();
  h.record(1);
  const sender = startMetrics().stop();
  sender.cpu.totalMs = 12;
  sender.allocatedBytes = 1000;
  const run: RunResult = {
    link: "worker",
    case: "body",
    variant: "package",
    suite: "smoke",
    seed: 1,
    repeat: 0,
    params: { windowBytes: 65536, warmupMs: 250, measureMs: 750, point: { axis: "payload", value: 16 } },
    startedAt: "fixture",
    sender,
    fetch: {
      requests: { started: 2, completed: 2, failed: 0 },
      completeMs: h.summary(),
      ttfbMs: h.summary(),
      goodput: { bytes: 32, bytesPerSec: 64, requestsPerSec: 4, measureMs: 500 },
      peer: { metrics: sender },
    },
    stats: {
      server: { bodyBytesSent: 32, framesSent: { "response-chunk": 2, ack: 0 } },
      client: { framesSent: { ack: 2 } },
    },
  };
  return { environment: environment(), runs: [run, { ...run, variant: "raw", stats: undefined }] };
}
it("counts worker process CPU once, isolates twice and protocol sends once", () => {
  const r = fixture().runs[0];
  expect(cost(r)).toMatchObject({
    cpuMsPerMessage: 6,
    allocatedBytesPerMessage: 1000,
    copiedPerByte: 1,
    copyBuffersPerMessage: 1,
    ackCount: 2,
    transportMessages: 4,
  });
  expect(cost({ ...r, link: "same-thread" }).allocatedBytesPerMessage).toBe(500);
  expect(cost({ ...r, link: "ws" }).cpuMsPerMessage).toBe(12);
});
it("renders paired overhead, CIs, stand-alone escaped SVG and stress failures", () => {
  const file = fixture();
  file.runs.push({ ...file.runs[0], stress: { pass: false, bounds: "test bound", measurements: { elapsedMs: 2200 } } });
  const { markdown, svg } = renderReport([{ name: "a<b.json", file }], ["example hotspot"]);
  expect(markdown).toContain("Δ sampled allocations/op");
  expect(markdown).toContain("4 [4, 4] CV —");
  expect(markdown).toContain("FAIL | test bound");
  expect(markdown).toContain("peak heapUsed MiB, sender / peer");
  expect(markdown).toContain("process peak RSS MiB");
  file.runs.at(-1)!.stress!.knownIssue = { reason: "Upstream cleanup", link: "docs/spec.md#known-limitations" };
  expect(renderReport([{ name: "results.json", file }]).markdown).toContain("FAIL (known upstream issue)");
  expect(markdown).toContain("example hotspot");
  expect(markdown).toContain("![payload sweep](payload.svg)");
  expect(svg["payload.svg"]).toContain("a&lt;b.json");
  expect(svg["payload.svg"]).not.toContain("NaN");
});
it("flags variable repeats and never turns a failed repeat into a passing comparison", () => {
  const file = fixture(),
    a = file.runs[0];
  file.runs = [a, { ...a, repeat: 1, fetch: { ...a.fetch!, goodput: { ...a.fetch!.goodput, requestsPerSec: 1000 } } }];
  expect(groups(file)[0].noisy).toBe(true);
  file.runs.push({ ...a, error: "peer died" });
  expect(groups(file)[0].invalid).toBe(true);
});
