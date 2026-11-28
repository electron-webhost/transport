import { describe, expect, it } from "vitest";

import { estimate, median, metrics, verdict, type Group } from "./analysis.ts";
import { Histogram } from "./histogram.ts";

function group(values: number[]): Group {
  return {
    key: "a",
    runs: [],
    invalid: false,
    noisy: false,
    metrics: Object.fromEntries(metrics.map((m) => [m, estimate(values)])),
  };
}
describe("repeat-level inference", () => {
  it("uses a deterministic percentile bootstrap of process medians and the sample CV", () => {
    expect(median([7, 1, 4, 2])).toBe(3);
    const result = estimate([1, 2, 3]);
    expect(result).toEqual({ n: 3, median: 2, ci: [1, 3], cv: 0.5 });
    expect(estimate([1, 2, 3])).toEqual(result);
    expect(estimate([0, 0, 0])).toEqual({ n: 3, median: 0, ci: [0, 0], cv: 0 });
    expect(estimate([])).toBeUndefined();
  });
  it("retains p99.9 independently of p99 and the maximum", () => {
    const h = new Histogram();
    for (let i = 0; i < 998; i++) h.record(1);
    h.record(10);
    h.record(100);
    expect(h.summary().p999Ms).toBe(h.percentile(0.999));
    expect(h.summary().p999Ms).toBeGreaterThan(h.summary().p99Ms);
    expect(h.summary().p999Ms).toBeLessThan(h.summary().maxMs);
  });
  it("requires disjoint intervals and a strict size threshold, and prioritizes regressions", () => {
    const base = group([100, 100, 100]),
      candidate = group([100, 100, 100]);
    candidate.metrics.rate = estimate([105, 105, 105]);
    expect(verdict(base, candidate)).toBe("unchanged");
    candidate.metrics.rate = estimate([110, 110, 110]);
    expect(verdict(base, candidate)).toBe("improved");
    candidate.metrics.p999 = estimate([110, 110, 110]);
    expect(verdict(base, candidate)).toBe("regressed");
    candidate.metrics.p999 = estimate([100, 110, 110]);
    candidate.metrics.rate = base.metrics.rate;
    expect(verdict(base, candidate)).toBe("unchanged"); // CIs touch at 100.
    expect(verdict(base, { ...candidate, noisy: true })).toBe("noisy");
    expect(verdict(base, group([100]))).toBe("noisy");
    expect(verdict(base, undefined)).toBe("noisy");
    expect(verdict(base, { ...candidate, invalid: true })).toBe("noisy");
  });
});
