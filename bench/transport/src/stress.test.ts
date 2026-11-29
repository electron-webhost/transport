import { describe, expect, it } from "vitest";

import { startMetrics } from "./metrics.ts";
import { churnResult, firehoseLimits } from "./stress.ts";

describe("firehose frame bounds", () => {
  it("counts the header in credit and backing stores, and only payload in the FIFO", () => {
    expect(firehoseLimits(65_536, 1_048_576, 524_288)).toEqual({
      frames: 15,
      queueBytes: 983_040,
      bufferBytes: 983_160,
    });
  });

  it("allows one whole frame after draining to low water", () => {
    expect(firehoseLimits(56, 100, 90)).toEqual({ frames: 2, queueBytes: 112, bufferBytes: 128 });
    expect(firehoseLimits(56, 30, 15)).toEqual({ frames: 1, queueBytes: 56, bufferBytes: 64 });
  });
});

it("gates fetch churn on shared RSS once and the growth of each isolate", () => {
  const main = startMetrics().stop(),
    worker = structuredClone(main);
  const MiB = 1048576;
  main.memory.samples = worker.memory.samples = 2;
  main.memory.peak.rss = main.memory.baseline.rss + 384 * MiB;
  worker.memory.peak.rss = main.memory.peak.rss + MiB;
  worker.memory.peak.heapUsed = worker.memory.baseline.heapUsed + 256 * MiB;
  expect(churnResult(main, worker, 8).pass).toBe(true);
  worker.memory.peak.heapUsed++;
  expect(churnResult(main, worker, 8)).toMatchObject({
    pass: false,
    knownIssue: { link: expect.stringContaining("nodejs/undici/issues/6273") },
  });
  worker.memory.peak.heapUsed--;
  main.memory.peak.rss++;
  expect(churnResult(main, worker, 8).pass).toBe(false);
  expect(() => churnResult(main, worker, 0)).toThrow("Incomplete");
});
