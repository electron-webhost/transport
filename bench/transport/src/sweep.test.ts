import { expect, it } from "vitest";

import type { RunConfig } from "./config.ts";
import { axes, sweepPoint, sweepValues, type Axis } from "./sweep.ts";
import { findCase } from "./workload.ts";

const base = (axis: Axis): RunConfig => ({
  link: axes[axis].link,
  variant: "package",
  suite: "smoke",
  seed: 1,
  caseSpec: findCase(axes[axis].case),
  windowBytes: 1048576,
  warmupMs: 250,
  measureMs: 750,
  sendBudget: { bytes: 65536, ms: 1 },
  options: {},
});
it("includes zero, the full 64 MiB body, the configured busy budget and both credit modes", () => {
  expect(sweepValues("payload").at(0)).toBe(0);
  expect(sweepValues("payload").at(-1)).toBe(64 * 1048576);
  expect(sweepValues("concurrency", undefined, 11)).toEqual([1, 2, 4, 8, 11]);
  expect(sweepValues("credit")).toEqual([0, 1]);
  expect(() => sweepValues("hops", "4")).toThrow("Invalid values");
  expect(() => sweepValues("concurrency", "1,,2")).toThrow("Invalid values");
});
it("applies each coordinate to a fresh configuration", () => {
  const source = base("payload");
  expect(sweepPoint(source, "payload", 0).caseSpec.fetch?.bytes).toBe(0);
  expect(sweepPoint(base("window"), "payload", 0).caseSpec.stream?.frameBytes).toBe(0);
  expect(source.caseSpec.fetch?.bytes).toBe(262144);
  expect(sweepPoint(base("chunk"), "chunk", 4096).caseSpec.fetch?.chunkBytes).toBe(4096);
  expect(sweepPoint(base("concurrency"), "concurrency", 8).caseSpec.fetch?.concurrency).toBe(8);
  expect(sweepPoint(base("channels"), "channels", 2).channels).toBe(2);
  expect(sweepPoint(base("hops"), "hops", 3).relayHops).toBe(3);
  expect(sweepPoint(base("credit"), "credit", 1).options.socket?.credit).toEqual({ windowBytes: 1048576 });
  expect(sweepPoint(base("ack"), "ack", 0).options.socket?.ackCoalesce).toBe(false);
  expect(sweepPoint(base("ack"), "ack", 8192).options.socket?.ackCoalesce).toEqual({
    bytes: 8192,
    frames: 32,
    delayMs: 1,
  });
  expect(sweepPoint(base("window"), "window", 4096).windowBytes).toBe(4096);
  expect(() => sweepPoint(base("window"), "chunk", 1)).toThrow("requires a fetch case");
});
