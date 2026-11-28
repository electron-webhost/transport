import { describe, expect, it } from "vitest";

import { firehoseLimits } from "./stress.ts";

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
