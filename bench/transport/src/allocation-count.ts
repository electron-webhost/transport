// The local inspector dispatches these commands on this isolate before post returns. Use a
// separate, short run: sampling nearly every allocation would distort the timed workload.
import { Session } from "node:inspector";

import type { RunResult } from "./result.ts";

export function startAllocationCount() {
  const session = new Session();
  session.connect();
  session.post("HeapProfiler.startSampling", {
    samplingInterval: 1,
    includeObjectsCollectedByMajorGC: true,
    includeObjectsCollectedByMinorGC: true,
  });
  return () => {
    let count: number | undefined;
    let failure: Error | null = null;
    try {
      session.post("HeapProfiler.stopSampling", (error, result) => {
        failure = error;
        const samples: unknown = result?.profile && Reflect.get(result.profile, "samples");
        if (Array.isArray(samples)) count = samples.length;
      });
      if (failure) throw failure;
      if (count === undefined) throw new Error("local inspector returned no allocation samples");
      return count;
    } finally {
      session.disconnect();
    }
  };
}
export function allocationResult(run: RunResult) {
  const peer = run.stream?.peer.metrics ?? run.fetch?.peer.metrics;
  const sender = run.sender?.allocationSamples;
  const messages = run.fetch?.requests.completed ?? run.stream?.goodput.messages ?? 0;
  if (
    run.error ||
    run.stream?.closed ||
    run.fetch?.requests.failed ||
    sender === undefined ||
    (run.link !== "same-thread" && peer?.allocationSamples === undefined) ||
    !messages
  )
    throw new Error(run.error ?? "allocation repeat did not complete a measured workload");
  const peerSamples = run.link === "same-thread" ? 0 : peer!.allocationSamples!;
  return {
    measureMs: run.params.measureMs,
    senderSamples: sender,
    peerSamples,
    messages,
    perMessage: (sender + peerSamples) / messages,
  };
}
