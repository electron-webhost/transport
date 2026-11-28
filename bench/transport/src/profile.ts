import { writeFileSync } from "node:fs";
import { Session } from "node:inspector/promises";

import type { RunConfig } from "./config.ts";

export async function startProfile(config: RunConfig, role: string) {
  const spec = config.profile;
  if (!spec) return undefined;
  const session = new Session();
  session.connect();
  if (spec.kind === "cpu") {
    await session.post("Profiler.enable");
    await session.post("Profiler.start");
  } else {
    await session.post("HeapProfiler.startSampling", {
      samplingInterval: 32768,
      includeObjectsCollectedByMajorGC: true,
      includeObjectsCollectedByMinorGC: true,
    });
  }
  return async () => {
    const path = spec.prefix + "-" + role;
    try {
      if (spec.kind === "heap") {
        const { profile } = await session.post("HeapProfiler.stopSampling");
        writeFileSync(path + ".heapprofile", JSON.stringify(profile));
      } else {
        const { profile } = await session.post("Profiler.stop");
        writeFileSync(path + ".cpuprofile", JSON.stringify(profile));
        const nodes = new Map(profile.nodes.map((node) => [node.id, node.callFrame]));
        const times = new Map<string, number>();
        profile.samples?.forEach((id, i) => {
          const frame = nodes.get(id);
          if (!frame) return;
          const name = (frame.functionName || "(anonymous)") + " " + frame.url + "#" + (frame.lineNumber + 1);
          times.set(name, (times.get(name) ?? 0) + (profile.timeDeltas?.[i] ?? 0) / 1000);
        });
        const hotspots = [...times]
          .toSorted((a, b) => b[1] - a[1])
          .slice(0, 10)
          .map(([frame, selfMs]) => ({ frame, selfMs }));
        writeFileSync(path + ".hotspots.json", JSON.stringify({ role, hotspots }, null, 2));
      }
    } finally {
      session.disconnect();
    }
  };
}
