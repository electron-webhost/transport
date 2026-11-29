import { cancelRelease } from "./backlog.ts";
import { runFetchClient } from "./fetch.ts";
import { expect, isPeerCloseReport, isRunConfig, parseJson } from "./guards.ts";
import { setupLink } from "./links/index.ts";
import { type ProcessMetrics, startMetrics } from "./metrics.ts";
import { rates, runProducer, type StreamResult } from "./producer.ts";
import { startProfile } from "./profile.ts";
import type { RunResult } from "./result.ts";
import { sleep } from "./scheduler.ts";
import { type StatsTree, statsWindow } from "./stats.ts";
import { churnResult, firehoseLimits, stressBounds, probe } from "./stress.ts";

// One run in a fresh process: `node src/run-one.ts <config json> <repeat>`; prints `RESULT {json}`.
const config = expect(parseJson(process.argv[2] ?? "{}"), isRunConfig, "run config");
const repeat = Number(process.argv[3] ?? 0);

async function main(): Promise<RunResult> {
  const packages = {
    socket: import.meta.resolve("@electron-webhost/port-socket"),
    portFetch: import.meta.resolve("@electron-webhost/port-fetch"),
  };
  const startedAt = new Date().toISOString();
  const finish = await startProfile(config, "main");
  const links = [];
  for (let i = 0; i < (config.channels ?? 1); i++) links.push(await setupLink(config.link, config));
  const link = links[0];
  const base = {
    link: config.link,
    case: config.caseSpec.name,
    variant: config.variant,
    suite: config.suite,
    seed: config.seed,
    repeat,
    params: {
      point: config.point,
      profile: config.profile?.kind,
      workload: config.caseSpec,
      windowBytes: config.windowBytes,
      warmupMs: config.warmupMs,
      measureMs: config.measureMs,
      sendBudget: config.sendBudget,
      wsReceiver: config.wsReceiver,
    },
    options: config.options,
    packages,
    startedAt,
  };
  // Sender metrics cover the measure window only, the same one as goodput and the counters.
  let window: { stop(): ProcessMetrics } | undefined;
  let sender: ProcessMetrics | undefined;
  const senderMetrics = () => {
    if (!sender) throw new Error("the measure window never ended");
    return sender;
  };
  try {
    if (config.stress && !["fetch-churn", "firehose", "relay-stall"].includes(config.caseSpec.name)) {
      const sampling = startMetrics();
      const stress = await probe(config, link);
      return { ...base, stress, sender: sampling.stop() };
    }
    if (config.caseSpec.fetch) {
      if (!link.port) throw new Error("the link has no port for port-fetch");
      const fetch = await runFetchClient(
        links.map((l) => l.port!),
        config,
        {
          measureStart: () => (window = startMetrics(250, config.countAllocations)),
          measureEnd: () => (sender = window?.stop()),
        },
      );
      const stats = collect({ client: fetch.transport, server: fetch.peer.transport });
      const measured = senderMetrics();
      if (
        config.stress &&
        (fetch.requests.failed || fetch.goodput.bytes !== fetch.requests.completed * config.caseSpec.fetch.bytes)
      )
        throw new Error("fetch-churn did not complete the expected response bodies");
      const stress = config.stress ? churnResult(measured, fetch.peer.metrics!, fetch.requests.completed) : undefined;
      return { ...base, fetch, sender: measured, stats, stress };
    }
    if (!link.endpoint) throw new Error("the link has no stream endpoint");
    const endpoint = link.endpoint;
    const local = statsWindow(() => collect({ sender: endpoint.stats?.(), ...link.stats?.() }));
    let localStats: StatsTree | undefined;
    const stream = await runProducer(endpoint, config, {
      measureStart: () => {
        local.start();
        window = startMetrics(250, config.countAllocations);
      },
      measureEnd: () => {
        sender = window?.stop();
        localStats = local.stop();
      },
    });
    if ((stream.cancel || stream.closed) && link.peerClose) await addPeerClose(stream, link.peerClose);
    const stats = collect({ ...localStats, peer: stream.peer.transport });
    let stress;
    if (config.stress) {
      const peak = stream.peer.consumer?.maxQueuedBytes ?? stream.peer.peakPausedPayloadBytes ?? -1;
      const frame = config.caseSpec.stream!.frameBytes;
      const stalled = config.caseSpec.name === "relay-stall";
      const socket = config.options.socket;
      const lowWater = socket?.lowWaterBytes ?? Math.floor((socket?.windowBytes ?? config.windowBytes) / 2);
      const limits = firehoseLimits(frame, config.windowBytes, lowWater);
      const bound = stalled ? config.windowBytes + frame : limits.queueBytes;
      const pauseMs = stream.peer.pausedMs;
      const drainedFrames = stream.drain?.messages;
      const sentFrames = stream.stream?.sent;
      const resumed = stream.peer.pauses === 1 && pauseMs >= config.measureMs / 2 - 2 && drainedFrames === sentFrames;
      const senderRetained = stream.retainedBuffers,
        peerRetained = stream.peer.retainedBuffers;
      const buffersBound = limits.bufferBytes;
      const heapBound = config.windowBytes + 4 * 1048576;
      const withinBound = (m: typeof senderRetained) =>
        m !== undefined && m.samples >= 2 && m.peakBufferDelta <= buffersBound && m.peakHeapDelta <= heapBound;
      stress = {
        pass:
          !stream.closed &&
          peak > 0 &&
          peak <= bound &&
          drainedFrames === sentFrames &&
          stream.goodput.bytes > 0 &&
          (stalled ? resumed : withinBound(senderRetained) && withinBound(peerRetained)),
        bounds: stalled ? stressBounds["relay-stall"] : stressBounds.firehose,
        measurements: {
          ...(stalled
            ? {}
            : {
                maxFrames: limits.frames,
                lowWaterBytes: lowWater,
                buffersBound,
                peerImmediateBufferGrowth: peerRetained?.peakImmediateBufferDelta ?? "n/a",
                senderImmediateBufferGrowth: senderRetained?.peakImmediateBufferDelta ?? "n/a",
              }),
          heapBound,
          senderHeapGrowth: senderRetained?.peakHeapDelta ?? "n/a",
          peerHeapGrowth: peerRetained?.peakHeapDelta ?? "n/a",
          senderBufferGrowth: senderRetained?.peakBufferDelta ?? "n/a",
          peerBufferGrowth: peerRetained?.peakBufferDelta ?? "n/a",
          peakPayloadBytes: peak,
          bound,
          bytes: stream.goodput.bytes,
          pauseMs,
          drainedFrames: drainedFrames ?? 0,
          sentFrames: sentFrames ?? 0,
        },
      };
    }
    return { ...base, stream, stress, sender: senderMetrics(), stats };
  } finally {
    try {
      await Promise.all(links.map((l) => l.teardown()));
    } finally {
      await finish?.();
    }
  }
}

/**
 * After a cancel or a close the endpoint cannot carry the peer's stats: wait (up to 15 s: a peer
 * still working through its backlog sees the close late) for its close report over the link's side
 * channel, take its window stats when it has one, and derive what happened to the backlog.
 */
async function addPeerClose(stream: StreamResult, pending: Promise<unknown>): Promise<void> {
  const report = await Promise.race([pending, sleep(15_000).then(() => undefined)]);
  if (report === undefined) return;
  const peerClose = expect(report, isPeerCloseReport, "peer close report");
  stream.peerClose = peerClose;
  const window = peerClose.stats.window;
  if (window) {
    stream.peer = peerClose.stats;
    stream.goodput = rates(window.bytes, window.messages, window.ms);
  }
  const { cancel } = stream;
  if (cancel?.atEpochMs !== undefined && cancel.consumedBeforeCancel !== undefined) {
    stream.release = cancelRelease(
      {
        atEpochMs: cancel.atEpochMs,
        framesBeforeCancel: cancel.framesBeforeCancel,
        consumedBeforeCancel: cancel.consumedBeforeCancel,
      },
      peerClose,
      config.caseSpec.ackEvery === 1,
    );
  }
}

/** Drops absent components; `undefined` when none has counters (raw variant, old package build). */
function collect(parts: Record<string, StatsTree | number | undefined>): Record<string, StatsTree> | undefined {
  const out: Record<string, StatsTree> = {};
  for (const [key, value] of Object.entries(parts)) {
    if (value !== undefined && typeof value === "object") out[key] = value;
  }
  return Object.keys(out).length > 0 ? out : undefined;
}

main()
  .then((result) => {
    return process.stdout.write(`RESULT ${JSON.stringify(result)}\n`, () => process.exit(0));
  })
  .catch((err: unknown) => {
    process.stdout.write(
      `RESULT ${JSON.stringify({ link: config.link, variant: config.variant, case: config.caseSpec.name, repeat, error: err instanceof Error ? (err.stack ?? err.message) : String(err) })}\n`,
      () => process.exit(1),
    );
  });
