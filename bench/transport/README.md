# @electron-webhost/bench-transport

Repeatable benchmarks for port-fetch and port-socket over same-thread ports, worker ports, loopback WebSocket and relay. Each run records environment, revision, runtime versions, CPU/OS, seed and parameters. Raw and package variants use matching workloads. Benchmark runs are separate from workspace unit tests; benchmark harness unit tests validate scheduling, histograms, consumers, counters and lifecycle behavior.

```bash
pnpm bench --suite smoke
pnpm bench --suite full --link worker --case terminal --variant package --repeat 5 --out results/terminal-worker.json
pnpm --filter @electron-webhost/bench-transport compare results/baseline.json results/candidate.json
```

Run commands from the repository root. The workspace builds both packages before a benchmark; workers and child processes import their published ESM entries. Relative output paths resolve under `bench/transport/`.

The smoke suite runs the terminal and 4 KiB JSON fetch cases across their supported links and variants, with 250 ms of warmup and 750 ms of measurement per run. The full suite uses every case, with 10 seconds of warmup and 60 seconds of measurement per repeat. Smoke defaults to one repeat and full to seven. Use `pnpm bench --help` for the available package options, WebSocket receiver type, credit/ACK batching and case filters. Disable DevTools, logging and profiling during formal measurement; profile in a separate run. WebSocket compression is disabled and links are plaintext loopback; TLS, real networks and compression are different experiments.

## Model

Fetch cases are closed-loop capacity/idle-RTT measurements at fixed concurrency. Stream cases use an open-loop intended schedule with seeded data and a cooperative send budget. They include terminal, bulk and slow-consumer/recovery/cancellation workloads. Same-thread results establish fixed-cost reference points, not a ranking of network transports.

Warmup, measurement and drain are distinct windows. Latency is measured from intended time and from actual send time to acknowledgement using one clock; RTT/2 is not measured one-way latency. Late frames and generatorLimited indicate a producer constrained by backpressure or event-loop work; interpret latency as at least that large. Outstanding tracked frames/RPCs at cancellation or unexpected closure become censored lower-bound samples instead of disappearing from percentiles.

## Metrics

Goodput measures actual consumption in the peer's measurement window, not send return, socket callbacks or drain completion. Slow-consumer cases use peer close reports when appropriate. Compare repeated medians by link/case/variant; interleave baseline/candidate runs. Smoke runs check connectivity and collect too few samples for a meaningful p99.

Backlog distinguishes in-flight bytes from end-to-end schedule lag. Use sender-clock clearedAfterMs for recovery, rather than only peer queue-empty timing. Slow consumers can constrain goodput to their rate while intended-time latency grows; inspect RPC latency and backlog alongside throughput.

CPU includes process and thread deltas divided by each measurement wall time. Worker peers share process counters; compare threadCpu for thread cost. Memory samples rss, heapUsed, external and arrayBuffers every 250ms; external includes arrayBuffers, so do not add them. Worker rss is process-wide. Baseline includes warmup allocations. GC and event-loop delay are measured with perf_hooks.

Cancellation measures local completion using one clock, not remote cleanup. Unexpected closure stops producers immediately and records code/reason/error/phase/time rather than waiting on closed barriers. The peer releases held work and reports consumption, drops and memory through a side channel after delayed forced GC. run-one waits at most 15 seconds for that report; cancellation release metrics distinguish never-delivered and peer-dropped work. Cross-process close timing uses wall clocks and is labeled accordingly.

Node Request/AbortSignal lifetimes and V8 heap policy can create large temporary old-generation growth without proving a leak. Compare equal durations/rates and inspect GC plus post-collection retained memory. Heap limits do not bound rss. Never compare files with different measurement, scheduling, flow-control or counter semantics as though they measured the same workload; regenerate a baseline after changing those definitions.

## Implementation

`cli.ts` creates the run matrix and fresh processes; `run-one.ts` executes one run. `workload.ts`, `scheduler.ts` and `histogram.ts` define seeded loads, intended/send/completion timing and distributions. `metrics.ts` samples resource use. `consumer.ts`, `producer.ts`, `peer.ts` and `backlog.ts` implement bounded consumption and reports. `fetch.ts` covers request/response workloads; `endpoint.ts` wraps raw transports and the package’s `PortSocket` interface; `links/` contains concrete links. `stats.ts` reduces counters by window and `compare.ts` compares saved results.

## Repeats and comparisons

A repeat is a fresh sender process and fresh peers. The CLI walks the complete matrix before the next repeat. Every process receives the same seed. The JSON retains the individual runs, effective workload, options, budget and timings. Its `summary` groups link, case, variant and sweep coordinate. Within one file all other parameters for that group are fixed.

The five comparison metrics are consumed operations/s, consumed B/s, and completion p50, p99 and p99.9 in milliseconds. An operation is a forward data frame or a completed fetch. For streams the latency clock starts at the intended send time, and for fetch it ends after reading the body or completing the requested cancellation. Each repeat contributes **one** throughput or one histogram percentile. Individual latencies from different processes are never pooled.

For each metric we report the median, a two-sided percentile bootstrap CI over independent repeats (2,000 resamples of N values, fixed xorshift seed, nearest-rank 2.5% and 97.5% endpoints), and sample standard deviation divided by the arithmetic mean (CV). A single value gives a degenerate interval and an unavailable CV. All-zero samples with N ≥ 2 have zero CV. These intervals describe run-to-run variation. A short run can have very few tail samples. Inspect `samples`, censoring and the counts alongside any tail estimate.

```bash
pnpm bench compare results/baseline.json results/candidate.json
```

- A case is **noisy** if either side is missing, failed, unexpectedly closed, missing a metric, has fewer than three observations per metric, or any primary metric has CV >10%. Differences in workload, seed, duration, send budget, profiling mode or sweep coordinate also prevent a verdict. Package options may intentionally differ for an option A/B.
- For a usable pair, the intervals must be strictly disjoint and the absolute median change must exceed 5% of the absolute baseline median. Touching intervals and exactly 5% do not qualify. At a zero baseline the absolute threshold is zero, and the disjoint-interval rule still applies.
- Any qualifying deterioration yields **regressed**. Otherwise any qualifying improvement yields **improved**. All other usable pairs are **unchanged**. Higher throughput and lower latency are favorable. The counter and resource breakdowns are diagnostic.
- Compare one platform and Node/V8 build at a time. Keep both commits, package resolutions and dirty flags with the files. A threshold crossing on a shared runner merits a dedicated-machine repeat.

## Raw baselines and costs

Raw fetch multiplexes request/reply IDs on the same type of MessagePort with the same handler, Request construction, concurrency and response reader. Buffered JSON rides in the raw reply as a transferred ArrayBuffer. Streaming uses Node's transferable ReadableStreams for native pull backpressure and cancellation. The streaming comparison includes the cost of those native streams. The package credit window has no equivalent tuning knob on a transferred stream. A raw relay forwards messages directly at each hop and relies on the existing end-to-end raw credit loop. Each package hop uses `relay()`. Overhead deltas are differences between complete variants with matching workloads.

The result includes sender/peer process user and system CPU, thread CPU when available, event-loop utilization, delay p50/p99/max, observed GC counts and pause duration by kind, and memory baselines and peaks. Normalized CPU uses consumed forward payload and operations, including for bidirectional workloads. The end-to-end total counts a shared process once and adds the separate loopback server on WS and relay. Same-thread measurements overlap on one event loop.

Port-fetch's `bodyBytesSent` counts posted exact-size copies and sent chunk frames count their backing buffers (one per posted chunk in `BodyPump`). This excludes clones inside Node and copies abandoned before posting. Protocol totals count outgoing frames and ACKs across the measured components and include control/reverse traffic. Raw socket totals include the harness's credit messages. Native transferable streams hide their internal message traffic. Unavailable counters and ratios with a zero denominator are blank. The fetch server's measurement barriers can contribute a small amount of control traffic at the boundaries.

The overhead table includes extra CPU ms/MiB, V8 allocated B/op on runtimes exposing cumulative allocated bytes, and extra sampled JS allocations/op. Full performance runs collect the allocation counts by default. Add `--allocation-count` to smoke to collect them. Each timed repeat has a **separate companion process** with the same workload and warmup and a 100 ms measurement target. Its local inspector samples allocations at a 1-byte interval, including collected objects, on each distinct isolate. The count is divided by completed operations in that diagnostic run. This is an estimate including harness work. Its heavy sampling changes throughput and queueing, especially for open-loop cases. Inspect `allocations.messages` before interpreting it. Companion timing never enters the performance statistics.

## Profiles

```bash
pnpm bench --case fetch-stream-256k --link worker --variant package --profile cpu --out results/profiles/cpu.json
pnpm bench --case fetch-stream-256k --link worker --variant package --profile heap --out results/profiles/heap.json
```

Each repeat writes a file per participating isolate alongside the JSON. The main isolate includes in-process relay work. A worker or a separate WebSocket server records its own profile and flushes it before teardown. CPU samples and their time deltas give the ten largest leaf self-times per profile, including idle and GC. Heap profiles sample at 32 KiB and request inclusion of collected objects. Profiles cover setup, warmup, measurement and teardown up to the profile stop on that isolate. Use separate output names for profiled and timed runs.

## One-parameter sweeps

```bash
pnpm bench sweep --axis payload --suite full --repeat 7 --out results/formal/size.json
pnpm bench sweep --axis concurrency --values 1,4,16 --repeat 5 --out results/formal/concurrency.json
pnpm bench sweep --axis window --values 65536,262144,1048576 --repeat 5 --out results/formal/window.json
pnpm bench sweep --axis ack --values 0,8192,32768 --repeat 5 --out results/formal/ack.json
```

Each point goes through the same case runner, in a fresh process for each variant and repeat. The result JSON contains all measurements and the sibling CSV has one row per point, variant and primary metric with its interval and CV. Use `--values` to supply a shorter grid.

| Axis          | Default workload and range                                                                                                                                                                                                            |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `payload`     | Worker streaming response, 0 B and logarithmic sizes from 1 B to 64 MiB. Chunk size fixed. Choose a socket case such as `--case bulk-64k` to vary frame payload instead. Socket frames add a sequence header.                         |
| `concurrency` | Worker JSON fetch, 1 through the configured concurrent-request budget (256 by default).                                                                                                                                               |
| `window`      | Worker 64 KiB bulk frames, 64 KiB to 4 MiB window.                                                                                                                                                                                    |
| `ack`         | Worker 256 B frames, off or 1–128 KiB, 1 ms timer. The 8192 B point uses the 32-frame shipping default; other enabled points use 65,536 frames to isolate the byte trigger. A streaming fetch case can also sweep its byte threshold. |
| `chunk`       | Worker streaming body, 256 B through 256 KiB per source chunk, constant total body.                                                                                                                                                   |
| `channels`    | 1–64 simultaneously active same-thread MessageChannels, one fetch lane per channel by default. Shared clocks, process and two logical sides.                                                                                          |
| `hops`        | 1–3 forwarding relays before the same WS server. Each relay adds one MessageChannel to the final loopback WS transport.                                                                                                               |
| `credit`      | Loopback WebSocket, 0 for plain and 1 for negotiated credit, same bulk case.                                                                                                                                                          |

ACK and credit default to package only. The remaining axes default to both variants. Use `--case`, `--link` and `--variant` for supported combinations.

## Stress and limits

```bash
pnpm bench stress --case knee,firehose,worker-death --out results/limits.json
pnpm bench --suite stress --out results/short-limits.json
pnpm bench stress --suite full --out results/formal/limits.json
```

Each probe runs in its own process, reports its bounds, measurements and pass/fail, and sets a failing exit status on a violation or timeout except for a documented known-issue bound. A supervisor deadline also covers setup and teardown. Capacity probes stop at explicit resource budgets so a cap hit is a measured lower bound on capacity.

| Case           | Assertion and stopping rule                                                                                                                                                                                                                                                                                                                            |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `fetch-churn`  | Worker c8 with 4 KiB JSON responses. After 1 s warm-up, sample for 15/60 s without forced GC. RSS growth above 384 MiB or either heapUsed growth above 256 MiB reports FAIL with the [known upstream issue](../../docs/spec.md#known-limitations).                                                                                                     |
| `knee`         | Double concurrent fetches up to budget + 1. Record first batch with `PortBusyError` or completion p99 above 100 ms. Accepted requests settle, active requests return to zero.                                                                                                                                                                          |
| `channels`     | Keep additional independent, open MessagePort sockets until +96 MiB RSS, 10 s, or the 128/4,096 smoke/full cap. Each opens within 2 s and teardown observes closure within 2 s. Fail above +128 MiB RSS.                                                                                                                                               |
| `bodies`       | Keep unread 64 MiB streams open to the same RSS/time stop, admission refusal, or cap (64/1,024, limited by budget + 1). Cancel every body within 2 s and check zero active requests and RSS growth below 128 MiB.                                                                                                                                      |
| `firehose`     | Feed a 2 MiB/s FIFO from a saturated sender. Require positive goodput, a clean drain, and a nonempty queue within the frame bound below. Sample both isolates every 200 ms. Check the peak settled backing-store growth on each isolate against the encoded frame bound and heap growth against window + 4 MiB, with at least two samples per isolate. |
| `storm`        | Deliver 8,192/262,144 actual 1-byte messages without sequence headers and confirm the exact count within 2 s of the barrier.                                                                                                                                                                                                                           |
| `body-64m`     | Read one streamed response to EOF, count exactly 67,108,864 bytes, check zero active requests.                                                                                                                                                                                                                                                         |
| `worker-death` | Fill the fetch request budget (32 by default for this probe), half with pending body reads and the rest waiting for headers. Terminate the worker. Every pending operation must reject with `PortClosedError` within 2 s and active requests must reach zero.                                                                                          |
| `socket-death` | Fill the negotiated WS credit window against a stalled receiver with 32 drain waiters. Destroy the peer socket with `ws.terminate()`. All waiters must stay pending until the drop and resolve on abnormal closure (1006) within 2 s, as specified by `whenDrained()`.                                                                                 |
| `relay-stall`  | Stop consumer progress for half the measurement window. Require a bounded nonempty receiver queue, exactly one observed stall, resumed consumption, and confirmation of every submitted frame at the drain barrier.                                                                                                                                    |

Both death probes also check post-collection sender heap within +4 MiB and ArrayBuffers within +1 MiB of baseline. The limits allow runtime bookkeeping and exclude process-wide RSS allocator caching.

### Firehose retention

“ACK follows completion of every message handler, including promises, carrying slow-consumer pressure upstream.” A port's outstanding bytes therefore cover frames in transit and frames queued in the consumer until their handlers complete. The port relies on the sender cooperating with the window. [Port backpressure contract](../../packages/port-socket/README.md#backpressure) · [Port receive limits](../../packages/port-socket/README.md#credit-negotiation-and-port-limitations)

For payload `P`, the benchmark sends whole frames of size `F = P + 8`. Its single producer admits a frame if it fits the admission window `W`. Otherwise it waits until outstanding bytes reach the socket's low-water mark `L` or below, then sends one frame. The maximum number of outstanding data frames is `N = max(floor(W/F), floor(L/F) + 1)`. The continuous FIFO payload bound is `N × P`. The per-isolate limit on sampled backing-store growth above the warm baseline is `N × F`. With 64 KiB payloads, a 1 MiB window and 512 KiB low water, these limits are 15 frames, 983,040 B payload and 983,160 B including headers. [Sender admission](src/producer.ts) · [Drain semantics](../../packages/port-socket/src/flow-control.ts)

The first synchronous major GC can leave dead ArrayBuffer backing stores on V8's concurrent sweeper. Each isolate records that immediate allocator reading for diagnosis, then runs a second synchronous major GC on the same JavaScript turn to finish the preceding sweep. No workload callback runs between readings. The assertion uses the settled reading and takes its baseline the same way after warmup. The queue high-water mark is tracked on every enqueue. [V8 ArrayBuffer sweeper](https://github.com/v8/v8/blob/main/src/heap/array-buffer-sweeper.cc)

On Node 26.13.1 the immediate receiver peaks in three 60 s runs were 1,441,968, 1,310,880 and 1,376,424 B. All three settled at 983,160 B and drained 1,928/1,928 frames. A separate peer snapshot taken at 1,441,968 B showed exactly 15 live frame stores, all retained through `RateConsumer.#queue → entry.item → Uint8Array → ArrayBuffer`. The socket reported 15 held frames awaiting handler completion. The two histogram stores (18,404 B each) were also present at baseline. In a separate control at 1,376,424 B, blocking the peer JS thread for 10 ms after the first GC let the allocator count fall by exactly six frames (393,264 B) without another GC or a queue change. Disabling concurrent ArrayBuffer sweeping gave a first-GC peak of 983,160 B. Smoke uses the same frame and window, with 250 ms warmup and 750 ms measurement (5 samples here). Full uses 10 s and 60 s (300 samples). At 2 MiB/s about 6.4 frames are consumed per 200 ms interval, so the long run has many more opportunities to sample a full queue while recent frees are still pending.

To capture the receiver, set an absolute output directory. Each worker writes its baseline, replaces the peak snapshot on each new high after the first GC, and records the matching queue, socket gauges and allocator readings in `peer-<pid>-peak.json`. Snapshotting pauses the worker. Use separate runs for timings.

```bash
BENCH_FIREHOSE_SNAPSHOT_DIR="$PWD/bench/transport/results/firehose-capture" \
  pnpm bench stress --suite full --case firehose --out results/firehose-capture/run.json
cd bench/transport
for snapshot in results/firehose-capture/*.heapsnapshot; do
  node src/heap-retainers.ts "$snapshot" 65544 18404
done
```

The offline reader lists backing stores by size and traces incoming strong edges for the requested sizes. Compare the baseline and peak counts. Indexed edges through V8's elements array are a second path through the same FIFO.

## Formal runs and report

Use a dedicated machine on AC power. Pin Node, dependencies, CPU power policy and configuration across revisions. Close other CPU, disk and network workloads. Install dependencies from the lockfile and build once. Record both checkouts and repeat the same commands with the same seed, alternating baseline and candidate to reduce thermal drift. Collect seven or more full-duration repeats. Recheck noisy cases and inspect the sample counts before interpreting p99.9.

```bash
pnpm bench --suite full --case fetch-stream-256k,bulk-64k --link worker --repeat 7 --out results/formal/paired.json
pnpm bench report results/formal
```

The offline renderer reads result JSON and CPU summaries recursively and writes `report.md` and standalone SVGs in the input directory. Put the raw and package variants in the same paired result. Use one report directory per host and experiment. Read the environment and repeat quality first, then the overhead, protocol and resource tables. Inspect intended-time latency alongside actual-send histograms and backlog. The charts show throughput versus payload, latency percentiles versus concurrency, and CPU per MiB versus window when those sweeps are present.

The findings give workload-specific starting settings. Among settings with at least three repeats and throughput CV ≤10%, the capacity recommendation uses the smallest window within 5% of peak median throughput. The ACK recommendation applies the same throughput filter, then takes the smallest threshold within 5% of the lowest ACKs per payload byte. Zero means off. The report gives the observed p99 and case noise separately so a throughput-based recommendation can be checked against a latency SLO.

The environment records CPU model, logical and available cores, reported MHz, scaling governor and power source where readable, load averages, Node/V8, OS and git revision/dirty flag. A one-minute load above 75% of available cores or detectable battery operation produces a warning. Windows does not expose Unix load averages. The weekly and dispatchable `perf.yml` workflow archives results and the report for each OS. Shared-runner measurements are indicative.
