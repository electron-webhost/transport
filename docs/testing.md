# Soak test

Run `pnpm test:soak` from the workspace root. The script builds both public packages and runs a native TypeScript Node controller with `--expose-gc`. Each suite has a persistent worker isolate. The suites run sequentially and are outside Vitest discovery.

| Control                                           | Meaning                                                                                                                                                  |
| ------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--project port-fetch` or `--project port-socket` | Run one package. The default runs both.                                                                                                                  |
| `SOAK_DURATION`                                   | Target load time **per package** after warm-up, default `10m`. Durations such as `90s`, `10m` and `1h` must resolve to 1 through 2³⁰ whole milliseconds. |
| `SOAK_SEED`                                       | Any nonempty string. The controller generates and prints a seed when omitted or empty.                                                                   |
| `SOAK_REPORT`                                     | Optional JSON file, including results on failure. Relative paths resolve from the repository root.                                                       |
| `--ports-only`                                    | Restrict the socket suite to same-thread and worker ports. Its WebSocket and relay cases require loopback TCP. The fetch suite uses ports throughout.    |
| `SOAK_FAULT=listener`                             | Leave one extra message listener on the first client port. The teardown listener comparison must fail.                                                   |

Replay from the repository root with the same seed, duration, package and link selection. For example, in a POSIX shell:

```sh
SOAK_SEED=nightly-42 SOAK_DURATION=90s SOAK_REPORT=dist/soak/fetch.json pnpm test:soak --project port-fetch
SOAK_SEED=listener-check SOAK_DURATION=1s SOAK_FAULT=listener pnpm test:soak --project port-fetch
```

The second command should exit nonzero with a listener-count diff. In PowerShell, set each variable with `$env:SOAK_SEED = 'nightly-42'` and clear it after the run. CI runs each package on Linux, macOS and Windows weekly and on manual dispatch. The default duration is 30 minutes per matrix job, and each job uploads its JSON report.

The soak runs real transports, so the OS decides how events interleave. `packages/port-socket/src/simulation.test.ts` covers the interleavings themselves: sockets and relay over fake transports, with every delivery, timer, handler and close ordered by one seed that replays exactly. `pnpm test` runs a fixed set of seeds and the weekly workflow explores fresh ones.

## Schedule and operation mix

The controller seeds Mulberry32 from SHA-256 of the seed and project name. It draws a whole wave (lane count, links, operations, payloads and intended interruptions) before opening its lanes. Each wave starts its operations concurrently and joins them before admitting the next wave. Resource and outcome checkpoints follow every eight waves and the final wave. The operation budget is fixed by duration, so a slow host finishes the same inputs. The JSON load summary contains a SHA-256 digest of the planned waves for replay comparison. Completion order and OS scheduling may vary.

After warm-up, fetch targets 12 operations per second and socket targets 16. The reported rate divides the **completed load operations** by elapsed load time, including pacing and checkpoints. Warm-up and worker startup/shutdown are excluded. A rejected request counts as one operation, as does a socket session, irrespective of its frame count.

**Fetch** runs 1–4 concurrent requests on a single client/server pair. Each wave draws its leading operation with the weights below. Ordinary siblings draw from the non-timeout, non-disconnect, non-busy entries in proportion to their weights. Timeout waves share the corresponding timeout configuration with short GETs. A busy wave fills all four slots with mixed requests, then attempts a fifth before yielding. Warm-up covers empty and 3 MiB responses, streamed uploads, both topologies and both ACK settings. SSE streams emit 32 events at 40 ms intervals.

Ordinary waves can reuse a pair across wave boundaries. On a seeded disconnect, the controller waits for the selected requests to enter the handler or receive body data, then closes the physical port while those requests are pending. A wave of three or more also completes a GET before the cut. Each interrupted request must see `PortClosedError` at its planned stage, while that completed GET keeps its success outcome. The next wave gets a new connection. When a wave includes both slow and aborting requests, the abort waits for an individual slow body to fill its window, and the slow reader waits until the sibling's cancellation has propagated.

| Operations                                                            | Weights in order |
| --------------------------------------------------------------------- | ---------------- |
| GET, streaming POST, slow read, SSE stream                            | 25, 17, 10, 6    |
| Four simultaneous requests plus one over budget                       | 8                |
| Abort before headers, mid-body, after completion, reader cancellation | 4, 5, 4, 5       |
| Response dropped mid-body, ended by garbage collection                | 2                |
| Handler throws, response pull throws, response stream errors          | 3, 3, 2          |
| Headers, idle and total timeout, disconnect while serving             | 2, 2, 2, 2       |

**Socket** runs 1–16 socket sessions concurrently on a shared topology per wave. Each session draws its own operation and frame plan. On same-thread and worker links, a test adapter addresses the independent socket protocols by lane ID over one physical `MessageChannel`. WebSocket sessions have independent connections to the same loopback server. Relay sessions share that server and the underlying port link. A wave containing a heartbeat timeout uses a port topology.

For mixed stalled/peer-close waves on a port, the controller starts a real `whenDrained()` wait before letting the sibling initiate close. It checks that this drain is still pending after the sibling closes, then releases the held handler. One in sixteen eligible multi-lane port waves instead drops the underlying link. Those waves hold a frame outstanding on each affected socket and require close code 1006 on both ends. One sibling finishes with its planned application close code before the cut. Warm-up guarantees both interleavings.

| Operations                                                                  | Weights in order |
| --------------------------------------------------------------------------- | ---------------- |
| Drain-aware producer, delayed listener, gated listener, aggressive producer | 32, 16, 10, 12   |
| Throwing listener, local close in flight, peer close in flight              | 8, 8, 9          |
| Port heartbeat timeout (peer suppresses pong)                               | 5                |

Aggressive producers may send above low water and stop when outstanding bytes reach the 32 KiB window. The next complete frame can cross the window. The stalled-handler phase releases an explicit gate after observing delivery with zero consumed bytes.

## Observations

- **Integrity and order.** Both fetch consumers hash the complete body against independently generated ordered records bearing a stream token and sequence. SSE events carry the sequence in their ID. Every socket listener verifies type and SHA-256 against the expected frame at its delivery index. Empty payloads are checked by type, position and count. Complete exchanges require exact counts in both directions, including each relay hop. Early closure permits a delivered prefix.
- **Outcomes and deadlines.** At each checkpoint the sum of terminal outcomes must equal the number of started requests or sockets. Every admitted lane contributes exactly one terminal outcome. A busy wave contributes four accepted requests and one refusal. Fetch checks error class, remote code/name or timeout phase, both duplicate Set-Cookie fields, the caller's abort reason and the server's observed request signal. The budget check reads the request frame counter before and after rejection. Socket close observers at both ends must each see exactly one planned code. Ordinary operations have a 10 s watchdog. Deliberate 160 ms fetch timeouts and 250 ms heartbeat timeouts have a 2.25 s outer deadline including setup, propagation and cleanup.
- **Fetch credit.** A test port counts outgoing chunk bytes and incoming ACK bytes per request ID in each direction. The peak must fit the window plus one chunk. Successful producers keep the stream open until the final payload byte is acknowledged, since ending a stream retires its remaining credit. The receiver independently checks the consumed payload. A slow reader waits until the entire window is queued. Cancellation and early error release unused credit through the terminal path. Both stats snapshots must show zero active requests, queued bytes, clamped ACKs, ignored/invalid frames and protocol errors.
- **Socket credit.** A send wrapper measures peak `bufferedAmount` after every send, including relay sends. Per-hop snapshots compare sent/received frames and bytes, wire ACK bytes, ACK frame counts and the handler's consumed bytes. Plain WebSocket checks local drain and application delivery with zero transport ACKs. Each complete socket exchange drains held bytes/frames and outstanding bytes, including trailing zero-byte ACKs. It snapshots live counters before close. The wave compares the snapshots after all lanes settle. Close releases credit on interrupted channels. Relay counters also check forwarded bytes, frames and held bytes. Protocol errors, overload closes and clamped ACKs must stay at zero.
- **Resources and process errors.** The controller checks `stats()` gauges on the live endpoints before disconnection and verifies closed socket states. Underlying listener counts must return to their pre-bind values. The fetch client installs two connection-lifetime subscriptions and exposes no detach method, so its test port retains those two unsubscribe functions and calls them on retirement. The comparison still sees any extra listener. The controller and worker compare `process.getActiveResourcesInfo()` for transport handles and timers at quiescence. An async hook counts live Timeout IDs, including unref'ed timers. The worker exits naturally after closing its control port, then the controller checks the pre-worker resource baseline. An unhandled rejection or uncaught exception fails the run in either isolate.
- **Memory.** At the warm checkpoint and every drained checkpoint, both isolates run GC, yield, and run GC again. Once both have finished, the controller yields and samples process RSS once. For each isolate, three consecutive samples above its warm baseline plus the following allowance fail the run: `heapUsed` and `external`, max(16 MiB, 25% of that metric's baseline); `arrayBuffers`, 4 MiB. The report records sampled peak RSS per wave. Three consecutive checkpoint RSS samples above warm RSS + max(256 MiB, 25% of warm RSS) emit a console and JSON warning per excursion.

The console prints the seed, Node version and operation counts. Failures include the wave, last 32 inputs, the in-flight operations with their connection IDs and parameters, and the failing comparison or error. A lane failure also records its own operation index. Failures at a drained checkpoint have an empty in-flight set. The JSON summary also records peak concurrent lanes, terminal outcomes, warm resource baselines, indexed heap samples and measured load throughput for each package.

### Small-request churn

`pnpm bench stress --suite smoke --case fetch-churn` runs a fresh process with a worker, eight closed-loop requests and 4 KiB JSON responses. After a one-second warm-up, both isolates sample memory every 250 ms for 15 seconds (60 seconds for `--suite full`) without forced GC. The report includes completion count and V8 heap limits. Growth above 384 MiB process RSS or 256 MiB heapUsed in either isolate is a FAIL. The result carries a `knownIssue` annotation for [Undici signal cleanup](spec.md#known-limitations), so this memory failure alone leaves the command exit code unchanged. Harness errors and request failures still fail the command.
