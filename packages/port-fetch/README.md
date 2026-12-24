# @electron-webhost/port-fetch

Multiplex Fetch requests and stream bodies with per-body windows over a message port. It works without Electron over a Node `worker_threads` port, an Electron `MessagePortMain` with its structural adapter, or a DOM `MessagePort` adapted to the exported `Port` interface. For bidirectional message streams or WebSocket transport, use [port-socket](https://github.com/electron-webhost/transport/tree/main/packages/port-socket).

## Install

```sh
npm install @electron-webhost/port-fetch
```

The package is ESM-only, ships TypeScript declarations, and has no runtime dependencies or Electron peer dependency. Node 22 is the supported minimum. For TypeScript consumers, include Node declarations (`@types/node`) for the `worker_threads` adapter.

## Serve and fetch

```ts
import { MessageChannel } from "node:worker_threads";

import { createPortFetch, fromNodePort, servePort } from "@electron-webhost/port-fetch";

const { port1, port2 } = new MessageChannel();
const server = servePort(fromNodePort(port2), (request) => new Response(new URL(request.url).pathname));
const fetch = createPortFetch(fromNodePort(port1), { headersTimeoutMs: 5000 });
try {
  const response = await fetch(new Request("https://transport.example/chat/42"));
  console.log(await response.text()); // /chat/42
} finally {
  server.close();
  port1.close();
  port2.close();
}
```

- `createPortFetch(port, options?)` returns a `PortFetchClient` (`(request: Request) => Promise<Response>`) resolving at response headers.
- `servePort(port, handler, options?)` returns a `PortServer` and calls `handler` with each admitted `Request`, returning a `Response` or `Promise<Response>`.
- `fetch.stats()` and `server.stats()` return snapshots. `server.close()` stops listening and fails in-flight requests with remote code `closed`. The owner closes the underlying ports: until then, a new fetch to a closed server gets no answer, and neither does a client created on a port that had already closed, so set `headersTimeoutMs` where that can happen.

`fromNodePort` adapts Node `worker_threads` ports, `fromEventTargetPort` DOM ports (including Electron renderers), and `fromElectronPort` Electron main or utility ports.

Adapters handle event shape and start semantics. Electron utility ports are transferred after `spawn`. The transport neither chooses application origins nor authenticates senders; host mapping and trust checks belong outside the package.

## Protocol and failure behavior

As with native fetch, a request whose body was already used rejects with `TypeError`; send `request.clone()` to keep a body for a retry. Body streams must yield `Uint8Array` chunks; any other chunk fails the request.

Each frame names its request by ID. The server checks the protocol version on the request head; a malformed request head with a usable ID gets a protocol error even without a live request for that ID. For other known frame types, a malformed or wrong-direction frame fails only the matching live request.

Read every response body to its end or cancel it, which ends the request at once. A body dropped unfinished is cancelled too, but only once it is garbage-collected, at no predictable time; until then it keeps its request slot and the server's work alive, and enough of them fail new fetches with `PortBusyError`:

```ts
const response = await fetch(request);
if (!response.ok) {
  await response.body?.cancel();
  throw new Error(`HTTP ${response.status}`);
}
```

Aborting the client's request or cancelling a live response body signals the server. Pass `request.signal` to downstream work. A response that completes during upload stops the upload. Closing the physical port fails live requests and prevents new fetches.

## Flow control

Each sender reserves byte credit before posting a chunk. When its window is full, it can read a source chunk but must wait for credit before posting more bytes. The receiver returns credit as the consumer reads.

By default, each consumed chunk sends an acknowledgement (ACK) immediately, subject to the receive budget. To coalesce ACKs, pass `ackCoalesce: { bytes, delayMs }`: positive safe integer `bytes`, finite `delayMs` from 0 through 2³¹ − 1, with one shared flush timer per side across bodies. Keep `bytes` below the peer's window to avoid relying on the timer for progress.

The sender copies each outgoing body chunk into a frame-sized `Uint8Array` because structured cloning a subarray can clone the entire backing buffer. The Electron adapter posts body frames with one argument because its transfer list accepts ports only.

## Limits and errors

### Timeouts

All three client timeouts are off by default, accept a finite positive duration up to 2³¹ − 1 ms, and on expiry cancel the request and reject the fetch or error its response stream with `PortFetchTimeoutError`:

- `headersTimeoutMs` (`phase: "headers"`): wait for response headers.
- `idleTimeoutMs` (`phase: "idle"`): longest wait for the next body chunk, from headers on. Unread chunks pause it, so a slow reader does not time out, and it does not clean up a body nobody reads.
- `timeoutMs` (`phase: "total"`): request through response completion on the wire.

### Errors

| Error                   | Trigger           | Details                                                                         |
| ----------------------- | ----------------- | ------------------------------------------------------------------------------- |
| `PortFetchTimeoutError` | Timeout expires   | `name: "TimeoutError"`, `phase: "headers" \| "idle" \| "total"`.                |
| `PortClosedError`       | Port closes       | Fails live requests; prevents new fetches.                                      |
| `RemoteFetchError`      | Remote failure    | `message`, optional string `code` and `remoteName`; remote stack stays remote.  |
| `PortBusyError`         | Admission refused | `budget` (`"requests"` or `"unread"`), `maxConcurrentRequests`; sends no frame. |

A server at capacity returns remote code `busy`. Defined error codes are `busy`, `protocol`, `fetch-failed`, `invalid-status`, `body-failed`, and `closed`; other string codes pass through.

### Shared limits

Both sides accept these positive safe-integer limits:

| Option                  | Default       | Applies to                                                                          |
| ----------------------- | ------------- | ----------------------------------------------------------------------------------- |
| `windowBytes`           | 1 MiB         | Unacknowledged bytes per outgoing body (keep within peer `maxQueuedBytes`).         |
| `maxChunkBytes`         | `windowBytes` | Largest outgoing chunk frame (cannot exceed the window).                            |
| `maxConcurrentRequests` | 256           | In-flight requests per connection through completion or failure (no waiting queue). |
| `maxQueuedBytes`        | 8 MiB         | Unread incoming body bytes per connection; a single body above it fails.            |

Completed responses release their request slots. Above `maxQueuedBytes`, backlogged bodies withhold ACKs and the client refuses new fetches with budget `"unread"`. Reading or cancelling returns those bytes immediately; dropped bodies return theirs once garbage-collected. With cooperative senders, client backlog is bounded by `maxQueuedBytes + maxConcurrentRequests × peer windowBytes`. The server discards unread upload data when its response completes.

### Wire frames and stats

- **Headers and bodies**: Frames carry `type` and nonnegative safe-integer `id`. A `request` head has `v` (1 by default), `method` (1–64 code units), `url` (at most 65,536), `headers`, and boolean `hasBody`. A `response` head has `status` (integer 200 through 599), `statusText` (at most 1,024 code units), `headers`, and `hasBody`. Heads allow 256 header pairs totaling 65,536 UTF-16 code units as string-pair arrays preserving repeated `Set-Cookie`. Body frames are `request-chunk` or `response-chunk` (`Uint8Array` `chunk`), then `request-end` or `response-end`. Bodyless heads omit chunk and end frames; GET and HEAD send no request body.
- **Control frames**: `ack` carries nonnegative safe-integer `bytes`, clamped to outstanding credit. `cancel` may carry string `reason`; `error` carries `message` and optional `code` and `name`. The parser truncates `reason` and `message` to 2,048 code units, `code` to 64, and `name` to 128. Unknown types and invalid IDs are ignored and counted.
- **Stats**: `PortStats` reports per-type frame counts, body bytes, ignored and invalid frames, protocol errors, ACK coalescing and clamping, credit waits, current and peak queued bytes, and admission refusals.

The [shared transport contract](https://github.com/electron-webhost/transport/blob/main/docs/spec.md) also ships in the package as `dist/spec.md`.
