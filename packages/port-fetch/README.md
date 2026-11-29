# @electron-webhost/port-fetch

Stream Fetch requests and responses over a message port, independently of Electron. Use a Node `worker_threads` port, an Electron `MessagePortMain` with its structural adapter, or a DOM `MessagePort` adapted to the exported `Port` interface. For WebSocket transport, use [port-socket](https://github.com/electron-webhost/transport/tree/main/packages/port-socket).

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

`createPortFetch(port, options?)` returns a function of type `PortFetchClient`. Its call signature is `(request: Request) => Promise<Response>`, and the promise resolves at response headers. `servePort(port, handler, options?)` returns a `PortServer` and calls the handler with each admitted `Request`. The handler returns a `Response` or `Promise<Response>`. `fetch.stats()` and `server.stats()` return snapshots. `server.close()` stops listening and fails in-flight requests with the remote code `closed`. The owner closes the underlying ports.

For a DOM port, wrap its event shape and preserve the unsubscribe functions:

```ts
import type { Port } from "@electron-webhost/port-fetch";

function fromDomPort(port: MessagePort): Port {
  return {
    postMessage: (frame) => port.postMessage(frame),
    onMessage(handler) {
      const listener = (event: MessageEvent) => handler(event.data);
      port.addEventListener("message", listener);
      return () => port.removeEventListener("message", listener);
    },
    onClose(handler) {
      port.addEventListener("close", handler);
      return () => port.removeEventListener("close", handler);
    },
    start: () => port.start(),
    close: () => port.close(),
  };
}
```

## Protocol and failure behavior

Each frame names its request by ID. The server checks the protocol version on the request head. A malformed request head with a usable ID gets a protocol error even if there is no live request for that ID. For other known frame types, a malformed or wrong-direction frame fails only the matching live request.

Aborting the client's request or cancelling a live response body signals the server. Pass the handler's `request.signal` to downstream work. A response that completes during upload stops the upload. Closing the physical port fails live requests and prevents new fetches.

## Flow control

Each sender reserves byte credit before posting a chunk. When the window is full, it can read a source chunk but must wait for credit before posting more bytes. The receiver returns credit as the consumer reads. By default each consumed chunk is acknowledged immediately, subject to the receive budget. To batch ACKs, pass `ackCoalesce: { bytes, delayMs }`: `bytes` is a positive safe integer and `delayMs` is finite from 0 through 2³¹ − 1. Each side shares one flush timer across its bodies. Keep the byte threshold below the peer's window to avoid relying on the timer for progress.

The sender copies each outgoing body chunk into a frame-sized `Uint8Array`. Structured cloning a subarray can clone the entire backing buffer. The Electron adapter posts body frames with one argument. Its transfer list accepts ports only.

Adapters handle event shape and start semantics. Electron utility ports are transferred after spawn. The transport itself neither chooses application origins nor authenticates senders; host mapping and trust checks belong outside the package.

## Limits and errors

All three client timeouts are off by default. `headersTimeoutMs` bounds the wait for response headers. `idleTimeoutMs` starts at headers for a response with a body and resets on each incoming body chunk. `timeoutMs` covers the request through response completion on the wire. Each accepts a finite positive duration up to 2³¹ − 1 ms. A timeout cancels the request and rejects the fetch or errors its response stream with `PortFetchTimeoutError` (`name: "TimeoutError"`, `phase: "headers" | "idle" | "total"`).

A physical port closure produces `PortClosedError`. A remote failure produces `RemoteFetchError` with a message and optional string values for `code` and `remoteName`. The remote stack stays on the sender. Local admission failure produces `PortBusyError` with `budget` (`"requests"` or `"unread"`) and `maxConcurrentRequests`. A refused fetch sends no frame. A server at capacity returns the remote code `busy`.

Each wire frame has a `type` and a nonnegative safe-integer `id`. A `request` head carries `v` (version 1 by default), `method`, `url`, `headers` and boolean `hasBody`. A `response` head carries `status`, `statusText`, `headers` and `hasBody`. Headers are arrays of string pairs preserving repeated `Set-Cookie` fields. Body frames are `request-chunk` or `response-chunk` with a `Uint8Array` in `chunk`, followed by `request-end` or `response-end`. A bodyless head has no chunk or end frames. The client sends no request body for GET or HEAD. An `ack` carries a nonnegative safe-integer `bytes` count, clamped to outstanding credit. Unknown types and invalid IDs are ignored and counted.

A head permits up to 256 header pairs totaling 65,536 UTF-16 code units. The method is 1–64 code units, URL at most 65,536, status an integer from 200 through 599, and status text at most 1,024 code units. A `cancel` may carry a string `reason`. An `error` carries `message` and optional `code` and `name`. The parser truncates reason and message to 2,048 code units, code to 64 and name to 128. Defined error codes are `busy`, `protocol`, `fetch-failed`, `invalid-status`, `body-failed` and `closed`. Other string codes pass through.

Both sides accept the following positive safe-integer limits:

| Option                  | Default       | Applies to                                                                                                                                             |
| ----------------------- | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `windowBytes`           | 1 MiB         | Unacknowledged bytes per outgoing body. Keep this within the peer's `maxQueuedBytes`.                                                                  |
| `maxChunkBytes`         | `windowBytes` | Largest outgoing chunk frame. Cannot exceed the window.                                                                                                |
| `maxConcurrentRequests` | 256           | In-flight requests per connection, through response completion or failure. There is no waiting queue.                                                  |
| `maxQueuedBytes`        | 8 MiB         | Unread incoming body bytes per connection. Above this threshold, backlogged bodies withhold ACKs. A single body exceeding the limit fails its request. |

Completed responses release their request slots. While their combined unread bytes exceed `maxQueuedBytes`, the client refuses new fetches with budget `"unread"`. Reading or cancelling returns those bytes immediately. A `FinalizationRegistry`, where available, also reclaims accounting for abandoned completed bodies. With cooperative senders, the client backlog is bounded by `maxQueuedBytes + maxConcurrentRequests × peer windowBytes`. The server discards unread upload data when its response completes.

`PortStats` includes per-type frame counts, body bytes, ignored and invalid frames, protocol errors, ACK batching and clamping, waits for credit, current and peak queued bytes, and admission refusals.

The [shared transport contract](https://github.com/electron-webhost/transport/blob/main/docs/spec.md) also ships in the package as `dist/spec.md`.
