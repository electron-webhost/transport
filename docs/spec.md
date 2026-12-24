# Transport contract

Cancellation, flow control, and closure contract for `@electron-webhost/port-fetch` and `@electron-webhost/port-socket` across Node `worker_threads`, DOM `MessagePort`, Electron `MessagePortMain`, and WebSocket (both work without Electron).

## Message ports and ownership

On Node `worker_threads`, ports deliver messages directly; DOM `MessagePort` and Electron `MessagePortMain` deliver an event with `data` and require `start()` to release queued messages. Adapters subscribe to messages and closure. Close or retire a connection when its owner goes away. In Electron, transfer a port to a utility process after `spawn`.

Application code decides which peer receives a port, which URLs a handler serves, and which remote WebSocket a relay connects to. Port capabilities describe a peer; applications authenticate and authorize requests independently.

## Fetch requests and bodies

Each request has an ID. Request and response headers travel as ordered pairs so repeated `Set-Cookie` fields survive. A response carries status, status text, and a body indicator. The client receives its `Response` at headers. Upload and download chunks travel independently, with byte-metered acknowledgements (ACKs) per body.

A sender waits for credit before posting each chunk and may hold one source chunk while waiting. The receiver returns credit as the body is consumed. Fetch ACKs are immediate by default; either end can coalesce ACKs with a byte threshold and timer. Chunk data uses frame-sized `Uint8Array` buffers because structured cloning a subarray can copy its entire backing buffer. Post body frames to `MessagePortMain` with one argument: Electron transfers ports at setup, but its transfer list excludes body ArrayBuffers. Budget for copies.

Abort, body cancellation, timeout, early response, stream failure, and port closure release readers, credit, timers, and request state. Cleanup is idempotent, and closed ports reject new work. A response body dropped unfinished is cancelled when it is garbage-collected; applications read or cancel every body rather than rely on that. Pass `request.signal` to downstream fetches. Bound header wait separately from body inactivity and total duration so long-lived responses can stream.

### Known limitations

On Node 26.13.1, constructing a native server-side `Request` with a parent signal registers Undici cleanup work that can accumulate at high request rates. For a 150 s worker run with eight concurrent 4 KiB requests, the measured peaks are 2,426 MiB of worker heap and about 3.2 GiB of process RSS. A 1.6 s stall in the same measurement coincides with cleanup of about 1.4 million signal followers. After two forced GCs separated by a yield, the readings are 88 MiB and 2,851 MiB respectively. The server uses native cancellation semantics for request clones and forwarding. See [nodejs/undici#6273](https://github.com/nodejs/undici/issues/6273).

## Sockets and relay

### Handshake and framing

Both factories expose `PortSocket`. `socketFromPort` returns a `MessagePortSocket` whose `peerCapabilities` describe the remote port peer.

Port peers exchange a versioned `open` frame; the WebSocket adapter normally relies on the WebSocket handshake. Peers negotiating `port-socket.credit.v1` also exchange receive windows before opening. Senders preserve complete text or binary messages. Producers call `await socket.whenDrained()` between sends to bound outstanding work, resolving at or below the low-water mark or on closure. Closing can release waiters with undelivered data.

Version-1 MessagePort `open` can include `window` (sender window `W`, positive safe integer) and `lowWater` (`L`, safe integer from 0 through `W`). Omitting `L` with `W` present means `floor(W/2)`; custom `L` requires `W`. Invalid fields close the socket with protocol error 1002. Without `W`, each consumed frame is acknowledged immediately.

### Backpressure and ACK coalescing

With `W` advertised, MessagePort ACK coalescing defaults to 8192 bytes, 32 frames, or 1 ms, whichever comes first, with byte trigger `min(configuredBytes, max(1, floor((W - L) / 2)), L + 1)`. Empty frames count toward the frame trigger. One timer starts with the first pending ACK and flushes a quiet tail. Local `close()` flushes pending ACKs. Set `ackCoalesce: false` for immediate ACKs.

Message ports have no native byte backpressure. On a port or credit-enabled WebSocket, all message handlers must settle before that frame earns credit. Plain WebSocket drain reflects local send-buffer progress; application-level processing or durable storage needs its own acknowledgement. Empty messages cost no byte credit and count toward receive and relay frame limits.

### Relay

A relay wires both directions immediately. Each direction forwards in FIFO order, holds frames until its destination opens and drains, and yields between quanta. Source ACKs stay pending under destination pressure. Initial connection wait defaults to 10 seconds; connecting byte budget defaults to 1 MiB and admits any single frame when zero bytes are held. Each direction queues up to 32,768 frames. Open timeout, early pre-open close on one side, or excess connecting bytes closes both sides with `CLOSE_CODES.internalError` (1011); excess queued frames close with `CLOSE_CODES.overloaded` (4008).

After opening, ordinary peer close follows frames already queued by its sender, while the other direction discards work addressed to the closed peer. Local failure, configured `abortCodes`, or `relay.close()` stops forwarding immediately. Propagate close codes and reasons via `CLOSE_CODES` and WebSocket-sendable mappings; reasons fit in 123 UTF-8 bytes. `relay.done` settles after both sides close.
