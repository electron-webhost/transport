# Transport contract

## Message ports and ownership

A port connects two peers. Node worker threads deliver a message directly. DOM and Electron ports deliver an event with a `data` field and require `start()` to release queued messages. Adapters subscribe to both messages and closure. Close or retire a connection when its owner goes away. In Electron, transfer a port to a utility process after its `spawn` event.

Application code decides which peer receives a port, which URLs a handler may serve, and which remote WebSocket a relay may connect to. Port capabilities describe a peer. Applications authenticate and authorize requests independently.

## Fetch requests and bodies

Each request has an ID. Request and response headers travel as ordered pairs so repeated `Set-Cookie` fields survive. A response carries status, status text and a body indicator. The client receives its `Response` as soon as headers arrive. Upload and download chunks travel independently, with acknowledgements metered in bytes for each body.

A sender waits for enough credit before posting each chunk. It may hold a source chunk while it waits. The receiver returns credit as the body is consumed. Fetch ACKs are immediate by default. Both ends can coalesce ACKs with a byte threshold and timer. Chunk data uses frame-sized `Uint8Array` buffers because structured cloning a subarray can copy its entire backing buffer. Post body frames to `MessagePortMain` with one argument. Electron can transfer a port during setup, but its transfer list does not accept body ArrayBuffers. Budget for copies.

Abort, body cancellation, timeout, early response, stream failure and port closure release the associated readers, credit, timers and request state. Cleanup is idempotent. A closed port rejects new work. Pass the handler's `request.signal` to downstream fetches. Bound the wait for headers separately from body inactivity and total duration so a long-lived response can continue streaming.

### Known limitations

On Node 26.13.1, constructing a native server-side `Request` with a parent signal registers Undici cleanup work that can accumulate at high request rates. For a 150 s worker run with eight concurrent 4 KiB requests, the measured peaks are 2,426 MiB of worker heap and about 3.2 GiB of process RSS. A 1.6 s stall in the same measurement coincides with cleanup of about 1.4 million signal followers. After two forced GCs separated by a yield, the readings are 88 MiB and 2,851 MiB respectively. The server uses native cancellation semantics for request clones and forwarding. See [nodejs/undici#6273](https://github.com/nodejs/undici/issues/6273).

## Sockets and relay

Both factories expose the `PortSocket` contract. `socketFromPort` returns a `MessagePortSocket` whose `peerCapabilities` describe the remote port peer.

Port peers exchange a versioned open frame. The WebSocket adapter normally relies on the WebSocket handshake. Peers that negotiate `port-socket.credit.v1` also exchange their receive windows before opening. A sender preserves complete text or binary messages. Producers call `await socket.whenDrained()` between sends to bound outstanding work. The promise resolves at or below the low-water mark or on closure. Closing can release waiters with undelivered data.

The version-1 MessagePort `open` can include `window` (sender window W, a positive safe integer) and `lowWater` (L, a safe integer from 0 through W). Omitting L with W present means `floor(W/2)`. Senders with a custom L include it. L requires W. Invalid fields close the socket with protocol error 1002. Without W the receiver acknowledges each consumed frame immediately.

With W advertised, MessagePort ACK batching defaults to 8192 bytes, 32 frames or 1 ms, whichever comes first. The byte trigger is `min(configuredBytes, max(1, floor((W - L) / 2)), L + 1)`. Empty frames count toward the frame trigger. A single timer starts with the first pending ACK and flushes a quiet tail. A local call to `close()` flushes pending ACKs. Set `ackCoalesce: false` for immediate ACKs.

Message ports have no native byte backpressure. On a port or credit-enabled WebSocket, all message handlers must settle before that frame earns credit. Plain WebSocket drain reflects progress through the local send buffer. Application-level processing or durable storage needs its own acknowledgement. Empty messages cost no byte credit and still count toward receive and relay frame limits.

A relay wires both directions immediately. Each direction forwards in FIFO order, holds frames until its destination opens and drains, and yields between forwarding quanta. Source acknowledgements stay pending under destination pressure. The initial connection wait defaults to 10 seconds. The connecting byte budget defaults to 1 MiB and admits a frame of any size when zero bytes are held. Each direction may queue up to 32,768 frames. An open timeout or excess connecting bytes closes both sides with `CLOSE_CODES.internalError` (1011). If one side closes before opening, the relay closes the other side with 1011. Excess queued frames close with `CLOSE_CODES.overloaded` (4008).

After opening, an ordinary peer close follows the frames its sender already queued. The other direction discards work addressed to the closed peer. A local failure, an explicitly configured `abortCodes` close or a call to `relay.close()` stops forwarding immediately. Propagate close codes and reasons using `CLOSE_CODES` and the adapter's WebSocket-sendable mappings. Reasons fit in 123 UTF-8 bytes. `relay.done` settles after both sides close.
