# @electron-webhost/port-socket

Send ordered text and binary messages over Node `worker_threads` ports, DOM `MessagePort`, Electron `MessagePortMain` (structural adapter), or WebSocket, or relay between two sockets with backpressure. The package works without Electron. For HTTP-style Fetch requests over a message port, use `@electron-webhost/port-fetch`.

## Install

```sh
npm install @electron-webhost/port-socket
```

The package is ESM-only, ships TypeScript declarations, and has no runtime dependencies or Electron peer dependency. Node 22 is the supported minimum and provides a global WebSocket client. For TypeScript consumers, include Node declarations (`@types/node`) for the `worker_threads` adapter.

## API

```ts
import type { PortSocketStats } from "@electron-webhost/port-socket";

interface PortSocket {
  readonly state: "connecting" | "open" | "closing" | "closed";
  readonly everOpened: boolean; // set synchronously when the socket opens, before any onOpen handler runs
  readonly bufferedAmount: number; // unacknowledged bytes, or unsent bytes on a plain WebSocket
  send(data: string | Uint8Array): void; // text or binary message
  whenDrained(): Promise<void>; // resolves once bufferedAmount is at or below the low-water mark, or on close
  onOpen(handler: () => void): () => void;
  onMessage(handler: (data: string | Uint8Array) => void | Promise<void>): () => void;
  onClose(handler: (info: { code?: number; reason?: string; error?: unknown }) => void): () => void;
  close(code?: number, reason?: string): void; // 1000 normal, 4000–4999 application
  stats(): PortSocketStats; // snapshot of transport counters
}
```

```ts
import { MessageChannel } from "node:worker_threads";

import { fromNodePort, opened, socketFromPort } from "@electron-webhost/port-socket";

const { port1, port2 } = new MessageChannel();
const left = socketFromPort(fromNodePort(port1), { windowBytes: 1024 * 1024 });
const right = socketFromPort(fromNodePort(port2));
right.onMessage((data) => console.log(data));
await Promise.all([opened(left), opened(right)]);
left.send("hello");
await left.whenDrained();
left.close();
```

- `fromEventTargetPort` adapts DOM ports and `fromElectronPort` adapts Electron main or utility ports.
- `socketFromPort(port, options?)` returns a `MessagePortSocket` (extending `PortSocket` with `peerCapabilities`) and accepts `MessagePortSocketOptions`.
- `socketFromWebSocket(ws, options?)` accepts a browser WebSocket, Node's global WebSocket, or a `ws` client or server socket, with `FromWebSocketOptions`. TypeScript's DOM declarations type native `WebSocket.send` as accepting only ArrayBuffer-backed views, so a native WebSocket does not type-check as `WebSocketLike` without a cast. A `ws` client type-checks even with DOM declarations in scope, as in Electron main.
- `relay(a, b, options?)` accepts any two `PortSocket` instances, including ends that are still connecting.

## Connection and validation

`opened(socket): Promise<void>` resolves when the socket opens and rejects if it closes first. `everOpened` changes synchronously before open callbacks.

An error thrown by a handler, or a rejected message handler, is discarded and the frame counts as consumed, so one listener cannot break the socket. Catch and report errors inside your handlers.

Port peers send `open` with `t: "open"` and `v: PROTOCOL_VERSION` (1); omitted `v` means 1. `capabilities` supplies the optional `caps` field (a structured-cloneable plain object), exposed by the peer as a shallow-frozen `peerCapabilities`. Applications decide which operations to authorize.

Port wire frames:

- `open`: optional `window` (positive safe integer `W`) and `lowWater` (safe integer `L` from 0 through `W`); `L` requires `W` and defaults to `floor(W / 2)`.
- `data`: `d` (string or `Uint8Array`) and `bytes` (exact UTF-8 or binary byte length).
- `ack`: nonnegative safe-integer `bytes`; excess credit is clamped and counted.
- `close`: optional integer `code` in 1000–4999 and string `reason`.
- `ping`, `pong`: `t` discriminator only.

Unknown types are ignored. A malformed known frame, incompatible version, or data/ACK before open closes the port socket with protocol error 1002.

### Close codes

| `CLOSE_CODES`   | Code | WebSocket `sendableCloseCode` |
| --------------- | ---- | ----------------------------- |
| `normal`        | 1000 | 1000                          |
| `protocolError` | 1002 | 4002                          |
| `abnormal`      | 1006 | 4006                          |
| `messageTooBig` | 1009 | 4009                          |
| `internalError` | 1011 | 4011                          |
| `idleTimeout`   | 4000 | 4000                          |
| `overloaded`    | 4008 | 4008                          |

`sendableCloseCode` passes through 1000 and 3000–4999, maps 1005 (closed without a code) to 1000 and 1002/1009/1011 to 4002/4009/4011, and maps other transport codes (including 1006) to 4006. Port and relay `close()` reject codes outside integer 1000–4999 with `RangeError`. Close reasons truncate on character boundaries to 123 UTF-8 bytes. If WebSocket close throws, the adapter retries without a reason; if that throws too, it reports abnormal closure locally.

## Backpressure

`send()` neither blocks nor drops frames; producers must await `whenDrained()`.

### MessagePort

`bufferedAmount` counts sent bytes not yet acknowledged (`windowBytes` defaults to 1 MiB, `lowWaterBytes` to `floor(windowBytes / 2)`). An acknowledgement (ACK) follows completion of every message handler, including promises, carrying slow-consumer pressure upstream. Heartbeat is off by default; with `idleTimeoutMs`, a valid incoming frame resets the idle timer, and post-open pings run every `max(1, floor(idleTimeoutMs / 3))` ms. Closing without a close frame reports abnormal closure.

### ACK coalescing

MessagePort sockets coalesce ACKs by default, flushing at the first of 8192 consumed bytes, 32 consumed frames (including empty frames), or 1 ms after the first pending ACK. Pass `ackCoalesce: false` for immediate ACKs, or `ackCoalesce: { bytes?, frames?, delayMs? }` (omitted fields use those defaults). Effective byte threshold is `min(bytes, max(1, floor((W - L) / 2)), L + 1)` for advertised `W` and `L`; peers omitting the window receive immediate ACKs. Local close flushes pending ACKs; remote close, error, or timeout clears them.

### Plain WebSocket

`bufferedAmount` counts bytes not yet handed to the network; `lowWaterBytes` defaults to 512 KiB, `drainPollMs` to 5 ms (one shared timer per socket while waiters exist), and `sendWithCallback` to false (enable for `ws`-style write callbacks only when every write reliably calls back). Closing settles drain waiters without promising delivery. Plain drain is local progress; end-to-end credit measures peer acknowledgement, still not business-level success.

## Receive bounds and credit

WebSocket `maxPendingBytes` defaults to 1 MiB and `maxPendingFrames` to 32,768. In plain mode, equality reaches either limit, including the incoming message if its handlers remain pending; async handlers retain pending frames. Pausable sockets pause at the limit and resume when both counts fall to half; nonpausable sockets close with 4008 on overload. Decoded messages and one buffered network chunk can still arrive, so `maxMessageBytes` (nonnegative safe integer, default no limit) bounds one decoded message (UTF-8 bytes for text); `ws` server `maxPayload` bounds messages earlier.

Message-count limits bound empty or tiny frames that consume no byte credit but allocate memory. In credit mode, reaching the frame limit closes with 4008 even on pausable sockets (pausing would block ACK controls and deadlock drain waiters); byte overload can still pause. In plain mode, handlers must not retain a pending promise while waiting for another message on the same socket if pausing could block it.

A local overload, size, or protocol failure closes the socket; frames that arrive after the failure are not parsed, delivered, or acknowledged. Credit mode is explicitly negotiated on both peers, keeping payloads and control frames distinct. Peer window, protocol, and credit values are validated. The transport limits outstanding work, not application authorization or message schema.

## Relay

`relay` preserves message order and propagates close/error semantics while awaiting destination readiness and drain:

| Option            | Default   | Role                                                     |
| ----------------- | --------- | -------------------------------------------------------- |
| `openTimeoutMs`   | `10000`   | Initial wait for destination open.                       |
| `maxPendingBytes` | `1048576` | Per-direction connecting byte budget until open.         |
| `maxQueuedFrames` | `32768`   | Per-direction frame limit (connecting or backpressured). |
| `quantumBytes`    | `64 KiB`  | Bytes forwarded between yields.                          |
| `quantumMs`       | `1 ms`    | Time slice between yields.                               |
| `abortCodes`      | empty     | Close codes that abort forwarding immediately.           |

While connecting, one frame may exceed the byte budget when zero bytes are held; otherwise exceeding it closes both sides with 1011. Exceeding the frame limit closes both sides with 4008 (empty frames count). Peer close follows queued data unless in `abortCodes`. Local failures and `link.close()` stop both directions immediately; await `link.done` for both ends to close.

`relay` adds no application hello or authentication exchange. Forwarding and drain do not prove the destination processed or persisted a message; require an application acknowledgement when that matters.

## Diagnostics and tuning

`stats()` exposes transport/flow-control counters, protocol failures, clamped acknowledgements, and queue state; distinguish cumulative counters from current held-frame gauges in exported types. Tune windows, low-water marks, message/pending limits, timeouts, and scheduling quotas for representative workloads, and benchmark slow consumers, recovery, cancellation, and peak throughput.

- **Positive safe integers**: window sizes, frame limits, ACK byte/frame thresholds, `quantumBytes`, WebSocket `maxPendingBytes`.
- **Safe integer `0` through `windowBytes`**: port `lowWaterBytes`.
- **Nonnegative safe integers** (zero allowed; all byte limits use safe integers): WebSocket `lowWaterBytes`, `maxMessageBytes`, relay `maxPendingBytes`.
- **Durations** (finite ms through 2³¹ − 1): ACK `delayMs` and relay `quantumMs` allow zero; `idleTimeoutMs`, `drainPollMs`, and `openTimeoutMs` must be positive when supplied.

## Credit negotiation and port limitations

### Port receive limitations

The receive bounds above apply to the WebSocket adapter. Port sockets have no independent receive byte/frame limit: the window constrains cooperative senders, and zero-byte messages consume no credit. Untrusted port peers plus retained handler promises can grow memory without bound; enforce application message-count limits or a bounded relay.

### WebSocket credit mode

- **Negotiation**: Credit uses `CREDIT_SUBPROTOCOL` (`port-socket.credit.v1`) in HTTP upgrade. Clients offer it only to known supporting servers; servers select it only when offered. Deploy server support first: an unselected subprotocol can fail the handshake, while `ws` without explicit `handleProtocols` may select the first offer regardless of support. Never offer this protocol to an unrelated gateway.
- **Handshake and defaults**: Negotiated peers send `{ t: "open", v: 1, window: W }` and stay connecting until receiving peer `open`. `W` is `credit.windowBytes` (default 1 MiB). `credit.ackCoalesce` optional `bytes`, `frames`, and `delayMs` default to `max(1, floor(W / 4))` bytes, 32 frames, and 1 ms. Drain low-water mark defaults to `floor(peerWindow / 2)`; an explicit `lowWaterBytes` can only lower it, since a higher value is capped at that default. Closing rejects opening waits and releases drain waits; late `open` cannot reopen a closing socket.
- **Control framing**: Control messages prefix JSON for `open` or `{ t: "ack", bytes }` with U+0000; application strings starting with U+0000 double it, and binary frames stay unchanged. Controls are bounded to 1 KiB of UTF-8 including the prefix before parsing, independently of `maxMessageBytes`. Invalid controls, incompatible versions, duplicate `open`, or data/ACK before `open` fail with protocol error and stop delivery. Unknown optional types are ignored. Set `ws` server `maxPayload` to bound incoming payloads before the adapter sees them.
- **Whole-message sends and overload**: `send()` preserves whole messages, so one message can cross the window. Credit-mode receive byte overload compares pending bytes before that message against `max(maxPendingBytes, twice the receive window)`; memory also includes the largest message, so bound it with `maxMessageBytes`. Frame limits include the incoming frame and close on overload. Local failures carry `error` and stop relay immediately; a peer close code alone remains an ordinary close.

The [shared transport contract](https://github.com/electron-webhost/transport/blob/main/docs/spec.md) also ships in the package as `dist/spec.md`.
