# @electron-webhost/port-socket

Send text and binary messages over Node `worker_threads` ports, DOM `MessagePort`, Electron `MessagePortMain` (structural adapter), or WebSocket. The package works independently of Electron and includes a backpressured, bidirectional relay.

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

Use `fromEventTargetPort` for DOM ports and `fromElectronPort` for Electron main or utility ports. `socketFromWebSocket(ws, options?)` accepts a browser WebSocket, Node's global WebSocket or a `ws` client or server socket. With TypeScript DOM declarations that restrict native `WebSocket.send` to ArrayBuffer-backed views, the native socket does not satisfy `WebSocketLike` directly. In Electron main, the `ws` client also type-checks when DOM declarations are in scope. `socketFromPort` returns a `MessagePortSocket`, which extends `PortSocket` with `peerCapabilities`. Supply `MessagePortSocketOptions` or `FromWebSocketOptions` to the corresponding factory. `relay(a, b, options?)` accepts any two `PortSocket` instances, including ends that are still connecting.

## Connection and validation

`opened(socket): Promise<void>` resolves when the socket opens and rejects if it closes first. `everOpened` changes synchronously before open callbacks. Port peers send an `open` frame with `t: "open"` and `v: PROTOCOL_VERSION` (1). On receipt, an omitted `v` means 1. The `capabilities` option supplies the optional `caps` field, a structured-cloneable plain object. The peer exposes a shallow-frozen copy as `peerCapabilities`. Applications decide which operations to authorize.

An `open` may advertise the sender's `window` (positive safe integer W) and `lowWater` (safe integer L from 0 through W). L requires W and defaults to `floor(W / 2)`. A `data` frame carries `d` (string or `Uint8Array`) and `bytes` (exact UTF-8 or binary byte length). An `ack` carries a nonnegative safe-integer `bytes`. A `close` may carry an integer `code` in 1000–4999 and a string `reason`. The `ping` and `pong` frames have only the `t` discriminator. Unknown types are ignored. A malformed known frame, an incompatible handshake version, or data/ACK before open closes the port socket with protocol error 1002. Excess ACK credit is clamped and counted.

`CLOSE_CODES` includes `normal` (1000), `protocolError` (1002), `abnormal` (1006), `messageTooBig` (1009), `internalError` (1011), `idleTimeout` (4000) and `overloaded` (4008). Port and relay `close()` reject codes outside the integer range 1000–4999 with `RangeError`. For WebSocket transmission, `sendableCloseCode` passes through 1000 and 3000–4999, maps 1002/1009/1011 to 4002/4009/4011, and maps other transport codes (including 1006) to 4006. Close reasons are truncated on character boundaries to 123 UTF-8 bytes. If the underlying WebSocket throws on close, the adapter retries without a reason. If that throws too, it reports abnormal closure locally.

## Backpressure

`send()` neither blocks nor drops frames. Producers must await `whenDrained()`. Port bufferedAmount counts sent bytes not yet acknowledged; `windowBytes` defaults to 1 MiB and `lowWaterBytes` to `floor(windowBytes / 2)`. ACK follows completion of every message handler, including promises, carrying slow-consumer pressure upstream. Port heartbeat is off by default. With `idleTimeoutMs` set, a valid incoming frame resets the idle timer. After open, pings run every `max(1, floor(idleTimeoutMs / 3))` ms. Port close without a close frame reports abnormal closure.

MessagePort sockets batch ACKs by default. The first of 8192 consumed bytes, 32 consumed frames (including empty frames), or 1 ms after the first pending ACK triggers a flush. Set `ackCoalesce: false` for immediate ACKs. With `ackCoalesce: { bytes?, frames?, delayMs? }`, omitted values use the defaults above. The effective byte threshold is `min(bytes, max(1, floor((W - L) / 2)), L + 1)` for the advertised W and L. Peers omitting the window receive immediate ACKs. Local close flushes pending ACKs; remote close/error/timeout clears them. An ACK records completion of the frame's handlers.

Plain WebSocket bufferedAmount means bytes not yet handed to the network. The default `lowWaterBytes` is 512 KiB. The polling interval `drainPollMs` defaults to 5 ms with one shared timer per socket while waiters exist. `sendWithCallback` defaults to false. Set it to true for ws-style write callbacks. Use it only when every write reliably calls back. Closing settles drain waiters without promising delivery. Plain drain is local progress; end-to-end credit measures peer acknowledgement, still not business-level success.

## Receive bounds and credit

WebSocket `maxPendingBytes` defaults to 1 MiB and `maxPendingFrames` to 32,768. In plain mode, equality reaches either limit, including the incoming message if its handlers are still pending. Async handlers retain pending frames. A pausable socket pauses at the limit and resumes when both counts fall to half. Already decoded messages and one buffered network chunk can still arrive, so `maxMessageBytes` bounds a single decoded application message (UTF-8 bytes for text). It accepts a nonnegative safe integer and defaults to no limit. The `ws` server's `maxPayload` option bounds messages before delivery to the adapter. Nonpausable sockets close with 4008 on overload.

Message-count limits bound empty/tiny frames that consume no byte credit but still allocate memory. In WebSocket credit mode, reaching the frame limit closes with 4008 even on a pausable socket: pausing would also block ACK control messages and deadlock handlers waiting for drain. Byte overload can still pause. In plain mode, handlers must not retain a pending promise while waiting for another message on the same socket if receive pausing could block that message.

Local overload/size/protocol failure stops further parsing/delivery and ACKs while closing; do not continue accepting frames after the failure boundary. Credit mode is explicitly negotiated on both peers; application payloads and transport control frames remain distinct. Peer window, protocol and credit values are validated. The transport limits outstanding work, not the application's authorization or message schema.

## Relay

Relay preserves message order and propagates close/error semantics while awaiting destination readiness and drain. The connecting byte budget applies until the destination opens. The frame-count limit also applies while an open destination is backpressured. Empty frames count toward frame limits. Relay does not add an application hello or authentication exchange. Neither relay forwarding nor drain proves that the destination application processed/persisted a message; require an application acknowledgement when that matters.

The defaults are `openTimeoutMs: 10000`, `maxPendingBytes: 1048576` and `maxQueuedFrames: 32768`. While connecting, a frame may exceed the byte budget when zero bytes are held. When bytes are already held, exceeding the byte budget closes both sides with 1011. Exceeding the frame limit closes both with 4008. Both byte and frame limits apply per direction. The relay checks `quantumBytes` (64 KiB) and `quantumMs` (1 ms) between whole frames and yields when either is reached. A peer close follows its queued data unless the application includes its code in `abortCodes` (empty by default). Local failures and `link.close()` stop both directions immediately. Await `link.done` for both ends to close.

## Diagnostics and tuning

`stats()` exposes transport/flow-control counters, protocol failures, clamped acknowledgements and queue state. Read counter semantics in the exported types; distinguish cumulative counters from current held-frame gauges. Configure windows, low water, maximum message/pending sizes, timeouts and scheduling quotas for representative workloads. Benchmark slow consumers, recovery and cancellation as well as peak throughput.

Window sizes, frame limits, ACK byte/frame thresholds and `quantumBytes` are positive safe integers. A port's `lowWaterBytes` is a safe integer from 0 through `windowBytes`. WebSocket `lowWaterBytes` and `maxMessageBytes` allow zero. WebSocket `maxPendingBytes` must be positive, while relay `maxPendingBytes` can be zero. All byte limits use safe integers. Durations are finite milliseconds through 2³¹ − 1. ACK `delayMs` and relay `quantumMs` allow zero. `idleTimeoutMs`, `drainPollMs` and `openTimeoutMs` must be positive when supplied.

## Credit negotiation and port limitations

The receive bounds above apply to the WebSocket adapter. The port socket has no independent receive byte/frame limit: its window constrains cooperative senders, and zero-byte messages consume no credit. An untrusted port peer plus retained handler promises can grow memory without bound. Enforce application message-count limits or a bounded relay when accepting such peers.

WebSocket credit uses CREDIT_SUBPROTOCOL (`port-socket.credit.v1`) negotiated in HTTP upgrade. The client offers it only to known supporting servers; the server selects it only when offered. Deploy support on the server first. Offering a subprotocol that the server does not select can fail the handshake; ws without an explicit handleProtocols may select the first offer regardless of application support. Never offer this protocol to an unrelated gateway.

With the negotiated protocol each side sends `{ t: "open", v: 1, window: W }` and remains connecting until it receives the peer open. W is the local receive window, `credit.windowBytes`, default 1 MiB. Negotiation enables the mode. `credit.ackCoalesce` accepts optional `bytes`, `frames` and `delayMs`. Defaults are `max(1, floor(W / 4))` bytes, 32 frames and 1 ms. Drain low water defaults to `floor(peerWindow / 2)` and an explicit `lowWaterBytes` can lower it. Closing rejects opening waits and releases drain waits; late open cannot reopen a closing socket.

A control message is a U+0000 prefix followed by the JSON for an open or `{ t: "ack", bytes }`. Application strings starting with U+0000 escape it by doubling; binary frames are unchanged. Control messages are bounded to 1 KiB of UTF-8 including the prefix before parsing, independently of application maxMessageBytes. Invalid controls, incompatible versions, duplicate open or data/ACK before open fail with protocol error and stop delivery. Unknown optional types are ignored. With a `ws` server, set `maxPayload` to bound incoming payloads before the adapter sees them.

Send preserves whole messages, so a single message can cross the credit window. Credit-mode receive byte overload compares pending bytes before that message against max(maxPendingBytes, twice the receive window); memory also includes the largest message. Use `maxMessageBytes` to bound that contribution. Frame limits still include the incoming frame and close on overload. Local failures carry error and stop relay immediately; receiving a peer close code alone remains an ordinary close.

The [shared transport contract](https://github.com/electron-webhost/transport/blob/main/docs/spec.md) also ships in the package as `dist/spec.md`.
