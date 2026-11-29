# @electron-webhost/port-socket

Send text and binary messages over Node `worker_threads` ports, DOM `MessagePort`, Electron `MessagePortMain` (structural adapter), or WebSocket. The package works independently of Electron and includes a backpressured, bidirectional relay.

## Install

```sh
npm install @electron-webhost/port-socket
```

The package ships ESM and TypeScript declarations and has no runtime dependencies or Electron peer dependency. Node 22 is the supported minimum and provides a global WebSocket client. Older versions may work but are not tested. For TypeScript consumers, include Node declarations (`@types/node`) for the `worker_threads` adapter.

## API

```ts
interface PortSocket {
  readonly state: "connecting" | "open" | "closing" | "closed";
  readonly everOpened: boolean; // set synchronously when the socket opens, before any onOpen handler runs
  readonly bufferedAmount: number; // bytes sent but not yet taken by the other side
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

Use `fromEventTargetPort` for DOM ports and `fromElectronPort` for Electron main or utility ports. `socketFromWebSocket(ws, options?)` accepts a browser WebSocket, Node's global WebSocket or a server-side `ws` instance. `socketFromPort` returns a `MessagePortSocket`, which extends `PortSocket` with `peerCapabilities`. Supply `MessagePortSocketOptions` or `FromWebSocketOptions` to the corresponding factory. `relay(a, b, options?)` accepts any two `PortSocket` instances, including ends that are still connecting.

## Connection and validation

`opened(socket)` waits for an open socket. `everOpened` changes synchronously before open callbacks. Port peers exchange `{ t: "open", v: PROTOCOL_VERSION, window?, lowWater?, caps? }`, version 1. Incompatible versions close with protocol error before opening. Peer capabilities are frozen descriptive metadata, not authorization. WebSocket normally uses its own handshake; optional credit mode negotiates a transport protocol, not application authentication.

Validate known frames before changing state/counters: open version/capabilities, data string or Uint8Array with exact safe-integer byte length, nonnegative safe-integer ACK bytes, close integer code 1000–4999 and string reason. Data/ACK before open is invalid. Unknown optional frames are ignored; excess ACK bytes are clamped and counted. Local invalid close codes throw RangeError. Options validate safe-integer windows/limits/quotas, low water at most window, finite timer-compatible durations and cloneable plain capability objects before touching transport resources.

Close codes include normal 1000, protocol 1002, abnormal transport loss 1006, oversized message 1009, internal failure 1011, idle timeout 4000 and overload 4008. WebSocket-sendable mappings use 4002/4006/4009/4011 where required. Reasons truncate on character boundaries to 123 UTF-8 bytes. If socket.close rejects, terminate locally so peers/relay do not wait forever.

## Backpressure

`send()` neither blocks nor drops frames. Producers must await `whenDrained()`. Port bufferedAmount counts sent bytes not yet acknowledged; the default window is 1 MiB, low water half the window. ACK follows completion of every message handler, including promises, carrying slow-consumer pressure upstream. Idle ping/pong runs at one-third of the configured timeout. Port close without a close frame reports abnormal closure.

MessagePort sockets batch ACKs by default. The first of 8192 consumed bytes, 32 consumed frames (including empty frames), or 1 ms after the first pending ACK triggers a flush. Set `ackCoalesce: false` for immediate ACKs. The peer's advertised send window and low-water mark can reduce the byte threshold. Peers omitting the window receive immediate ACKs. Local close flushes pending ACKs; remote close/error/timeout clears them. An ACK records completion of the frame's handlers.

Plain WebSocket bufferedAmount means bytes not yet handed to the network. Drain polling defaults to 5ms with one shared timer per socket while waiters exist. Explicit `sendWithCallback: true` supports ws-style write callbacks; never infer this from function arity. Use it only when every write reliably calls back. Closing settles drain waiters without promising delivery. Plain drain is local progress; end-to-end credit measures peer acknowledgement, still not business-level success.

## Receive bounds and credit

Pending receive limits default to 1 MiB and 32768 frames. Counts include the newly received message; equality reaches the limit. Async handlers retain pending frames. A pausable socket pauses at the limit and resumes when both counts fall to half. Already decoded messages and one buffered network chunk can still arrive, so maxMessageBytes and the server socket's maxPayload also matter. Nonpausable sockets close with 4008 on overload.

Message-count limits bound empty/tiny frames that consume no byte credit but still allocate memory. In WebSocket credit mode, reaching the frame limit closes with 4008 even on a pausable socket: pausing would also block ACK control messages and deadlock handlers waiting for drain. Byte overload can still pause. In plain mode, handlers must not retain a pending promise while waiting for another message on the same socket if receive pausing could block that message.

Local overload/size/protocol failure stops further parsing/delivery and ACKs while closing; do not continue accepting frames after the failure boundary. Credit mode is explicitly negotiated on both peers; application payloads and transport control frames remain distinct. Peer window, protocol and credit values are validated. The transport limits outstanding work, not the application's authorization or message schema.

## Relay

Relay preserves message order and propagates close/error semantics while awaiting destination readiness and drain. Connection waits, queued bytes and queued frame counts are bounded; too many queued frames close with overload. Empty frames count toward frame limits. Relay does not add an application hello or authentication exchange. Neither relay forwarding nor drain proves that the destination application processed/persisted a message; require an application acknowledgement when that matters.

The relay defaults to a 10-second open timeout, a 1 MiB connecting byte budget and 32,768 queued frames per direction. It always admits the first frame against the connecting byte budget. Forwarding yields after 64 KiB or 1 ms. A peer close follows its queued data unless the application includes its code in `abortCodes`. Local failures and `link.close()` stop both directions immediately. Await `link.done` for both ends to close.

## Diagnostics and tuning

`stats()` exposes transport/flow-control counters, protocol failures, clamped acknowledgements and queue state. Read counter semantics in the exported types; distinguish cumulative counters from current held-frame gauges. Configure windows, low water, maximum message/pending sizes, timeouts and scheduling quotas for representative workloads. Benchmark slow consumers, recovery and cancellation as well as peak throughput.

## Credit negotiation and port limitations

The receive bounds above apply to the WebSocket adapter. The port socket has no independent receive byte/frame limit: its window constrains cooperative senders, and zero-byte messages consume no credit. An untrusted port peer plus retained handler promises can grow memory without bound. Enforce application message-count limits or a bounded relay when accepting such peers.

WebSocket credit uses CREDIT_SUBPROTOCOL (`port-socket.credit.v1`) negotiated in HTTP upgrade. The client offers it only to known supporting servers; the server selects it only when offered. Deploy support on the server first. Offering a subprotocol that the server does not select can fail the handshake; ws without an explicit handleProtocols may select the first offer regardless of application support. Never offer this protocol to an unrelated gateway.

With the negotiated protocol, each side sends a version-1 open containing its receive window and remains connecting until the peer open. credit.windowBytes defaults to 1 MiB; the option tunes the window but does not enable the mode. ACK batching is always enabled here, defaulting to one-quarter window, 32 frames or 1ms. Drain low water defaults to half the peer window; explicit lowWaterBytes is capped at that half-window value. Closing rejects opening waits and releases drain waits; late open cannot reopen a closing socket.

Control text starts with U+0000 and carries open/ack JSON. Application strings starting with U+0000 escape it by doubling; binary frames are unchanged. Control messages are bounded to 1 KiB before parsing, independently of application maxMessageBytes. Invalid controls, incompatible versions, duplicate open or data/ACK before open fail with protocol error and stop delivery. Unknown optional types are ignored. The underlying WebSocket server’s `maxPayload` is the only limit that prevents oversized payload buffering before the adapter sees it.

Send preserves whole messages, so a single message can cross the credit window. Credit-mode receive byte overload compares pending bytes before that message against max(maxPendingBytes, twice the receive window); memory also includes the largest message. Use maxMessageBytes to bound that contribution. Frame limits still include the incoming frame and close on overload. Local failures carry error and stop relay immediately; receiving a peer close code alone remains an ordinary close.

The [shared transport contract](https://github.com/electron-webhost/transport/blob/main/docs/spec.md) also ships in the package as `dist/spec.md`.
