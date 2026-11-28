import { once } from "node:events";
import { Socket as TcpSocket } from "node:net";
import { MessageChannel } from "node:worker_threads";

// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { WebSocket as WsSocket, WebSocketServer } from "ws";

import { socketFromPort, fromNodePort } from "./message-port.ts";
import { relay } from "./relay.ts";
import { type PortSocket, type PortSocketCloseInfo, CLOSE_CODES, opened } from "./socket.ts";
import {
  socketFromWebSocket,
  CREDIT_SUBPROTOCOL,
  MAX_CONTROL_MESSAGE_BYTES,
  type FromWebSocketOptions,
  type WebSocketLike,
} from "./web-socket.ts";

type Listener = (event: never) => void;

/** A socket the test drives by hand; `protocol` is what the handshake negotiated. */
class FakeSocket implements WebSocketLike {
  readyState = 1;
  bufferedAmount = 0;
  binaryType = "blob";
  protocol = CREDIT_SUBPROTOCOL;
  sent: (string | Uint8Array)[] = [];
  /**
   * Like a real socket, `close()` only starts the closing handshake (`CLOSING`, messages may still
   * arrive) and `finishClose()` completes it; otherwise `close()` completes at once.
   */
  closesLater = false;
  closeRequest: { code: number; reason: string } | undefined;
  readonly #listeners = new Map<string, Set<Listener>>();

  send(data: string | Uint8Array): void {
    this.sent.push(data);
  }

  close(code?: number, reason?: string): void {
    this.closeRequest = { code: code ?? 1005, reason: reason ?? "" };
    if (this.closesLater) {
      this.readyState = 2;
      return;
    }
    this.finishClose();
  }

  finishClose(): void {
    this.readyState = 3;
    this.emit("close", this.closeRequest ?? { code: 1006, reason: "" });
  }

  addEventListener(type: string, listener: Listener): void {
    if (!this.#listeners.has(type)) this.#listeners.set(type, new Set());
    this.#listeners.get(type)?.add(listener);
  }

  removeEventListener(type: string, listener: Listener): void {
    this.#listeners.get(type)?.delete(listener);
  }

  emit(type: string, event: unknown = {}): void {
    for (const listener of this.#listeners.get(type) ?? []) Reflect.apply(listener, undefined, [event]);
  }

  receive(data: string | Uint8Array): void {
    this.emit("message", { data });
  }

  /** The peer's `open` control message. */
  peerOpen(window: number, v = 1): void {
    this.receive(`\u0000${JSON.stringify({ t: "open", v, window })}`);
  }

  ack(bytes: number): void {
    this.receive(`\u0000${JSON.stringify({ t: "ack", bytes })}`);
  }

  /** Control messages sent so far, parsed. */
  controls(): { t: string; [key: string]: unknown }[] {
    return this.sent
      .filter((data): data is string => typeof data === "string" && data.startsWith("\u0000") && data[1] !== "\u0000")
      .map((data): { t: string } => {
        const value: unknown = JSON.parse(data.slice(1));
        if (typeof value !== "object" || value === null || typeof Reflect.get(value, "t") !== "string") {
          throw new Error(`Not a control message: ${data}`);
        }
        return { ...value, t: String(Reflect.get(value, "t")) };
      });
  }
}

function settled(promise: Promise<unknown>): () => boolean {
  let done = false;
  void promise.then(() => (done = true));
  return () => done;
}

function closeInfo(socket: PortSocket): Promise<PortSocketCloseInfo> {
  return new Promise((resolve) => socket.onClose(resolve));
}

const cleanups: (() => void | Promise<void>)[] = [];
afterEach(async () => {
  vi.useRealTimers();
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

describe("WebSocket credit: negotiation", () => {
  it("stays plain on a socket that did not negotiate the subprotocol, whatever the options", () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    const socket = socketFromWebSocket(ws, { credit: { windowBytes: 1024 } });

    expect(socket.state).toBe("open");
    expect(ws.sent).toEqual([]);
    socket.send("\u0000raw");
    socket.send(new Uint8Array(4096));
    ws.bufferedAmount = 7;
    expect(ws.sent[0]).toBe("\u0000raw");
    expect(socket.bufferedAmount).toBe(7);

    const frames: unknown[] = [];
    socket.onMessage((data) => void frames.push(data));
    ws.receive('\u0000{"t":"ack","bytes":1}');
    expect(frames).toEqual(['\u0000{"t":"ack","bytes":1}']);
    expect(socket.stats().acksSent).toBe(0);
  });

  it("acknowledges a frame after a throwing listener and delivers it to the next listener", () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { credit: { windowBytes: 1024, ackCoalesce: { frames: 1 } } });
    ws.peerOpen(1024);
    socket.onMessage(() => {
      throw new Error("listener failed");
    });
    const received = vi.fn<() => void>();
    socket.onMessage(received);
    ws.receive("ok");
    expect(received).toHaveBeenCalledWith("ok");
    expect(ws.controls()).toContainEqual({ t: "ack", bytes: 2 });
    socket.close();
  });

  it("announces its window on an open socket and opens once the peer's open arrives", () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { credit: { windowBytes: 4096 } });
    const openedNow = vi.fn<() => void>();
    socket.onOpen(openedNow);

    expect(ws.controls()).toEqual([{ t: "open", v: 1, window: 4096 }]);
    expect(socket.state).toBe("connecting");
    expect(socket.everOpened).toBe(false);
    expect(() => socket.send("early")).toThrow("connecting");

    ws.peerOpen(8192);
    expect(socket.state).toBe("open");
    expect(socket.everOpened).toBe(true);
    expect(openedNow).toHaveBeenCalledOnce();
  });

  it("negotiates on a socket that opens later, reading the subprotocol at open", () => {
    const ws = new FakeSocket();
    ws.readyState = 0;
    ws.protocol = "";
    const socket = socketFromWebSocket(ws);
    expect(ws.sent).toEqual([]);

    ws.protocol = CREDIT_SUBPROTOCOL;
    ws.readyState = 1;
    ws.emit("open");
    expect(socket.state).toBe("connecting");
    expect(ws.controls()).toEqual([{ t: "open", v: 1, window: 1024 * 1024 }]);
    ws.peerOpen(1024);
    expect(socket.state).toBe("open");
  });

  it.each([
    ["data before open", (ws: FakeSocket) => ws.receive(new Uint8Array(1))],
    ["ack before open", (ws: FakeSocket) => ws.ack(1)],
    ["a control message is not JSON", (ws: FakeSocket) => ws.receive("\u0000{")],
    ["open: window must be a positive integer", (ws: FakeSocket) => ws.peerOpen(0)],
    ["the peer speaks credit v2, this side v1", (ws: FakeSocket) => ws.peerOpen(1024, 2)],
    [
      "a second open",
      (ws: FakeSocket) => {
        ws.peerOpen(1024);
        ws.peerOpen(1024);
      },
    ],
    [
      "ack: bytes must be a non-negative integer",
      (ws: FakeSocket) => {
        ws.peerOpen(1024);
        ws.receive('\u0000{"t":"ack","bytes":-1}');
      },
    ],
  ])("closes with a protocol error on %s", async (detail, act) => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    const closed = closeInfo(socket);

    act(ws);

    const info = await closed;
    expect(info).toMatchObject({ code: 4002, reason: `Protocol error: ${detail}` });
    // A failure, not a chosen close: a relay stops at once instead of following the peer's data.
    expect(info.error).toBeInstanceOf(Error);
    expect(info.error).toMatchObject({ message: `Protocol error: ${detail}` });
    expect(socket.stats().protocolErrors).toBe(1);
  });

  it("ignores control messages of an unknown type", () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    ws.peerOpen(1024);
    ws.receive('\u0000{"t":"future","x":1}');
    expect(socket.state).toBe("open");
  });

  it("validates the credit options", () => {
    const ws = new FakeSocket();
    expect(() => socketFromWebSocket(ws, { credit: { windowBytes: 0 } })).toThrow(RangeError);
    expect(() => socketFromWebSocket(ws, { credit: { ackCoalesce: { frames: 0.5 } } })).toThrow(RangeError);
    expect(() => socketFromWebSocket(ws, { credit: { ackCoalesce: { delayMs: -1 } } })).toThrow(RangeError);
    expect(() => socketFromWebSocket(ws, { credit: JSON.parse("null") })).toThrow(TypeError);
    expect(ws.sent).toEqual([]);
  });
});

/** Sends `size`-byte messages while `whenDrained()` resolves at once; returns how many went out. */
async function sendWhileDrained(socket: PortSocket, size: number, max = 16): Promise<number> {
  let count = 0;
  while (count < max) {
    const drained = settled(socket.whenDrained());
    await Promise.resolve();
    if (!drained()) break;
    socket.send(new Uint8Array(size));
    count++;
  }
  return count;
}

const KiB = 1024;
const MiB = 1024 * KiB;

describe("WebSocket credit: sending", () => {
  it("counts what the peer has not acknowledged and wakes waiters on its acks, without timers", async () => {
    vi.useFakeTimers();
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { lowWaterBytes: 512 * 1024 });
    ws.peerOpen(1000);

    socket.send(new Uint8Array(600));
    socket.send("é");
    expect(socket.bufferedAmount).toBe(602);
    const drained = settled(socket.whenDrained());
    expect(vi.getTimerCount()).toBe(0);

    // The low-water mark is half the peer's window when that is lower than lowWaterBytes.
    ws.ack(100);
    await vi.advanceTimersByTimeAsync(0);
    expect(drained()).toBe(false);
    ws.ack(2);
    await vi.advanceTimersByTimeAsync(0);
    expect(drained()).toBe(true);
    expect(socket.bufferedAmount).toBe(500);

    ws.ack(10_000);
    expect(socket.bufferedAmount).toBe(0);
    expect(socket.stats()).toMatchObject({ acksReceived: 3, acksClamped: 1, framesSent: 2, bytesSent: 602 });
  });

  it.each([
    ["the default 1 MiB window, unset: half of it, as before", 1 * MiB, undefined, 512 * KiB],
    ["a 4 MiB window, unset: half of it", 4 * MiB, undefined, 2 * MiB],
    ["a 4 MiB window, a smaller explicit mark: the mark", 4 * MiB, 256 * KiB, 256 * KiB],
    ["a 4 MiB window, a larger explicit mark: capped at half the window", 4 * MiB, 3 * MiB, 2 * MiB],
    ["a 1 MiB window, the explicit old default: unchanged", 1 * MiB, 512 * KiB, 512 * KiB],
    ["a 64 KiB window, unset: half of it", 64 * KiB, undefined, 32 * KiB],
  ])("derives the low-water mark from the peer's window: %s", async (_, window, lowWaterBytes, mark) => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, lowWaterBytes === undefined ? {} : { lowWaterBytes });
    ws.peerOpen(window);

    socket.send(new Uint8Array(mark));
    await expect(socket.whenDrained()).resolves.toBeUndefined();
    socket.send(new Uint8Array(1));
    const drained = settled(socket.whenDrained());
    await Promise.resolve();
    expect(drained()).toBe(false);
    ws.ack(1);
    await Promise.resolve();
    expect(drained()).toBe(true);
  });

  it("treats an explicit undefined lowWaterBytes as unset", async () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { lowWaterBytes: undefined });
    ws.peerOpen(4 * MiB);
    expect(await sendWhileDrained(socket, MiB)).toBe(3);
  });

  it("keeps several large messages in flight when the peer enlarges its window and lowWaterBytes is unset", async () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    ws.peerOpen(4 * MiB);

    // Drained at <= 2 MiB unacknowledged: three 1 MiB messages go out before the producer waits.
    expect(await sendWhileDrained(socket, MiB)).toBe(3);
    expect(socket.bufferedAmount).toBe(3 * MiB);
    ws.ack(MiB);
    expect(await sendWhileDrained(socket, MiB)).toBe(1);
  });

  it("keeps one large message in flight on the default window, as before", async () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    ws.peerOpen(MiB);
    expect(await sendWhileDrained(socket, MiB)).toBe(1);
  });

  it("keeps the 512 KiB default in plain mode, whatever the credit options", async () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    const socket = socketFromWebSocket(ws, { drainPollMs: 1, credit: { windowBytes: 4 * MiB } });
    ws.bufferedAmount = 512 * KiB;
    await expect(socket.whenDrained()).resolves.toBeUndefined();
    ws.bufferedAmount = 512 * KiB + 1;
    const drained = settled(socket.whenDrained());
    await tick(10);
    expect(drained()).toBe(false);
    ws.bufferedAmount = 512 * KiB;
    await tick(10);
    expect(drained()).toBe(true);
    socket.close();
  });

  it("escapes application strings that start with U+0000 and unescapes them on receipt", () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    ws.peerOpen(1024);
    const frames: unknown[] = [];
    socket.onMessage((data) => void frames.push(data));

    socket.send("\u0000app");
    expect(ws.sent.at(-1)).toBe("\u0000\u0000app");
    expect(socket.bufferedAmount).toBe(4);

    ws.receive("\u0000\u0000app");
    ws.receive("plain");
    expect(frames).toEqual(["\u0000app", "plain"]);
    expect(socket.stats().bytesReceived).toBe(9);
  });

  it("releases credit waiters and clears the ack timer when the socket closes", async () => {
    vi.useFakeTimers();
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    ws.peerOpen(100);
    socket.onMessage(() => {});
    ws.receive(new Uint8Array(1));
    expect(vi.getTimerCount()).toBe(1);
    socket.send(new Uint8Array(1000));
    const drained = settled(socket.whenDrained());

    ws.emit("close", { code: 1006, reason: "" });
    await vi.advanceTimersByTimeAsync(0);

    expect(drained()).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    expect(socket.bufferedAmount).toBe(0);
    await expect(socket.whenDrained()).resolves.toBeUndefined();
  });
});

describe("WebSocket credit: acknowledging", () => {
  it("acknowledges a message only once every handler settled", async () => {
    vi.useFakeTimers();
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { credit: { ackCoalesce: { bytes: 1, delayMs: 0 } } });
    ws.peerOpen(1024);
    const releases: (() => void)[] = [];
    socket.onMessage(() => new Promise<void>((resolve) => releases.push(resolve)));
    socket.onMessage(() => {});

    ws.receive(new Uint8Array(10));
    await vi.advanceTimersByTimeAsync(5);
    expect(ws.controls().filter((c) => c.t === "ack")).toEqual([]);
    expect(socket.stats().heldBytes).toBe(10);

    for (const release of releases) release();
    await vi.advanceTimersByTimeAsync(0);
    expect(ws.controls().filter((c) => c.t === "ack")).toEqual([{ t: "ack", bytes: 10 }]);
    expect(socket.stats().heldBytes).toBe(0);
  });

  it("coalesces acknowledgements by bytes, by frames and by delay", async () => {
    vi.useFakeTimers();
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, {
      credit: { windowBytes: 4096, ackCoalesce: { bytes: 100, frames: 3, delayMs: 2 } },
    });
    ws.peerOpen(4096);
    socket.onMessage(() => {});
    const acks = () => ws.controls().filter((c) => c.t === "ack");

    ws.receive(new Uint8Array(60));
    ws.receive(new Uint8Array(60)); // 120 bytes: flush by bytes
    expect(acks()).toEqual([{ t: "ack", bytes: 120 }]);

    ws.receive("a");
    ws.receive("b");
    ws.receive("c"); // 3 frames: flush by frames
    expect(acks()).toHaveLength(2);
    expect(acks()[1]).toEqual({ t: "ack", bytes: 3 });

    ws.receive("tail");
    expect(acks()).toHaveLength(2);
    await vi.advanceTimersByTimeAsync(2); // the tail goes out after the delay
    expect(acks()[2]).toEqual({ t: "ack", bytes: 4 });
    expect(socket.stats()).toMatchObject({ acksSent: 3, acksCoalesced: 3, heldBytes: 0 });
    expect(vi.getTimerCount()).toBe(0);
  });
});

/**
 * A pair over a local `ws` server that selects the credit subprotocol when offered (`serverCredit`).
 * The client is Node's standard `WebSocket` (cannot pause, like a browser) or a `ws` client.
 */
async function creditPair({
  client = "standard",
  offer = true,
  serverCredit = true,
  options = {},
}: {
  client?: "standard" | "ws";
  offer?: boolean;
  serverCredit?: boolean;
  options?: FromWebSocketOptions;
} = {}): Promise<{ a: PortSocket; b: PortSocket; breakB: () => void }> {
  const server = new WebSocketServer({
    port: 0,
    host: "127.0.0.1",
    handleProtocols: (protocols) => (serverCredit && protocols.has(CREDIT_SUBPROTOCOL) ? CREDIT_SUBPROTOCOL : false),
  });
  await once(server, "listening");
  const address = server.address();
  if (typeof address !== "object" || address === null) throw new Error("The test server has no address");
  const serverSocket = new Promise<WebSocketLike>((resolve) => server.once("connection", (ws) => resolve(ws)));
  const url = `ws://127.0.0.1:${address.port}`;
  const protocols = offer ? [CREDIT_SUBPROTOCOL] : [];
  const a = socketFromWebSocket(
    client === "ws" ? new WsSocket(url, protocols) : new WebSocket(url, protocols),
    client === "ws" ? { ...options, sendWithCallback: true } : options,
  );
  const b = socketFromWebSocket(await serverSocket, { ...options, sendWithCallback: true });
  cleanups.push(
    () =>
      new Promise<void>((resolve) => {
        a.close();
        for (const ws of server.clients) ws.terminate();
        server.close(() => resolve());
      }),
  );
  await Promise.all([opened(a), opened(b)]);
  return {
    a,
    b,
    breakB() {
      for (const ws of server.clients) ws.terminate();
    },
  };
}

const tick = (ms = 20) => new Promise((resolve) => setTimeout(resolve, ms));

/** Produces 8 KiB messages into a consumer that never finishes, honouring `whenDrained()`. */
async function produceIntoStuckConsumer(offer: boolean): Promise<{ a: PortSocket; b: PortSocket; sent: number }> {
  const { a, b } = await creditPair({
    offer,
    options: { maxPendingBytes: 64 * 1024, credit: { windowBytes: 64 * 1024 } },
  });
  a.onMessage(() => new Promise<void>(() => {}));
  let sent = 0;
  for (let i = 0; i < 32 && b.state === "open"; i++) {
    const drained = await Promise.race([b.whenDrained().then(() => true), tick(50).then(() => false)]);
    if (!drained || b.state !== "open") break;
    b.send(new Uint8Array(8 * 1024));
    sent += 8 * 1024;
  }
  await tick(50);
  return { a, b, sent };
}

describe("WebSocket credit over a real socket", () => {
  it.each(["standard", "ws"] as const)(
    "a slow %s consumer stops the producer within the window, then lets it go on",
    async (client) => {
      const windowBytes = 64 * 1024;
      const frame = 8 * 1024;
      const { a, b } = await creditPair({ client, options: { credit: { windowBytes } } });
      // The server produces into the client, which holds every message until released.
      const releases: (() => void)[] = [];
      let consumed = 0;
      a.onMessage(
        (data) =>
          new Promise<void>((resolve) =>
            releases.push(() => {
              consumed += typeof data === "string" ? data.length : data.byteLength;
              resolve();
            }),
          ),
      );
      let sent = 0;
      let maxOutstanding = 0;
      const total = 1024 * 1024;
      const producing = (async () => {
        while (sent < total && b.state === "open") {
          await b.whenDrained();
          b.send(new Uint8Array(frame));
          sent += frame;
          maxOutstanding = Math.max(maxOutstanding, b.bufferedAmount);
        }
      })();

      await tick(100);
      // Stopped by credit, not by socket buffers: the 1 MiB never left the producer.
      expect(sent).toBeLessThanOrEqual(windowBytes / 2 + frame);
      expect(b.bufferedAmount).toBe(sent);
      expect(a.stats().heldBytes).toBe(sent);
      expect(a.state).toBe("open");

      const remaining = () => total - consumed;
      for (let turns = 0; turns < 10_000 && remaining() > 0; turns++) {
        for (const release of releases.splice(0)) release();
        await tick(1);
      }
      expect(consumed).toBe(total);
      await producing;
      expect(maxOutstanding).toBeLessThanOrEqual(windowBytes / 2 + frame);
      await tick(20);
      expect(b.bufferedAmount).toBe(0);
      expect(a.stats().overloadCloses).toBe(0);
      expect(b.stats().acksReceived).toBeGreaterThan(0);
    },
  );

  it("lets a producer keep several 1 MiB messages in flight against a 4 MiB window", async () => {
    const { a, b } = await creditPair({ client: "ws", options: { credit: { windowBytes: 4 * 1024 * 1024 } } });
    const releases: (() => void)[] = [];
    a.onMessage(() => new Promise<void>((resolve) => releases.push(resolve)));
    let sent = 0;
    for (let i = 0; i < 8; i++) {
      const drained = await Promise.race([b.whenDrained().then(() => true), tick(50).then(() => false)]);
      if (!drained) break;
      b.send(new Uint8Array(1024 * 1024));
      sent++;
    }
    // Low water at half the window (2 MiB): three messages before the producer waits, not one.
    expect(sent).toBe(3);
    expect(b.bufferedAmount).toBe(3 * 1024 * 1024);
    await vi.waitFor(() => expect(releases).toHaveLength(3));
    for (const release of releases.splice(0)) release();
    await vi.waitFor(() => expect(b.bufferedAmount).toBe(0));
  });

  it("keeps a standard (browser-like) socket open behind a stuck consumer by stopping the producer", async () => {
    const { a, b, sent } = await produceIntoStuckConsumer(true);
    expect(a.state).toBe("open");
    expect(sent).toBeLessThanOrEqual(32 * 1024 + 8 * 1024);
    expect(b.bufferedAmount).toBe(sent);
  });

  it("without credit, the same standard socket is closed as overloaded", async () => {
    const { a } = await produceIntoStuckConsumer(false);
    expect(a.state).toBe("closed");
    expect(a.stats().overloadCloses).toBe(1);
  });

  it("stays plain when the client does not offer the subprotocol, even if both sides pass credit", async () => {
    const { a, b } = await creditPair({ offer: false, options: { credit: { windowBytes: 1024 } } });
    const toB: unknown[] = [];
    const toA: unknown[] = [];
    b.onMessage((data) => void toB.push(data));
    a.onMessage((data) => void toA.push(data));
    a.send("\u0000raw");
    b.send(new Uint8Array(4096));
    await tick(50);
    expect(toB).toEqual(["\u0000raw"]);
    expect(toA).toHaveLength(1);
    expect(a.stats().acksSent + b.stats().acksSent).toBe(0);
  });

  it.each(["standard", "ws"] as const)(
    "fails the handshake when a %s client offers it to a server that declines (no silent mismatch)",
    async (client) => {
      await expect(creditPair({ client, serverCredit: false })).rejects.toThrow(
        /WebSocket error|socket (?:is )?closed|subprotocol/i,
      );
    },
  );

  it("carries control-looking strings and close codes in credit mode", async () => {
    const { a, b } = await creditPair({ client: "ws" });
    const toB: unknown[] = [];
    b.onMessage((data) => void toB.push(data));
    a.send('\u0000{"t":"ack","bytes":1}');
    a.send("x");
    await tick(50);
    expect(toB).toEqual(['\u0000{"t":"ack","bytes":1}', "x"]);
    expect(a.stats().acksClamped + b.stats().acksClamped).toBe(0);

    const closed = closeInfo(b);
    a.close(4001, "done");
    expect(await closed).toMatchObject({ code: 4001, reason: "done" });
  });

  it("releases a producer waiting for credit when the consumer's transport drops", async () => {
    const { a, b, breakB } = await creditPair({ client: "ws", options: { credit: { windowBytes: 1024 } } });
    b.onMessage(() => new Promise<void>(() => {}));
    a.send(new Uint8Array(4096));
    const drained = settled(a.whenDrained());
    await tick(20);
    expect(drained()).toBe(false);

    const closed = closeInfo(a);
    breakB();
    expect((await closed).code).toBe(CLOSE_CODES.abnormal);
    await tick(0);
    expect(drained()).toBe(true);
    expect(a.bufferedAmount).toBe(0);
  });
});

/** What the test servers receive: whether it is the client's credit `open`. */
function isOpenControl(data: unknown): boolean {
  return Buffer.isBuffer(data) && data.toString("utf8").startsWith('\u0000{"t":"open"');
}

describe("WebSocket credit: termination", () => {
  it("does not open on a peer open that arrives after a local close", async () => {
    const ws = new FakeSocket();
    ws.closesLater = true;
    const socket = socketFromWebSocket(ws);
    const onOpen = vi.fn<() => void>();
    socket.onOpen(onOpen);
    const opening = opened(socket);
    const rejected = opening.then(
      () => false,
      () => true,
    );

    socket.close(1000, "cancelled");
    expect(socket.state).toBe("closing");
    ws.peerOpen(1024);
    // Data and acks of the session that never started are ignored, not protocol errors.
    ws.ack(0);
    ws.receive("late");
    expect(onOpen).not.toHaveBeenCalled();
    expect(socket.everOpened).toBe(false);
    expect(socket.state).toBe("closing");

    ws.finishClose();
    expect(await rejected).toBe(true);
    expect(socket.stats().protocolErrors).toBe(0);
  });

  it("does not open on a peer open that arrives while the socket is closing", () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    const onOpen = vi.fn<() => void>();
    socket.onOpen(onOpen);
    ws.readyState = 2; // The peer started the close.
    ws.peerOpen(1024);
    expect(onOpen).not.toHaveBeenCalled();
    expect(socket.everOpened).toBe(false);
  });

  it("stops processing everything received after a protocol error and reports it as the close's error", async () => {
    const ws = new FakeSocket();
    ws.closesLater = true;
    const socket = socketFromWebSocket(ws, { credit: { ackCoalesce: { frames: 1 } } });
    const received: unknown[] = [];
    socket.onMessage((data) => void received.push(data));
    const closed = closeInfo(socket);
    ws.peerOpen(1024);
    ws.receive("before");
    ws.receive("\u0000{");
    // The socket is closing, and may still deliver what the peer sent before it saw the close.
    ws.receive("after");
    ws.receive(new Uint8Array(4));
    ws.ack(0);
    ws.peerOpen(1024);

    expect(received).toEqual(["before"]);
    expect(socket.stats()).toMatchObject({ framesReceived: 1, protocolErrors: 1, acksReceived: 0, acksSent: 1 });
    expect(ws.closeRequest).toEqual({ code: 4002, reason: "Protocol error: a control message is not JSON" });
    ws.finishClose();
    const info = await closed;
    expect(info.code).toBe(4002);
    expect(info.error).toBeInstanceOf(Error);
  });

  it("still delivers what arrives during a graceful close, in credit and in plain mode", () => {
    for (const protocol of [CREDIT_SUBPROTOCOL, ""]) {
      const ws = new FakeSocket();
      ws.protocol = protocol;
      ws.closesLater = true;
      const socket = socketFromWebSocket(ws);
      const received: unknown[] = [];
      socket.onMessage((data) => void received.push(data));
      if (protocol) ws.peerOpen(1024);
      socket.close(1000);
      ws.receive("in flight");
      expect(received).toEqual(["in flight"]);
    }
  });

  it.each([CREDIT_SUBPROTOCOL, ""])(
    "bounds in-flight handlers without pausing a closing socket (%s)",
    async (protocol) => {
      const ws = new FakeSocket();
      ws.protocol = protocol;
      ws.closesLater = true;
      const pause = vi.fn<() => void>();
      Object.assign(ws, { pause, resume() {} });
      const socket = socketFromWebSocket(ws, { maxPendingFrames: 2 });
      let release: (() => void) | undefined;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const handler = vi.fn<() => Promise<void>>(() => gate);
      socket.onMessage(handler);
      if (protocol) ws.peerOpen(1024);

      socket.close(1000);
      for (let i = 0; i < 20; i++) ws.receive("");

      expect(handler).toHaveBeenCalledTimes(2);
      expect(socket.stats()).toMatchObject({ framesReceived: 2, heldFrames: 2, overloadCloses: 0 });
      expect(pause).not.toHaveBeenCalled();
      const closed = closeInfo(socket);
      ws.finishClose();
      expect(await closed).toMatchObject({ code: 1000 });
      release?.();
    },
  );

  it("has a relay drop what follows a protocol error and close the other side at once", async () => {
    const ws = new FakeSocket();
    ws.closesLater = true;
    const socket = socketFromWebSocket(ws);
    ws.peerOpen(1024);
    const { port1, port2 } = new MessageChannel();
    const near = socketFromPort(fromNodePort(port1));
    const far = socketFromPort(fromNodePort(port2));
    cleanups.push(() => {
      near.close();
      far.close();
    });
    await Promise.all([opened(near), opened(far)]);
    const link = relay(socket, near);
    const toFar: unknown[] = [];
    far.onMessage((data) => void toFar.push(data));
    const farClosed = closeInfo(far);

    ws.receive("ok");
    ws.receive('\u0000{"t":"ack"}');
    ws.receive("must not cross");
    ws.finishClose();

    expect(await farClosed).toMatchObject({ code: 4002 });
    await link.done;
    expect(toFar).toEqual(["ok"]);
  });

  it.each(["standard", "ws"] as const)(
    "a %s client that closes before the server's open arrives never reports open",
    async (client) => {
      const server = new WebSocketServer({
        port: 0,
        host: "127.0.0.1",
        handleProtocols: (protocols) => (protocols.has(CREDIT_SUBPROTOCOL) ? CREDIT_SUBPROTOCOL : false),
      });
      await once(server, "listening");
      cleanups.push(
        () =>
          new Promise<void>((resolve) => {
            for (const peer of server.clients) peer.terminate();
            server.close(() => resolve());
          }),
      );
      // The server answers the client's open, so its open arrives after the client's socket opened.
      server.on("connection", (peer) =>
        peer.on("message", (data, isBinary) => {
          if (!isBinary && isOpenControl(data)) {
            peer.send(`\u0000${JSON.stringify({ t: "open", v: 1, window: 1024 })}`);
          }
        }),
      );
      const address = server.address();
      if (typeof address !== "object" || address === null) throw new Error("no address");
      const url = `ws://127.0.0.1:${address.port}`;
      const ws = client === "ws" ? new WsSocket(url, [CREDIT_SUBPROTOCOL]) : new WebSocket(url, [CREDIT_SUBPROTOCOL]);
      const socket = socketFromWebSocket(ws);
      const onOpen = vi.fn<() => void>();
      socket.onOpen(onOpen);
      const opening = opened(socket).then(
        () => "resolved",
        () => "rejected",
      );
      ws.addEventListener("open", () => socket.close(1000, "cancel"));
      const closed = await closeInfo(socket);

      expect(closed.code).toBe(1000);
      expect(await opening).toBe("rejected");
      expect(onOpen).not.toHaveBeenCalled();
    },
  );

  it("stops delivering at a malformed control message that shares a network write with the data after it", async () => {
    const server = new WebSocketServer({
      port: 0,
      host: "127.0.0.1",
      handleProtocols: (protocols) => (protocols.has(CREDIT_SUBPROTOCOL) ? CREDIT_SUBPROTOCOL : false),
    });
    await once(server, "listening");
    cleanups.push(
      () =>
        new Promise<void>((resolve) => {
          for (const peer of server.clients) peer.terminate();
          server.close(() => resolve());
        }),
    );
    server.on("connection", (peer) =>
      peer.on("message", (data, isBinary) => {
        if (isBinary || !isOpenControl(data)) return;
        // One write: open, a malformed control message, then two application messages.
        const raw: unknown = Reflect.get(peer, "_socket");
        if (!(raw instanceof TcpSocket)) throw new Error("ws has no underlying socket");
        raw.cork();
        peer.send(`\u0000${JSON.stringify({ t: "open", v: 1, window: 1024 })}`);
        peer.send("\u0000{");
        peer.send("must not run");
        peer.send("nor this");
        raw.uncork();
      }),
    );
    const address = server.address();
    if (typeof address !== "object" || address === null) throw new Error("no address");
    const socket = socketFromWebSocket(new WsSocket(`ws://127.0.0.1:${address.port}`, [CREDIT_SUBPROTOCOL]));
    const received: unknown[] = [];
    socket.onMessage((data) => void received.push(data));
    const info = await closeInfo(socket);

    expect(info.code).toBe(4002);
    expect(info.error).toBeInstanceOf(Error);
    expect(received).toEqual([]);
    expect(socket.stats().framesReceived).toBe(0);
  });
});

describe("WebSocket: local limit closes are failures", () => {
  it.each([CREDIT_SUBPROTOCOL, ""])(
    "stops delivering after a message over maxMessageBytes and reports 4009 with an error (protocol %j)",
    async (protocol) => {
      const ws = new FakeSocket();
      ws.protocol = protocol;
      ws.closesLater = true;
      const socket = socketFromWebSocket(ws, { maxMessageBytes: 1 });
      const received: unknown[] = [];
      socket.onMessage((data) => void received.push(data));
      const closed = closeInfo(socket);
      if (protocol) ws.peerOpen(1024);
      ws.receive("a");
      ws.receive("xx");
      // Still handed over while the socket closes: neither delivered nor acknowledged.
      ws.receive("q");
      ws.ack(0);
      expect(received).toEqual(["a"]);
      expect(ws.closeRequest).toEqual({ code: 4009, reason: "A 2-byte message exceeds maxMessageBytes (1)" });
      await tick(10);
      // The 1 ms ack timer for "a" was stopped by the failure.
      expect(ws.controls().filter((control) => control.t === "ack")).toEqual([]);
      ws.finishClose();
      const info = await closed;
      expect(info.code).toBe(4009);
      expect(info.error).toBeInstanceOf(Error);
      expect(socket.stats()).toMatchObject({ framesReceived: 2, acksReceived: 0 });
    },
  );

  it("stops delivering after the overload close and reports 4008 with an error", async () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    ws.closesLater = true;
    const socket = socketFromWebSocket(ws, { maxPendingBytes: 2 });
    const received: unknown[] = [];
    socket.onMessage((data) => {
      received.push(data);
      return new Promise<void>(() => {});
    });
    const closed = closeInfo(socket);
    ws.receive("a");
    ws.receive("bc");
    ws.receive("late");
    expect(received).toEqual(["a", "bc"]);
    expect(ws.closeRequest).toEqual({ code: 4008, reason: "Receiver fell 3 bytes behind, more than 2" });
    ws.finishClose();
    const info = await closed;
    expect(info.code).toBe(4008);
    expect(info.error).toBeInstanceOf(Error);
    expect(socket.stats()).toMatchObject({ overloadCloses: 1, protocolErrors: 0 });
  });

  it("resumes a paused socket when it fails, so the close handshake can complete", () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    ws.closesLater = true;
    const pause = vi.fn<() => void>();
    const resume = vi.fn<() => void>();
    Object.assign(ws, { pause, resume });
    const socket = socketFromWebSocket(ws, { maxPendingBytes: 2, maxMessageBytes: 4 });
    socket.onMessage(() => new Promise<void>(() => {}));
    ws.receive("ab");
    expect(pause).toHaveBeenCalledOnce();
    // What the socket had already read when it paused still arrives.
    ws.receive("too long");
    expect(ws.closeRequest?.code).toBe(4009);
    expect(resume).toHaveBeenCalledOnce();
  });

  it("has a relay finish at once after a local overload close, though the destination's consumer is stuck", async () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    ws.closesLater = true;
    const socket = socketFromWebSocket(ws, { maxPendingBytes: 4 });
    const { port1, port2 } = new MessageChannel();
    const near = socketFromPort(fromNodePort(port1), { windowBytes: 2, lowWaterBytes: 0 });
    const far = socketFromPort(fromNodePort(port2), { windowBytes: 2, lowWaterBytes: 0 });
    cleanups.push(() => {
      near.close();
      far.close();
    });
    await Promise.all([opened(near), opened(far)]);
    far.onMessage(() => new Promise<void>(() => {}));
    const link = relay(socket, near);
    const farClosed = closeInfo(far);

    // The first fills the destination; the rest wait in the relay, pending on the WebSocket adapter.
    for (const message of ["xx", "y", "z", "w"]) ws.receive(message);
    expect(ws.closeRequest?.code).toBe(4008);
    // "y" and "z" are queued in the relay; "w" arrived after the failure and was dropped.
    expect(link.stats().aToB.heldBytes).toBe(2);
    ws.finishClose();

    expect(await farClosed).toMatchObject({ code: 4008 });
    await link.done;
    expect(link.stats().aToB.heldBytes).toBe(0);
  });

  it("has a relay finish at once after a local 4009", async () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    ws.closesLater = true;
    const socket = socketFromWebSocket(ws, { maxMessageBytes: 2 });
    const { port1, port2 } = new MessageChannel();
    const near = socketFromPort(fromNodePort(port1), { windowBytes: 2, lowWaterBytes: 0 });
    const far = socketFromPort(fromNodePort(port2), { windowBytes: 2, lowWaterBytes: 0 });
    cleanups.push(() => {
      near.close();
      far.close();
    });
    await Promise.all([opened(near), opened(far)]);
    const toFar: unknown[] = [];
    far.onMessage((data) => {
      toFar.push(data);
      return new Promise<void>(() => {});
    });
    const link = relay(socket, near);
    const farClosed = closeInfo(far);
    for (const message of ["ab", "c", "toolong", "d"]) ws.receive(message);
    ws.finishClose();

    expect(await farClosed).toMatchObject({ code: 4009 });
    await link.done;
    expect(toFar).toEqual(["ab"]);
    expect(link.stats().aToB.heldBytes).toBe(0);
  });
});

/** A standard (cannot pause) socket in `protocol` mode whose receiver never settles a handler. */
function stuckReceiver(protocol: string, options: FromWebSocketOptions) {
  const ws = new FakeSocket();
  ws.protocol = protocol;
  ws.closesLater = true;
  const socket = socketFromWebSocket(ws, options);
  const received: unknown[] = [];
  socket.onMessage((data) => {
    received.push(data);
    return new Promise<void>(() => {});
  });
  if (protocol) ws.peerOpen(1024);
  return { ws, socket, received };
}

describe("WebSocket: pending message count bound", () => {
  it.each([CREDIT_SUBPROTOCOL, ""])(
    "fails a socket that cannot pause with 4008 and an error at maxPendingFrames empty messages (protocol %j)",
    async (protocol) => {
      const { ws, socket, received } = stuckReceiver(protocol, { maxPendingFrames: 3 });
      const closed = closeInfo(socket);
      ws.receive("");
      ws.receive(new Uint8Array(0));
      expect(ws.closeRequest).toBeUndefined();
      ws.receive("");
      expect(ws.closeRequest).toEqual({
        code: 4008,
        reason: "Receiver fell 3 messages behind (maxPendingFrames 3)",
      });
      // Handed over while the socket closes: not delivered, like after the byte bound.
      ws.receive("");
      expect(received).toHaveLength(3);
      ws.finishClose();
      const info = await closed;
      expect(info.code).toBe(4008);
      expect(info.error).toBeInstanceOf(Error);
      expect(socket.stats()).toMatchObject({ overloadCloses: 1, protocolErrors: 0, heldBytes: 0 });
    },
  );

  it("pauses a pausable socket in plain mode at the count and resumes once both counts are at half", async () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    const pause = vi.fn<() => void>();
    const resume = vi.fn<() => void>();
    Object.assign(ws, { pause, resume });
    const socket = socketFromWebSocket(ws, { maxPendingFrames: 4 });
    const releases: (() => void)[] = [];
    socket.onMessage(() => new Promise<void>((resolve) => releases.push(resolve)));
    for (let i = 0; i < 3; i++) ws.receive("");
    expect(pause).not.toHaveBeenCalled();
    ws.receive("");
    expect(pause).toHaveBeenCalledOnce();
    // What the socket had already read still arrives, and is delivered.
    ws.receive("");
    expect(releases).toHaveLength(5);
    expect(socket.state).toBe("open");

    // 5 pending: releasing 2 leaves 3, above half of 4; one more reaches 2.
    for (const release of releases.splice(0, 2)) release();
    await tick(0);
    expect(resume).not.toHaveBeenCalled();
    releases.shift()?.();
    await tick(0);
    expect(resume).toHaveBeenCalledOnce();
    expect(socket.stats().overloadCloses).toBe(0);
  });

  it("fails a pausable socket in credit mode at the count instead of pausing it", async () => {
    const ws = new FakeSocket();
    ws.closesLater = true;
    const pause = vi.fn<() => void>();
    const resume = vi.fn<() => void>();
    Object.assign(ws, { pause, resume });
    const socket = socketFromWebSocket(ws, { maxPendingFrames: 3 });
    const received: unknown[] = [];
    socket.onMessage((data) => {
      received.push(data);
      return new Promise<void>(() => {});
    });
    const closed = closeInfo(socket);
    ws.peerOpen(1024);
    for (let i = 0; i < 4; i++) ws.receive("");
    expect(pause).not.toHaveBeenCalled();
    expect(ws.closeRequest).toEqual({ code: 4008, reason: "Receiver fell 3 messages behind (maxPendingFrames 3)" });
    expect(received).toHaveLength(3);
    expect(socket.stats()).toMatchObject({ heldFrames: 3, heldBytes: 0 });
    ws.finishClose();
    const info = await closed;
    expect(info.code).toBe(4008);
    expect(info.error).toBeInstanceOf(Error);
    expect(socket.stats().overloadCloses).toBe(1);
  });

  it("fails a credit-mode socket paused for bytes once the count is reached too", () => {
    const ws = new FakeSocket();
    ws.closesLater = true;
    const pause = vi.fn<() => void>();
    const resume = vi.fn<() => void>();
    Object.assign(ws, { pause, resume });
    const socket = socketFromWebSocket(ws, {
      maxPendingBytes: 2,
      maxPendingFrames: 3,
      credit: { windowBytes: 1 },
    });
    socket.onMessage(() => new Promise<void>(() => {}));
    ws.peerOpen(1024);
    // A peer ignoring its 1-byte credit: 2 bytes were pending ahead of "c", so the socket pauses.
    ws.receive("ab");
    ws.receive("c");
    expect(pause).toHaveBeenCalledOnce();
    expect(ws.closeRequest).toBeUndefined();
    // Read before the pause took effect: the third pending message fails the socket.
    ws.receive("");
    expect(ws.closeRequest?.code).toBe(4008);
    expect(resume).toHaveBeenCalledOnce();
    expect(socket.stats().overloadCloses).toBe(1);
  });

  it("releases the count as handlers settle, so a slow consumer that catches up is never closed", async () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    const socket = socketFromWebSocket(ws, { maxPendingFrames: 3 });
    const releases: (() => void)[] = [];
    socket.onMessage(() => new Promise<void>((resolve) => releases.push(resolve)));
    for (let i = 0; i < 100; i++) {
      ws.receive("");
      ws.receive("");
      for (const release of releases.splice(0)) release();
      await tick(0);
    }
    expect(socket.state).toBe("open");
    expect(socket.stats()).toMatchObject({ framesReceived: 200, overloadCloses: 0 });
  });

  it("leaves non-empty traffic to the byte bound under the default", () => {
    const { ws, socket } = stuckReceiver("", {});
    // 16384 pending 32-byte messages: 512 KiB, under both default bounds.
    const message = new Uint8Array(32);
    for (let i = 0; i < 16_384; i++) ws.receive(message);
    expect(socket.state).toBe("open");
    expect(socket.stats()).toMatchObject({ heldBytes: 512 * 1024, overloadCloses: 0 });
  });
});

/** A control message of exactly `bytes` (ASCII), padded with an extra field. */
function padded(fields: object, bytes: number): string {
  const base = `\u0000${JSON.stringify({ ...fields, pad: "" })}`;
  return `\u0000${JSON.stringify({ ...fields, pad: "x".repeat(bytes - base.length) })}`;
}

describe("WebSocket credit: control message limit", () => {
  it.each([
    ["an unknown control message before open", false, { t: "future" }],
    ["an open", false, { t: "open", v: 1, window: 1024 }],
    ["an unknown control message after open", true, { t: "future" }],
    ["an ack", true, { t: "ack", bytes: 0 }],
  ])("fails on %s over the limit, before parsing it", (_name, open, fields) => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    if (open) ws.peerOpen(1024);
    const parse = vi.spyOn(JSON, "parse");
    ws.receive(padded(fields, MAX_CONTROL_MESSAGE_BYTES + 1));
    expect(parse).not.toHaveBeenCalled();
    parse.mockRestore();
    expect(socket.state).toBe("closed");
    expect(ws.closeRequest).toEqual({
      code: 4002,
      reason: `Protocol error: a control message over ${MAX_CONTROL_MESSAGE_BYTES} bytes`,
    });
  });

  it("accepts a control message of exactly the limit, and counts UTF-8 bytes, not characters", () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    ws.receive(padded({ t: "future" }, MAX_CONTROL_MESSAGE_BYTES));
    ws.peerOpen(1024);
    expect(socket.state).toBe("open");
    // 600 two-byte characters: under the limit in UTF-16 units, over it in bytes.
    ws.receive(`\u0000${JSON.stringify({ t: "future", pad: "é".repeat(600) })}`);
    expect(socket.state).toBe("closed");
    expect(socket.stats().protocolErrors).toBe(1);
  });

  it("does not apply the application's maxMessageBytes to control messages", async () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { maxMessageBytes: 1, credit: { ackCoalesce: { frames: 1 } } });
    socket.onMessage(() => {});
    ws.peerOpen(1024);
    expect(socket.state).toBe("open");
    ws.receive("x");
    expect(ws.controls().map((control) => control.t)).toEqual(["open", "ack"]);
    ws.ack(0);
    expect(socket.state).toBe("open");
    ws.receive("xy");
    expect(ws.closeRequest?.code).toBe(4009);

    // Over a real socket too, with a one-byte application limit on both ends.
    const { a, b } = await creditPair({ options: { maxMessageBytes: 1 } });
    const toB: unknown[] = [];
    b.onMessage((data) => void toB.push(data));
    a.send("z");
    await tick(30);
    expect(toB).toEqual(["z"]);
    expect(a.bufferedAmount).toBe(0);
  });

  it("closes a standard socket that receives an oversized control message, whatever maxMessageBytes says", async () => {
    const server = new WebSocketServer({
      port: 0,
      host: "127.0.0.1",
      handleProtocols: (protocols) => (protocols.has(CREDIT_SUBPROTOCOL) ? CREDIT_SUBPROTOCOL : false),
    });
    await once(server, "listening");
    cleanups.push(
      () =>
        new Promise<void>((resolve) => {
          for (const peer of server.clients) peer.terminate();
          server.close(() => resolve());
        }),
    );
    server.on("connection", (peer) => {
      peer.send(`\u0000${JSON.stringify({ t: "open", v: 1, window: 1024 * 1024 })}`);
      peer.send(`\u0000${JSON.stringify({ t: "future", pad: "x".repeat(32 * 1024) })}`);
    });
    const address = server.address();
    if (typeof address !== "object" || address === null) throw new Error("no address");
    const socket = socketFromWebSocket(new WebSocket(`ws://127.0.0.1:${address.port}`, [CREDIT_SUBPROTOCOL]), {
      maxMessageBytes: 64 * 1024,
    });
    const info = await closeInfo(socket);
    expect(info.code).toBe(4002);
    expect(info.reason).toBe(`Protocol error: a control message over ${MAX_CONTROL_MESSAGE_BYTES} bytes`);
    expect(socket.stats().framesReceived).toBe(0);
  });
});

describe("WebSocket credit: overload rule", () => {
  it("lets a sender that waited for drain send one message larger than the window", async () => {
    const { a, b } = await creditPair({ options: { credit: { windowBytes: 256 * 1024 } } });
    let release: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const sizes: number[] = [];
    a.onMessage((data) => {
      sizes.push(typeof data === "string" ? data.length : data.byteLength);
      return gate;
    });
    // 1 MiB is the default maxPendingBytes; 4 MiB is far beyond every bound but the message itself.
    for (const size of [1024 * 1024, 4 * 1024 * 1024]) {
      await b.whenDrained();
      b.send(new Uint8Array(size));
      await tick(50);
      expect(a.state).toBe("open");
      if (size === 1024 * 1024) {
        release?.();
        await tick(30);
      }
    }
    expect(a.stats().overloadCloses).toBe(0);
    expect(sizes).toEqual([1024 * 1024, 4 * 1024 * 1024]);
  });

  it("still closes a standard socket whose peer ignores its credit", () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { maxPendingBytes: 1024, credit: { windowBytes: 1024 } });
    socket.onMessage(() => new Promise<void>(() => {}));
    ws.peerOpen(1024);
    // One huge message is legal whatever its size; the bound applies to what is pending ahead of it.
    ws.receive(new Uint8Array(64 * 1024));
    expect(socket.state).toBe("open");
    ws.receive(new Uint8Array(1));
    expect(ws.closeRequest).toEqual({
      code: CLOSE_CODES.overloaded,
      reason: "Receiver fell 65537 bytes behind, more than 2048",
    });
    expect(socket.stats().overloadCloses).toBe(1);
  });

  it("checks what was pending ahead of each message against the larger of maxPendingBytes and twice the window", () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { maxPendingBytes: 1024, credit: { windowBytes: 1024 } });
    socket.onMessage(() => new Promise<void>(() => {}));
    ws.peerOpen(1024);
    ws.receive(new Uint8Array(1500)); // 0 ahead
    ws.receive(new Uint8Array(500)); // 1500 ahead
    expect(socket.state).toBe("open");
    ws.receive(new Uint8Array(1)); // 2000 ahead
    expect(socket.state).toBe("open");
    ws.receive(new Uint8Array(1)); // 2001 ahead
    expect(socket.state).toBe("open");
    ws.receive(new Uint8Array(100)); // 2002 ahead
    expect(socket.state).toBe("open");
    ws.receive(new Uint8Array(1)); // 2102 ahead: past 2048
    expect(socket.state).toBe("closed");
  });

  it("is unchanged in plain mode: the message just received counts", () => {
    const ws = new FakeSocket();
    ws.protocol = "";
    const socket = socketFromWebSocket(ws, { maxPendingBytes: 1024 });
    socket.onMessage(() => new Promise<void>(() => {}));
    ws.receive(new Uint8Array(1024));
    expect(ws.closeRequest).toEqual({
      code: CLOSE_CODES.overloaded,
      reason: "Receiver fell 1024 bytes behind, more than 1024",
    });
  });
});

describe("relay into a WebSocket with a smaller credit window", () => {
  it("does not forward a frame to a credit socket that was already past its window when the relay was created", async () => {
    const windowBytes = 16 * 1024;
    const { a, b } = await creditPair({ options: { maxPendingBytes: windowBytes, credit: { windowBytes } } });
    const releases: (() => void)[] = [];
    const received: number[] = [];
    a.onMessage((data) => {
      received.push(typeof data === "string" ? -1 : data.byteLength);
      return new Promise<void>((resolve) => releases.push(resolve));
    });
    // A legal message larger than the window, sent on the WebSocket adapter before any relay exists.
    await b.whenDrained();
    b.send(new Uint8Array(2 * windowBytes));
    await tick(30);
    expect(a.state).toBe("open");
    expect(b.bufferedAmount).toBe(2 * windowBytes);

    const { port1, port2 } = new MessageChannel();
    const source = socketFromPort(fromNodePort(port1));
    const near = socketFromPort(fromNodePort(port2));
    cleanups.push(() => {
      source.close();
      near.close();
    });
    await Promise.all([opened(source), opened(near)]);
    const link = relay(near, b);
    await source.whenDrained();
    source.send(new Uint8Array(8 * 1024));
    await tick(30);
    // Before the fix the relay forwarded it at once and the standard socket closed with 4008.
    expect(a.state).toBe("open");
    expect(link.stats().aToB).toMatchObject({ frames: 0, heldBytes: 8 * 1024 });

    for (let turns = 0; turns < 200 && received.length < 2; turns++) {
      for (const release of releases.splice(0)) release();
      await tick(1);
    }
    for (const release of releases.splice(0)) release();
    expect(received).toEqual([2 * windowBytes, 8 * 1024]);
    expect(a.state).toBe("open");
    expect(a.stats().overloadCloses).toBe(0);
    expect(link.stats().aToB).toMatchObject({ frames: 1, heldBytes: 0 });
  });

  it("stops forwarding at the destination's window, holds the source, and delivers everything once it drains", async () => {
    const windowBytes = 16 * 1024;
    const frame = 8 * 1024;
    const frames = 32;
    const { a, b } = await creditPair({ options: { maxPendingBytes: windowBytes, credit: { windowBytes } } });
    // The source is a port socket with the default 1 MiB window, much larger than the destination's.
    const { port1, port2 } = new MessageChannel();
    const source = socketFromPort(fromNodePort(port1));
    const near = socketFromPort(fromNodePort(port2));
    cleanups.push(() => {
      source.close();
      near.close();
    });
    await Promise.all([opened(source), opened(near)]);
    const link = relay(near, b);

    // `a` is a standard socket (cannot pause): before the fix the relay drove it to 4008.
    const releases: (() => void)[] = [];
    const received: number[] = [];
    a.onMessage((data) => {
      received.push(typeof data === "string" ? -1 : data[0]);
      return new Promise<void>((resolve) => releases.push(resolve));
    });
    let sent = 0;
    const producing = (async () => {
      for (let i = 0; i < frames && source.state === "open"; i++) {
        await source.whenDrained();
        source.send(new Uint8Array(frame).fill(i));
        sent++;
      }
    })();

    await tick(100);
    expect(a.state).toBe("open");
    // The relay put at most half the destination's window plus one frame on it, and held the rest.
    expect(link.stats().aToB.bytes).toBeLessThanOrEqual(windowBytes / 2 + frame);
    expect(b.bufferedAmount).toBeLessThanOrEqual(windowBytes / 2 + frame);
    expect(link.stats().aToB.yields).toBe(0);
    // The rest waits in the relay, in order, with the source's acknowledgements held.
    expect(link.stats().aToB.heldBytes).toBe(sent * frame - link.stats().aToB.bytes);
    expect(link.stats().aToB.heldBytes).toBeGreaterThan(0);
    expect(source.bufferedAmount).toBeGreaterThanOrEqual(link.stats().aToB.heldBytes);

    for (let turns = 0; turns < 2000 && received.length < frames; turns++) {
      for (const release of releases.splice(0)) release();
      await tick(1);
    }
    for (const release of releases.splice(0)) release();
    await producing;
    expect(received).toEqual(Array.from({ length: frames }, (_, i) => i));
    expect(a.state).toBe("open");
    expect(a.stats().overloadCloses).toBe(0);
    await tick(30);
    expect(source.bufferedAmount).toBe(0);
  });
});
