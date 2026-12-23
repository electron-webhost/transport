// @vitest-environment node
import { afterEach, describe, expect, it, vi } from "vitest";
import { WebSocket as WsSocket } from "ws";

import { CLOSE_CODES, frameBytes, type PortSocketCloseInfo } from "./socket.ts";
import { socketFromWebSocket, sendableCloseCode, type FromWebSocketOptions, type WebSocketLike } from "./web-socket.ts";

type Listener = (event: never) => void;

/** A socket the test controls: `bufferedAmount` is set by hand, events are emitted by hand. */
class FakeSocket implements WebSocketLike {
  readyState = 1;
  bufferedAmount = 0;
  binaryType = "blob";
  sent: (string | Uint8Array)[] = [];
  readonly #listeners = new Map<string, Set<Listener>>();

  send(data: string | Uint8Array): void {
    this.sent.push(data);
  }

  close(code?: number, reason?: string): void {
    this.readyState = 3;
    this.emit("close", { code: code ?? 1005, reason: reason ?? "" });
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
}

/** The shape of `ws`: pausable, and `send(data, options, callback)` calling back once per write. */
class FakeWsSocket extends FakeSocket {
  callbacks: ((error?: Error) => void)[] = [];
  pause(): void {}
  resume(): void {}
  override send(data: string | Uint8Array, _options?: object, callback?: (error?: Error) => void): void {
    this.sent.push(data);
    if (callback) this.callbacks.push(callback);
  }
}

afterEach(() => {
  vi.useRealTimers();
});

function settled(promise: Promise<unknown>): () => boolean {
  let done = false;
  void promise.then(() => (done = true));
  return () => done;
}

describe("WebSocket drain: one shared, on-demand check", () => {
  it("runs no timer while nobody waits, one timer for any number of waiters, none after they settle", async () => {
    vi.useFakeTimers();
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { lowWaterBytes: 100, drainPollMs: 5 });
    ws.bufferedAmount = 1000;
    expect(vi.getTimerCount()).toBe(0);

    const waits = Array.from({ length: 50 }, () => settled(socket.whenDrained()));
    expect(vi.getTimerCount()).toBe(1);
    await vi.advanceTimersByTimeAsync(20);
    expect(waits.some((done) => done())).toBe(false);
    expect(vi.getTimerCount()).toBe(1);

    ws.bufferedAmount = 100;
    await vi.advanceTimersByTimeAsync(5);
    expect(waits.every((done) => done())).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("resolves every waiter on close and clears the timer", async () => {
    vi.useFakeTimers();
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws);
    ws.bufferedAmount = 10 * 1024 * 1024;
    const waits = [settled(socket.whenDrained()), settled(socket.whenDrained())];

    ws.emit("close", { code: 1006, reason: "" });
    await vi.advanceTimersByTimeAsync(0);

    expect(waits.every((done) => done())).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    await expect(socket.whenDrained()).resolves.toBeUndefined();
  });

  it("uses ws's send callback instead of polling when told to", async () => {
    vi.useFakeTimers();
    const ws = new FakeWsSocket();
    const socket = socketFromWebSocket(ws, { lowWaterBytes: 100, sendWithCallback: true });
    socket.send(new Uint8Array(500));
    socket.send(new Uint8Array(500));
    ws.bufferedAmount = 1000;

    const drained = settled(socket.whenDrained());
    expect(vi.getTimerCount()).toBe(0);

    ws.bufferedAmount = 500;
    ws.callbacks[0]();
    await vi.advanceTimersByTimeAsync(0);
    expect(drained()).toBe(false);

    ws.bufferedAmount = 0;
    ws.callbacks[1]();
    await vi.advanceTimersByTimeAsync(0);
    expect(drained()).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("falls back to polling when no write is in flight but the buffer is still full", async () => {
    vi.useFakeTimers();
    const ws = new FakeWsSocket();
    const socket = socketFromWebSocket(ws, { lowWaterBytes: 100, drainPollMs: 5, sendWithCallback: true });
    socket.send("x");
    ws.bufferedAmount = 1000; // e.g. frames written to the socket outside the socket
    const drained = settled(socket.whenDrained());
    ws.callbacks[0]();
    expect(vi.getTimerCount()).toBe(1);

    ws.bufferedAmount = 0;
    await vi.advanceTimersByTimeAsync(5);
    expect(drained()).toBe(true);
  });

  it.each<[string, FromWebSocketOptions, boolean]>([
    ["sendWithCallback: false on a ws-shaped socket", { sendWithCallback: false }, false],
    ["the default on a ws-shaped socket", {}, false],
    ["sendWithCallback: true on a ws-shaped socket", { sendWithCallback: true }, true],
  ])("honours %s", (_name, options, expectCallback) => {
    const ws = new FakeWsSocket();
    const socket = socketFromWebSocket(ws, options);
    socket.send("x");
    expect(ws.callbacks.length > 0).toBe(expectCallback);
  });

  it("uses the callback form when told to, even on a socket that does not look like ws", () => {
    const ws = new FakeSocket();
    const calls: unknown[][] = [];
    ws.send = (...args: unknown[]) => void calls.push(args);
    const socket = socketFromWebSocket(ws, { sendWithCallback: true });
    socket.send("x");
    expect(calls[0]).toHaveLength(3);
    expect(typeof calls[0][2]).toBe("function");
  });

  it("polls by default for a ws-shaped socket whose three-argument send never calls back", async () => {
    vi.useFakeTimers();
    const ws = new FakeSocket();
    // Pausable, with a three-parameter `send` that is not `ws`'s: the third argument is no callback.
    Object.assign(ws, { pause() {}, resume() {} });
    // oxlint-disable-next-line no-unused-vars -- the declared arity is the point
    ws.send = (data: string | Uint8Array, _isBinary?: boolean, _compress?: boolean) => {
      ws.bufferedAmount += frameBytes(data);
      setTimeout(() => (ws.bufferedAmount = 0), 10);
    };
    expect(ws.send.length).toBe(3);
    const socket = socketFromWebSocket(ws, { lowWaterBytes: 0, drainPollMs: 5 });
    socket.send(new Uint8Array(100));
    const drained = settled(socket.whenDrained());

    await vi.advanceTimersByTimeAsync(40);
    expect(ws.bufferedAmount).toBe(0);
    expect(drained()).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("does not use the callback form on a standard-shaped socket by default", () => {
    const ws = new FakeSocket();
    const calls: unknown[][] = [];
    ws.send = (...args: unknown[]) => void calls.push(args);
    socketFromWebSocket(ws).send("x");
    expect(calls[0]).toEqual(["x"]);
  });
});

describe("WebSocket adapter options", () => {
  it.each<[string, FromWebSocketOptions]>([
    ["a zero poll interval", { drainPollMs: 0 }],
    ["a NaN poll interval", { drainPollMs: Number.NaN }],
    ["a negative low-water mark", { lowWaterBytes: -1 }],
    ["a fractional low-water mark", { lowWaterBytes: 0.5 }],
    ["a zero maxPendingBytes", { maxPendingBytes: 0 }],
    ["an infinite maxPendingBytes", { maxPendingBytes: Number.POSITIVE_INFINITY }],
    ["a zero maxPendingFrames", { maxPendingFrames: 0 }],
    ["a fractional maxPendingFrames", { maxPendingFrames: 1.5 }],
    ["a NaN maxPendingFrames", { maxPendingFrames: Number.NaN }],
    ["a negative maxMessageBytes", { maxMessageBytes: -1 }],
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- deliberately the wrong type
    ["a non-boolean sendWithCallback", { sendWithCallback: "yes" as unknown as boolean }],
  ])("throws synchronously on %s, before touching the socket", (_name, options) => {
    const ws = new FakeSocket();
    expect(() => socketFromWebSocket(ws, options)).toThrow(/must/);
    expect(ws.binaryType).toBe("blob");
  });
});

describe("WebSocket adapter stats", () => {
  it("counts frames, bytes, held bytes and drain time", async () => {
    const ws = new FakeSocket();
    const socket = socketFromWebSocket(ws, { lowWaterBytes: 0, drainPollMs: 5 });
    let release: (() => void) | undefined;
    socket.onMessage(() => new Promise<void>((resolve) => (release = resolve)));

    socket.send("héllo");
    socket.send(new Uint8Array(4));
    ws.emit("message", { data: new Uint8Array(7).buffer });
    expect(socket.stats()).toMatchObject({
      framesSent: 2,
      bytesSent: 10,
      framesReceived: 1,
      bytesReceived: 7,
      heldBytes: 7,
      heldFrames: 1,
    });

    release?.();
    await Promise.resolve();
    await Promise.resolve();
    expect(socket.stats()).toMatchObject({ heldBytes: 0, heldFrames: 0 });

    ws.bufferedAmount = 1;
    const drained = socket.whenDrained();
    await new Promise((resolve) => setTimeout(resolve, 30));
    ws.bufferedAmount = 0;
    await drained;
    expect(socket.stats().drainWaitMs).toBeGreaterThanOrEqual(25);
  });

  it("counts an overload close once", () => {
    const ws = new FakeSocket();
    ws.close = () => {
      ws.readyState = 2; // closing: the close event comes later
    };
    const socket = socketFromWebSocket(ws, { maxPendingBytes: 8 });
    socket.onMessage(() => new Promise<void>(() => {}));
    for (let i = 0; i < 4; i++) ws.emit("message", { data: new Uint8Array(8).buffer });
    expect(socket.stats().overloadCloses).toBe(1);
  });
});

describe("WebSocket adapter connection failure", () => {
  it("closes on an error while connecting even if no close event follows (Node 22)", () => {
    const ws = new FakeSocket();
    ws.readyState = 0;
    const socket = socketFromWebSocket(ws);
    const closes: unknown[] = [];
    socket.onClose((info) => closes.push(info));
    const error = new Error("connect ECONNREFUSED");

    ws.emit("error", { error });

    expect(socket.state).toBe("closed");
    expect(closes).toEqual([{ code: CLOSE_CODES.abnormal, reason: "", error }]);
  });

  it("reports a refused connection from a standard client", async () => {
    const socket = socketFromWebSocket(new WebSocket("ws://127.0.0.1:1"));
    const info = await new Promise<PortSocketCloseInfo>((resolve) => socket.onClose(resolve));
    expect(info.code).toBe(CLOSE_CODES.abnormal);
    expect(info.error).toBeInstanceOf(Error);
  });

  it("reports the cause of a refused connection from a ws client", async () => {
    const socket = socketFromWebSocket(new WsSocket("ws://127.0.0.1:1"));
    const info = await new Promise<PortSocketCloseInfo>((resolve) => socket.onClose(resolve));
    expect(info).toMatchObject({ code: CLOSE_CODES.abnormal, error: { code: "ECONNREFUSED" } });
  });
});

describe("sendableCloseCode", () => {
  it("treats a close without a code (1005) as normal", () => {
    expect(sendableCloseCode(1005)).toBe(CLOSE_CODES.normal);
  });

  it("maps the protocol error code to 4002", () => {
    expect(sendableCloseCode(CLOSE_CODES.protocolError)).toBe(4002);
  });
});
