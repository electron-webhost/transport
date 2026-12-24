// @vitest-environment node
/**
 * Deterministic simulation: the real sockets and relay over fake transports, with every message
 * delivery, timer, handler and close under one seeded scheduler. A seed picks a topology (one to
 * three links, joined by relays), its options and the order of events, so a failure replays
 * exactly: `SIM_SEED=<seed> pnpm vitest run --project port-socket simulation`.
 * `SIM_RUNS` explores that many seeds, from `SIM_SEED` on. The default run is always the same;
 * the weekly soak workflow explores fresh seeds.
 */
import { afterEach, describe, expect, it, vi } from "vitest";

import { type PortFrame, type PortLike, socketFromPort } from "./message-port.ts";
import { type Relay, relay } from "./relay.ts";
import { frameBytes, type PortSocket, type PortSocketCloseInfo } from "./socket.ts";
import { CREDIT_SUBPROTOCOL, socketFromWebSocket, type WebSocketLike } from "./web-socket.ts";

const RUNS = Number(process.env.SIM_RUNS ?? (process.env.SIM_SEED ? 1 : 2000));
const FIRST_SEED = Number(process.env.SIM_SEED ?? 1);
const MAX_STEPS = 20_000;
/** Timers further away than this fire only once nothing else can happen. */
const SOON_MS = 50;

const turn = globalThis.setImmediate;
/** Lets every promise reaction run. */
const settle = () => new Promise<void>((resolve) => turn(resolve));

type Data = string | Uint8Array;

class Random {
  #state: number;
  constructor(seed: number) {
    this.#state = Math.imul(seed, 0x9e3779b1) >>> 0;
  }
  next(): number {
    this.#state = (this.#state + 0x6d2b79f5) >>> 0;
    let x = this.#state;
    x = Math.imul(x ^ (x >>> 15), x | 1);
    x ^= x + Math.imul(x ^ (x >>> 7), x | 61);
    return ((x ^ (x >>> 14)) >>> 0) / 2 ** 32;
  }
  below(limit: number): number {
    return Math.floor(this.next() * limit);
  }
  chance(probability: number): boolean {
    return this.next() < probability;
  }
  pick<T>(values: readonly T[]): T {
    return values[this.below(values.length)];
  }
}

interface Source {
  name: string;
  weight: number;
  enabled: () => boolean;
  run: () => void;
}

/** The scheduler: owns the clock, the timers and everything else that may happen next. */
class World {
  readonly random: Random;
  readonly trace: string[] = [];
  readonly timers = new Map<number, { due: number; callback: () => void; every?: number }>();
  /** WebSocket closes the peer never answered. */
  closeTimeouts = 0;
  #sources: Source[] = [];
  #clock = 0;
  #nextTimer = 1;

  constructor(seed: number) {
    this.random = new Random(seed);
    const setTimer = (callback: () => void, ms = 0) => {
      this.timers.set(this.#nextTimer, { due: this.#clock + ms, callback });
      return this.#nextTimer++;
    };
    const clear = (id: number | undefined) => {
      if (id !== undefined) this.timers.delete(id);
    };
    vi.stubGlobal("setTimeout", setTimer);
    vi.stubGlobal("clearTimeout", clear);
    vi.stubGlobal("setImmediate", (callback: () => void) => this.once("turn", callback));
    vi.stubGlobal("performance", { now: () => this.#clock });
  }

  /** Something that can happen whenever `enabled`, with a weight of its own so some runs starve it. */
  source(name: string, enabled: () => boolean, run: () => void): void {
    this.#sources.push({ name, enabled, run, weight: this.random.pick([0.03, 1, 1, 10]) });
  }

  /** Something that happens once, some time from now. */
  once(name: string, run: () => void): void {
    const source: Source = {
      name,
      weight: this.random.pick([0.1, 1, 10]),
      enabled: () => true,
      run: () => {
        this.#sources.splice(this.#sources.indexOf(source), 1);
        run();
      },
    };
    this.#sources.push(source);
  }

  #timer(within: number): Source[] {
    let first: [number, { due: number; callback: () => void }] | undefined;
    for (const entry of this.timers) if (!first || entry[1].due < first[1].due) first = entry;
    if (!first || first[1].due > this.#clock + within) return [];
    const [id, { due, callback }] = first;
    return [
      {
        name: "timer",
        weight: 1,
        enabled: () => true,
        run: () => {
          this.timers.delete(id);
          this.#clock = Math.max(this.#clock, due);
          callback();
        },
      },
    ];
  }

  /** Runs until nothing can happen any more, calling `check` after every step. */
  async run(check: () => void): Promise<void> {
    await settle();
    for (let step = 0; step < MAX_STEPS; step++) {
      let ready = [...this.#sources.filter((source) => source.enabled()), ...this.#timer(SOON_MS)];
      if (ready.length === 0) ready = this.#timer(Infinity);
      if (ready.length === 0) return;
      let at = this.random.next() * ready.reduce((sum, { weight }) => sum + weight, 0);
      const source = ready.find(({ weight }) => (at -= weight) < 0) ?? ready[ready.length - 1];
      this.trace.push(source.name);
      this.#clock += this.random.next() * 0.3;
      source.run();
      await settle();
      check();
    }
    throw new Error(`Still busy after ${MAX_STEPS} steps`);
  }
}

interface Link {
  a: PortSocket;
  b: PortSocket;
  kind: LinkKind;
  /** The most a sender that waits for `whenDrained()` leaves unacknowledged, its last frame aside. */
  lowWater: { a: number; b: number };
  /** The transport dies: what is under way may or may not still arrive. */
  cut: () => void;
}
type LinkKind = "port" | "credit" | "plain";

/** A `MessageChannel`: ordered, and what was posted before a close still arrives. */
function portChannel(world: World, name: string): { ports: [PortLike, PortLike]; cut: () => void } {
  const ends = [0, 1].map(() => ({
    inbox: [] as (PortFrame | "closed")[],
    message: new Set<(data: unknown) => void>(),
    close: new Set<() => void>(),
    started: false,
    closed: false,
  }));
  const ports = ends.map((end, side): PortLike => {
    const peer = ends[1 - side];
    world.source(
      `${name} to ${"ab"[side]}`,
      () => end.started && end.inbox.length > 0,
      () => {
        const frame = end.inbox.shift();
        if (frame === "closed") {
          end.closed = true;
          end.inbox = [];
          for (const handler of end.close) handler();
        } else for (const handler of end.message) handler(structuredClone(frame));
      },
    );
    return {
      postMessage(frame) {
        if (!end.closed && !peer.closed) peer.inbox.push(frame);
      },
      onMessage(handler) {
        end.message.add(handler);
        return () => end.message.delete(handler);
      },
      onClose(handler) {
        end.close.add(handler);
        return () => end.close.delete(handler);
      },
      start: () => (end.started = true),
      close() {
        if (end.closed) return;
        end.closed = true;
        end.inbox = ["closed"];
        if (!peer.closed) peer.inbox.push("closed");
      },
    };
  });
  const cut = () => {
    for (const end of ends)
      if (!end.closed) end.inbox.splice(world.random.below(end.inbox.length + 1), Infinity, "closed");
  };
  return { ports: [ports[0], ports[1]], cut };
}

type WireMessage = { data: Data } | { code: number; reason: string };

/** Messages the network holds for a peer that is not reading. */
const NETWORK_MESSAGES = 3;

/** One end of a WebSocket: a send buffer, the wire, the closing handshake and, like `ws`, `pause()`. */
class SimSocket implements WebSocketLike {
  readyState: number;
  bufferedAmount = 0;
  binaryType = "blob";
  peer!: SimSocket;
  pause?: () => void;
  resume?: () => void;
  readonly protocol: string;
  readonly #world: World;
  readonly #listeners = new Map<string, Set<(event: never) => void>>();
  #buffer: { message: WireMessage; sent?: () => void }[] = [];
  #inbox: WireMessage[] = [];
  #paused = false;
  /** Messages already read when `pause()` was called: they are still emitted. */
  #slack = 0;
  #closeReceived: { code: number; reason: string } | undefined;
  #closeSent = false;
  #dead = false;
  #closeTimer: ReturnType<typeof setTimeout> | undefined;

  constructor(
    world: World,
    name: string,
    options: { protocol: string; pausable: boolean; connects: boolean; mute: boolean },
  ) {
    this.#world = world;
    this.protocol = options.protocol;
    this.readyState = options.connects ? 0 : 1;
    if (options.pausable) {
      this.pause = () => {
        this.#paused = true;
        this.#slack = world.random.below(3);
      };
      this.resume = () => (this.#paused = false);
    }
    world.source(
      `${name} connects`,
      () => this.readyState === 0 && !this.#dead && !options.mute,
      () => {
        this.readyState = 1;
        this.#emit("open", {});
      },
    );
    world.source(
      `${name} writes`,
      () =>
        this.readyState !== 0 &&
        this.readyState !== 3 &&
        !this.#dead &&
        this.#buffer.length > 0 &&
        // A peer that stopped reading pushes back once the network is full.
        (!this.peer.#paused || this.peer.#inbox.length < NETWORK_MESSAGES),
      () => {
        const { message, sent } = this.#buffer.shift()!;
        if ("data" in message) this.bufferedAmount -= frameBytes(message.data);
        else this.#closeSent = true;
        this.peer.#inbox.push(message);
        sent?.();
      },
    );
    world.source(
      `${name} reads`,
      () =>
        (this.readyState === 1 || this.readyState === 2) &&
        this.#inbox.length > 0 &&
        this.#closeReceived === undefined &&
        (!this.#paused || this.#slack > 0),
      () => {
        if (this.#paused) this.#slack--;
        const message = this.#inbox.shift()!;
        if ("data" in message) {
          const { data } = message;
          this.#emit("message", { data: typeof data === "string" ? data : new Uint8Array(data).buffer });
          return;
        }
        this.#closeReceived = message;
        if (this.readyState === 1) this.close(message.code, message.reason);
      },
    );
    world.source(
      `${name} closes`,
      () => this.readyState !== 3 && (this.#dead || (this.#closeReceived !== undefined && this.#closeSent)),
      () => {
        this.readyState = 3;
        clearTimeout(this.#closeTimer);
        const { code, reason } = this.#closeReceived ?? { code: 1006, reason: "" };
        if (code === 1006) this.#emit("error", {});
        this.#emit("close", { code, reason });
      },
    );
  }

  send(data: Data, _options?: unknown, sent?: () => void): void {
    if (this.readyState === 0) throw new Error("connecting");
    if (this.readyState !== 1) return;
    this.bufferedAmount += frameBytes(data);
    this.#buffer.push(sent ? { message: { data }, sent } : { message: { data } });
  }

  close(code = 1005, reason = ""): void {
    if (this.readyState > 1) return;
    if (this.readyState === 0) {
      this.cut();
      this.#inbox = []; // A connection that was never established delivers nothing.
    } else {
      this.#buffer.push({ message: { code, reason } });
      // Every implementation gives up on a peer that never answers the close.
      this.#closeTimer = setTimeout(() => {
        this.#world.closeTimeouts++;
        this.#dead = true;
      }, 30_000);
    }
    this.readyState = 2;
  }

  /** The connection drops: each side loses some of what it had not read yet. */
  cut(): void {
    for (const end of [this, this.peer]) {
      end.#dead = true;
      end.#inbox.splice(this.#world.random.below(end.#inbox.length + 1));
    }
  }

  addEventListener(type: string, listener: (event: never) => void): void {
    this.#listeners.set(type, (this.#listeners.get(type) ?? new Set()).add(listener));
  }
  removeEventListener(type: string, listener: (event: never) => void): void {
    this.#listeners.get(type)?.delete(listener);
  }
  #emit(type: string, event: unknown): void {
    for (const listener of this.#listeners.get(type) ?? []) Reflect.apply(listener, undefined, [event]);
  }
}

const MAX_FRAME = 100;

function createLink(world: World, name: string, tight: boolean, mute: boolean): Link {
  const { random } = world;
  const kind: LinkKind = mute ? random.pick(["credit", "plain"]) : random.pick(["port", "port", "credit", "plain"]);
  const ackCoalesce = () => ({
    bytes: random.pick([1, 3, 20, 8192]),
    frames: random.pick([1, 2, 32]),
    delayMs: random.pick([0, 1, 5]),
  });
  if (kind === "port") {
    const { ports, cut } = portChannel(world, name);
    const options = () => {
      const windowBytes = random.pick([1, 4, 16, 200]);
      const lowWaterBytes = random.chance(0.5) ? random.below(windowBytes + 1) : Math.floor(windowBytes / 2);
      return { windowBytes, lowWaterBytes, ackCoalesce: random.chance(0.8) ? ackCoalesce() : (false as const) };
    };
    const [a, b] = [options(), options()];
    return {
      kind,
      cut,
      a: socketFromPort(ports[0], a),
      b: socketFromPort(ports[1], b),
      lowWater: { a: a.lowWaterBytes, b: b.lowWaterBytes },
    };
  }
  const protocol = kind === "credit" ? CREDIT_SUBPROTOCOL : "";
  // A client that never connects is one a relay holds: only `openTimeoutMs` can end it.
  const client = mute ? (name === "link0" ? 1 : 0) : random.below(2);
  const ends = [0, 1].map(
    (side) =>
      new SimSocket(world, `${name}.${"ab"[side]}`, {
        protocol,
        pausable: random.chance(0.5),
        connects: side === client,
        mute,
      }),
  );
  ends[0].peer = ends[1];
  ends[1].peer = ends[0];
  const options = () => ({
    lowWaterBytes: random.pick([0, 4, 60]),
    sendWithCallback: random.chance(0.5),
    ...(tight && { maxPendingBytes: random.pick([1, 30, 500]), maxPendingFrames: random.pick([1, 4, 100]) }),
    credit: { windowBytes: random.pick([1, 4, 16, 200]), ackCoalesce: ackCoalesce() },
  });
  const [a, b] = [options(), options()];
  return {
    kind,
    cut: () => ends[0].cut(),
    a: socketFromWebSocket(ends[0], a),
    b: socketFromWebSocket(ends[1], b),
    lowWater: { a: a.lowWaterBytes, b: b.lowWaterBytes },
  };
}

/** The same socket as another implementation of `PortSocket` would look: the relay can only `await` its drain. */
function foreign(socket: PortSocket): PortSocket {
  return {
    get state() {
      return socket.state;
    },
    get everOpened() {
      return socket.everOpened;
    },
    get bufferedAmount() {
      return socket.bufferedAmount;
    },
    send: (data) => socket.send(data),
    whenDrained: () => socket.whenDrained(),
    onOpen: (handler) => socket.onOpen(handler),
    onMessage: (handler) => socket.onMessage(handler),
    onClose: (handler) => socket.onClose(handler),
    close: (code, reason) => socket.close(code, reason),
    stats: () => socket.stats(),
  };
}

/** The application at one end of the chain: sends its frames and records what it receives. */
class Endpoint {
  readonly sent: Data[] = [];
  readonly received: Data[] = [];
  readonly closes: PortSocketCloseInfo[] = [];
  opens = 0;
  openedLate = false;
  /** `whenDrained()` calls that have not resolved. */
  waiting = 0;
  /** Handler promises that have not settled. */
  handling = 0;
  readonly patient: boolean;
  readonly #echo: number;

  readonly socket: PortSocket;
  readonly name: string;
  readonly #world: World;

  constructor(
    socket: PortSocket,
    name: string,
    world: World,
    kind: LinkKind,
    /** Its handlers never settle. */
    stuck: boolean,
  ) {
    this.socket = socket;
    this.name = name;
    this.#world = world;
    const { random } = world;
    this.patient = random.chance(0.7);
    this.#echo = random.pick([0, 0, 0.3]);
    const early = kind === "port" && random.chance(0.3);
    const slow = stuck ? 1 : random.pick([0, 0.5, 1]);
    socket.onOpen(() => {
      this.opens++;
      if (socket.state !== "open") this.openedLate = true;
    });
    socket.onClose((info) => this.closes.push(info));
    socket.onMessage((data) => {
      this.received.push(data);
      if (random.chance(this.#echo) && socket.state === "open") this.send();
      if (random.chance(0.05)) throw new Error("handler failed");
      if (!random.chance(slow)) return undefined;
      this.handling++;
      if (stuck) return new Promise<void>(() => {});
      return new Promise<void>((resolve, reject) => {
        world.once(`${name} handled`, () => {
          this.handling--;
          if (random.chance(0.1)) reject(new Error("handler failed"));
          else resolve();
        });
      });
    });
    let left = random.pick([0, 1, 5, 25]);
    let ready = true;
    world.source(
      `${name} sends`,
      () => ready && left > 0 && (socket.state === "open" || (early && socket.state === "connecting")),
      () => {
        left--;
        this.send();
        if (!this.patient) return;
        ready = false;
        this.waiting++;
        void socket.whenDrained().then(() => {
          this.waiting--;
          return (ready = true);
        });
      },
    );
  }

  send(): void {
    const { random } = this.#world;
    const text = `${this.name}${this.sent.length}`.padEnd(random.pick([0, 10, MAX_FRAME]), ".");
    const data = random.pick<() => Data>([
      () => "",
      () => new Uint8Array(),
      () => text,
      () => `\u0000${text.slice(1)}`,
      () => new TextEncoder().encode(text),
    ])();
    this.sent.push(data);
    this.socket.send(data);
  }

  get echoes(): boolean {
    return this.#echo > 0;
  }
}

type Event = { by: "near" | "far"; code: number; reason: string; whenOpen: boolean; abort: boolean } | "cut" | "relay";

const show = (data: Data) => (typeof data === "string" ? JSON.stringify(data) : `<${new TextDecoder().decode(data)}>`);

async function simulate(seed: number): Promise<void> {
  const world = new World(seed);
  const { random } = world;
  const stuck = random.chance(0.1) ? random.pick(["near", "far"] as const) : undefined;
  const tight = random.chance(stuck ? 0.7 : 0.35);
  const hops = random.pick([1, 1, 2, 2, 3]);
  const mute = hops > 1 && random.chance(0.05) ? random.below(hops) : -1;
  const links = Array.from({ length: hops }, (_, i) => createLink(world, `link${i}`, tight, i === mute));
  const abortCode = 4999;
  const relays: Relay[] = [];
  for (let i = 1; i < hops; i++) {
    const [a, b] = [links[i - 1].b, links[i].a].map((socket) => (random.chance(0.2) ? foreign(socket) : socket));
    relays.push(
      relay(a, b, {
        quantumBytes: random.pick([1, 50, 65536]),
        quantumMs: random.pick([0, 1]),
        abortCodes: [abortCode],
        ...(tight && { maxPendingBytes: random.pick([0, 50, 1000]), maxQueuedFrames: random.pick([1, 5, 1000]) }),
      }),
    );
  }
  const near = new Endpoint(links[0].a, "near", world, links[0].kind, stuck === "near");
  const far = new Endpoint(links[hops - 1].b, "far", world, links[hops - 1].kind, stuck === "far");
  const sockets = links.flatMap(({ a, b }) => [a, b]);
  let relaysDone = 0;
  for (const { done } of relays) void done.then(() => (relaysDone += 1));

  const events: Event[] = [];
  for (let i = stuck ? 1 : random.pick([0, 0, 1, 1, 2]); i > 0; i--) {
    const kind = stuck ? 0 : random.below(relays.length > 0 ? 6 : 5);
    world.once("event", () => {
      if (kind === 5) {
        events.push("relay");
        random.pick(relays).close(4100, "relay closed");
      } else if (kind === 4) {
        events.push("cut");
        random.pick(links).cut();
      } else {
        const by = stuck ? (stuck === "near" ? near : far) : random.pick([near, far]);
        if (by.socket.state === "closing" || by.socket.state === "closed") return;
        const abort = random.chance(0.2);
        const code = abort ? abortCode : random.pick([1000, 3000, 4001]);
        const whenOpen = sockets.every(({ state }) => state === "open");
        events.push({ by: by === near ? "near" : "far", code, reason: "bye", whenOpen, abort });
        by.socket.close(code, "bye");
      }
    });
  }

  const describeRun = () =>
    [
      `seed ${seed}: ${links.map(({ kind }) => kind).join(" - ")}${tight ? ", tight limits" : ""}${mute >= 0 ? `, link${mute} never connects` : ""}${stuck ? `, ${stuck} never settles a handler` : ""}`,
      `events: ${JSON.stringify(events)}`,
      ...[near, far].map(
        ({ name, socket, sent, received, closes, waiting, handling }) =>
          `${name}: ${socket.state}, sent ${sent.length}, received ${received.length}, buffered ${socket.bufferedAmount}, ` +
          `waiting ${waiting}, handling ${handling}, closes ${JSON.stringify(closes.map(({ code, reason, error }) => [code, reason, String(error)]))}`,
      ),
      `sockets: ${sockets.map(({ state, bufferedAmount }) => `${state}/${bufferedAmount}`).join(" ")}`,
      `last steps: ${world.trace.slice(-60).join(", ")}`,
    ].join("\n");
  const ensure = (condition: boolean, what: string) => {
    if (!condition) throw new Error(`${what}\n${describeRun()}`);
  };

  const checked = { near: 0, far: 0 };
  const closedAt = new Map<Endpoint, number>();
  const check = () => {
    for (const [to, from] of [
      [near, far],
      [far, near],
    ]) {
      const key = to === near ? "near" : "far";
      for (; checked[key] < to.received.length; checked[key]++) {
        const i = checked[key];
        ensure(
          i < from.sent.length && show(to.received[i]) === show(from.sent[i]),
          `${to.name} received ${show(to.received[i])} as frame ${i}, ${from.name} sent ${i < from.sent.length ? show(from.sent[i]) : "nothing"}`,
        );
      }
      ensure(to.opens <= 1 && to.closes.length <= 1, `${to.name} opened ${to.opens}, closed ${to.closes.length} times`);
      ensure(!to.openedLate, `${to.name} opened after it was closed`);
      if (to.closes.length > 0) {
        if (!closedAt.has(to)) closedAt.set(to, to.received.length);
        ensure(closedAt.get(to) === to.received.length, `${to.name} received a frame after its close`);
        ensure(to.waiting === 0, `${to.name} still waits for a drain after its close`);
      }
      if (to.patient && !to.echoes) {
        const mark = to === near ? links[0].lowWater.a : links[hops - 1].lowWater.b;
        ensure(
          to.socket.bufferedAmount <= mark + MAX_FRAME,
          `${to.name} is over its window though it waits for drains`,
        );
        const [link, first] = to === near ? [links[0], relays[0]] : [links[hops - 1], relays[relays.length - 1]];
        if (first && link.kind !== "plain") {
          const held = to === near ? first.stats().aToB.heldBytes : first.stats().bToA.heldBytes;
          ensure(held <= mark + MAX_FRAME, `a relay acknowledged frames it still holds: ${held} bytes`);
        }
      }
    }
    relays.forEach((_, i) => {
      for (const [socket, mark] of [
        [links[i].b, links[i].lowWater.b],
        [links[i + 1].a, links[i + 1].lowWater.a],
      ] as const) {
        ensure(socket.bufferedAmount <= mark + MAX_FRAME, `relay ${i} overfilled a destination`);
      }
    });
    for (const socket of sockets) {
      const { acksClamped, protocolErrors, heldBytes, heldFrames } = socket.stats();
      ensure(acksClamped === 0, "a socket was acknowledged more than it sent");
      ensure(protocolErrors === 0, "a socket saw a protocol error");
      ensure(heldBytes >= 0 && heldFrames >= 0, "a socket holds a negative amount");
    }
  };

  try {
    await world.run(check);
  } catch (error) {
    throw error instanceof Error && error.message.includes("\nseed ")
      ? error
      : new Error(`${String(error)}\n${describeRun()}`);
  }

  // An application that stopped consuming may hold up everybody but itself: its own close must work.
  if (stuck && events.length === 0) return;
  ensure(world.timers.size === 0, `${world.timers.size} timers left`);
  ensure(near.waiting + far.waiting === 0, "a drain never came");
  ensure(mute >= 0 || world.closeTimeouts === 0, "a peer never answered a close");
  const overloaded =
    sockets.some((socket) => socket.stats().overloadCloses > 0) || relays.some((r) => r.stats().overloadCloses > 0);
  ensure(tight || !overloaded, "closed for overload without tight limits");
  if (events.length === 0 && mute < 0 && !overloaded) {
    ensure(
      sockets.every(({ state }) => state === "open"),
      "a socket closed though nobody closed it",
    );
    ensure(far.received.length === near.sent.length, "far did not receive every frame");
    ensure(near.received.length === far.sent.length, "near did not receive every frame");
    ensure(
      sockets.every(({ bufferedAmount }) => bufferedAmount === 0),
      "consumed frames were never acknowledged",
    );
    return;
  }
  ensure(
    sockets.every(({ state }) => state === "closed"),
    "a socket never closed",
  );
  ensure(relaysDone === relays.length, "a relay is not done");
  ensure(near.closes.length === 1 && far.closes.length === 1, "an end was not told about the close");
  ensure(
    sockets.every((socket) => socket.stats().heldFrames === 0 || near.handling + far.handling > 0),
    "frames are still held",
  );
  const [event] = events;
  if (events.length !== 1 || overloaded || mute >= 0 || typeof event !== "object" || !event.whenOpen) return;
  // One end closed an established chain: the other sees that close, after everything sent before it.
  const [closer, other] = event.by === "near" ? [near, far] : [far, near];
  const [info] = other.closes;
  ensure(info.code === event.code && info.reason === event.reason, "the close changed on its way");
  ensure(info.error === undefined, "a normal close was reported as an error");
  if (!event.abort) ensure(other.received.length === closer.sent.length, "the close overtook frames sent before it");
}

describe("simulation", () => {
  afterEach(() => void vi.unstubAllGlobals());

  it(`holds its invariants in ${RUNS} random schedules`, { timeout: 0 }, async () => {
    const failures: string[] = [];
    for (let seed = FIRST_SEED; seed < FIRST_SEED + RUNS && failures.length < 3; seed++) {
      await simulate(seed).catch((error: Error) => failures.push(error.message));
      vi.unstubAllGlobals();
    }
    expect(failures.join("\n\n")).toBe("");
  });
});
