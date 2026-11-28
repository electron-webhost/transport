import { once } from "node:events";
import { MessageChannel } from "node:worker_threads";

import { CREDIT_SUBPROTOCOL, opened, relay } from "@electron-webhost/port-socket";
import { WebSocket, WebSocketServer } from "ws";

import { equal, until, weighted } from "./checks.ts";
import { local, type Call, type Host, type SocketPeer } from "./host.ts";
import { portBus } from "./port-bus.ts";
import { endpoint, maxFrame, socketPeer } from "./socket-peer.ts";
import type { Draw, Link, SocketOp, Workload } from "./types.ts";

export const weights = {
  drained: 32,
  slow: 16,
  stalled: 10,
  aggressive: 12,
  throwing: 8,
  "local-close": 8,
  "peer-close": 9,
  heartbeat: 5,
};

type Endpoint = ReturnType<typeof endpoint>;
type Stats = ReturnType<Endpoint["snapshot"]>;

async function listen(ops: SocketOp[]) {
  const server = new WebSocketServer({
    host: "127.0.0.1",
    port: 0,
    clientTracking: false,
    perMessageDeflate: false,
    maxPayload: maxFrame + 1,
  });
  // Match the socket to its plan by URL even when handshakes finish in another order.
  const slots = new Map(ops.map((op) => [String(op.index), { op, accepted: Promise.withResolvers<SocketPeer>() }]));
  server.on("connection", (raw, req) => {
    const slot = slots.get(req.url?.slice(1) ?? "");
    if (!slot) throw new Error("unexpected WebSocket path " + req.url);
    slot.accepted.resolve(socketPeer(raw, slot.op));
  });
  await once(server, "listening");
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("expected TCP listener");
  return {
    dial(op: SocketOp) {
      const raw = new WebSocket(
        "ws://127.0.0.1:" + address.port + "/" + op.index,
        op.link === "ws" ? [] : [CREDIT_SUBPROTOCOL],
        { perMessageDeflate: false },
      );
      return { raw, accepted: slots.get(String(op.index))!.accepted.promise };
    },
    close: () => new Promise<void>((resolve, reject) => server.close((err) => (err ? reject(err) : resolve()))),
  };
}

async function observeHop(
  readSender: () => Stats | Promise<Stats>,
  readReceiver: () => Stats | Promise<Stats>,
  credit: boolean,
) {
  const receiver = await readReceiver();
  // A trailing empty frame can still have a zero-byte ACK in transit after both byte gauges hit zero.
  await until("hop ACK frames", async () => (await readSender()).acksReceived, receiver.acksSent);
  const sender = await readSender();
  return () => {
    equal(
      "delivered frames/bytes",
      [receiver.framesReceived, receiver.bytesReceived],
      [sender.framesSent, sender.bytesSent],
    );
    equal("wire ACK bytes", receiver.ackBytes, credit ? receiver.bytesReceived : 0);
    for (const end of [sender, receiver])
      equal("quiescent socket", [end.heldBytes, end.heldFrames, end.buffered], [0, 0, 0]);
  };
}

interface Path {
  client: SocketPeer;
  peer: Call<SocketPeer>;
  relayed?: { inner: Endpoint; outer: Endpoint; bridge: ReturnType<typeof relay> };
}

async function openLane(
  op: SocketOp,
  host: Host,
  bus?: ReturnType<typeof portBus>,
  other?: ReturnType<typeof portBus>,
  web?: Awaited<ReturnType<typeof listen>>,
): Promise<Path> {
  const dial = web?.dial(op);
  let client: SocketPeer;
  let relayed: Path["relayed"];
  if (bus) {
    client = socketPeer(bus.lane(op.index), op, "client");
    if (dial && other) {
      const inner = endpoint(other.lane(op.index), op, "relay-port");
      const outer = endpoint(dial.raw, op, "relay-ws");
      relayed = { inner, outer, bridge: relay(inner.socket, outer.socket) };
    }
  } else if (dial) client = socketPeer(dial.raw, op, "client");
  else throw new Error("missing socket link");
  const peer = dial
    ? local(await dial.accepted)
    : other
      ? local(socketPeer(other.lane(op.index), op))
      : host.socket(op.index);
  await Promise.all([
    client.ready(),
    peer("ready"),
    ...(relayed ? [opened(relayed.inner.socket), opened(relayed.outer.socket)] : []),
  ]);
  if (dial) equal("negotiated WebSocket protocol", dial.raw.protocol, op.link === "ws" ? "" : CREDIT_SUBPROTOCOL);
  return { client, peer, relayed };
}

// Collect live counters after delivery and the final ACK, before close can reset gauges.
// The wave compares these snapshots after every sibling has reached a terminal outcome.
async function exchange(op: SocketOp, path: Path): Promise<() => void> {
  const { client, peer, relayed } = path;
  const n = op.frames.length;
  await peer("send", 0, n);
  await Promise.all([client.drained(n), peer("drained", n)]);
  const readClient = () => client.snapshot();
  const readPeer = () => peer("snapshot");
  const a = readClient(),
    b = await readPeer();
  const checks: (() => void)[] = [
    () => equal("consumed application bytes", [a.consumed, b.consumed], [b.bytesSent, a.bytesSent]),
  ];
  if (relayed) {
    const { inner, outer, bridge } = relayed;
    for (const ep of [inner, outer])
      await until("relay hop released credit", () => ep.socket.bufferedAmount + ep.socket.stats().heldFrames, 0);
    const readInner = () => inner.snapshot(),
      readOuter = () => outer.snapshot();
    checks.push(
      await observeHop(readClient, readInner, true),
      await observeHop(readInner, readClient, true),
      await observeHop(readPeer, readOuter, true),
      await observeHop(readOuter, readPeer, true),
    );
    const stats = bridge.stats();
    for (const [dir, src] of [
      [stats.aToB, a],
      [stats.bToA, b],
    ] as const) {
      checks.push(() =>
        equal("relay forwarded / queued", [dir.frames, dir.bytes, dir.heldBytes], [src.framesSent, src.bytesSent, 0]),
      );
    }
  } else {
    checks.push(
      await observeHop(readClient, readPeer, op.link !== "ws"),
      await observeHop(readPeer, readClient, op.link !== "ws"),
    );
  }
  return () => {
    for (const check of checks) check();
  };
}

const warm = [
  ["peer-close", "stalled", "throwing"],
  ["aggressive", "slow", "local-close"],
  ["drained", "slow"],
  ["aggressive", "throwing"],
  ["slow", "drained"],
  ["heartbeat", "drained"],
  ["drained", "stalled", "local-close"],
];
export function workload(host: Host, draw: Draw, portsOnly: boolean): Workload<SocketOp> {
  const ports = ["same-thread", "worker"] as const;
  const links: Link[] = portsOnly ? [...ports] : [...ports, "ws", "ws-credit", "relay"];
  const pick = weighted(weights, draw);
  function plan(first: number, limit: number, w?: number): SocketOp[] {
    const kinds = w === undefined ? Array.from({ length: Math.min(limit, 1 + draw(16)) }, pick) : warm[w];
    let link = w !== undefined ? links[w % links.length] : links[draw(links.length)];
    if (kinds.includes("heartbeat")) link = ports[draw(2)];
    const cut = w === 6 || (w === undefined && ports.some((p) => p === link) && kinds.length > 1 && draw(16) === 0);
    if (w === 6) link = "worker";
    return kinds.map((k, i) => {
      const victim = cut && i < kinds.length - 1;
      const kind = cut ? (victim ? ["drained", "stalled", "aggressive", "slow"][draw(4)] : "local-close") : k;
      const frames = Array.from({ length: 9 + draw(18) }, (_, j) => ({
        binary: !!draw(2),
        size: j === 0 ? maxFrame : j === 1 ? 0 : [0, 32, 256, 4096, maxFrame - 1, maxFrame][draw(6)],
      }));
      if (kind === "local-close") frames[frames.length - 1].size = maxFrame;
      return {
        index: first + i,
        connection: first,
        kind,
        link,
        frames,
        coalesce: !!draw(2),
        code: victim ? 1006 : kind === "heartbeat" ? 4000 : 4100 + draw(700),
      };
    });
  }
  return {
    warmWaves: warm.length,
    plan,
    async close() {},
    async wave(ops, launch) {
      const { link } = ops[0];
      let bus: ReturnType<typeof portBus> | undefined, other: typeof bus;
      const web = link === "ws" || link === "ws-credit" || link === "relay" ? await listen(ops) : undefined;
      if (!web || link === "relay") {
        const { port1, port2 } = new MessageChannel();
        const ids = ops.map((op) => op.index);
        bus = portBus(port1, ids);
        if (link === "worker") await host.socketBus(port2, ops);
        else other = portBus(port2, ids);
      }
      const cut = ops.some((op) => op.code === 1006);
      const rendezvous =
        !cut && !web && ops.some((op) => op.kind === "stalled") && ops.some((op) => op.kind === "peer-close");
      const draining = Promise.withResolvers<void>(),
        peerClosed = Promise.withResolvers<void>();
      const checks = new Map<number, () => void>();
      let arrived = 0;
      function atCut() {
        if (++arrived === ops.length) bus!.cut();
      }
      await Promise.all(
        ops.map((op) =>
          launch(op, async () => {
            const path = await openLane(op, host, bus, other, web);
            const { client, peer, relayed } = path;
            const n = op.frames.length;
            if (op.code === 1006) {
              await client.send(0, 1);
              await until("socket live on link before physical close", () => peer("received"), 1);
              equal("outstanding before physical close", client.snapshot().buffered, maxFrame);
              atCut();
              await client.waitForDrain();
              await peer("release");
            } else if (op.kind !== "heartbeat") {
              if (op.kind === "stalled") {
                await client.send(0, 1);
                await until("stalled peer accepted first frame", () => peer("received"), 1);
                const paused = await peer("snapshot");
                equal("stalled consumer bytes", [paused.consumed, paused.ackBytes, paused.heldFrames], [0, 0, 1]);
                if (rendezvous) {
                  let settled = false;
                  const drain = client.waitForDrain().then(() => (settled = true));
                  draining.resolve();
                  await peerClosed.promise;
                  equal("sibling close leaves drain pending", settled, false);
                  await peer("release");
                  await drain;
                } else await peer("release");
                await client.send(1, n);
              } else await client.send(0, n, op.kind === "local-close");
              if (!["local-close", "peer-close"].includes(op.kind)) {
                checks.set(op.index, await exchange(op, path));
              }
              if (op.kind === "peer-close") {
                if (rendezvous) await draining.promise;
                await peer("send", 0, 1, true);
              } else if (op.kind !== "local-close") client.close();
            }
            const [a, b] = await Promise.all([client.disposed(), peer("disposed")]);
            for (const end of [a, b]) {
              equal("exactly one terminal close", end.closes, [op.code]);
              equal("closed socket gauges", [end.buffered, end.heldBytes, end.heldFrames], [0, 0, 0]);
            }
            if (relayed) {
              const { bridge, inner, outer } = relayed;
              await bridge.done;
              equal("relay overload", bridge.stats().overloadCloses, 0);
              for (const ep of [inner, outer]) {
                ep.detached();
                ep.snapshot();
              }
            }
            if (op.kind === "peer-close") peerClosed.resolve();
            if (cut && op.code !== 1006) atCut();
            return "close." + op.code;
          }),
        ),
      );
      for (const op of ops) {
        try {
          checks.get(op.index)?.();
        } catch (err) {
          throw new Error(
            "socket " + op.index + " at quiescence: " + (err instanceof Error ? err.message : String(err)),
            { cause: err },
          );
        }
      }
      await bus?.dispose();
      await other?.dispose();
      if (link === "worker") await host.retireBus();
      await web?.close();
    },
  };
}
