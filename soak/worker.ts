import { parentPort, type MessagePort } from "node:worker_threads";

import { equal, memory, resources } from "./checks.ts";
import { fetchPeer } from "./fetch-peer.ts";
import { invoke } from "./host.ts";
import { portBus } from "./port-bus.ts";
import { socketPeer } from "./socket-peer.ts";
import type { SocketOp } from "./types.ts";

if (!parentPort) throw new Error("expected a worker thread");
const control = parentPort;
process.on("unhandledRejection", (reason) => {
  throw reason;
});
const peers = new Map<number, object>();
let bus: ReturnType<typeof portBus> | undefined;
const service = {
  fetch(id: number, port: MessagePort, coalesce: boolean) {
    peers.set(id, fetchPeer(port, coalesce));
  },
  bus(port: MessagePort, ops: SocketOp[]) {
    equal("previous bus retired", bus === undefined, true);
    bus = portBus(
      port,
      ops.map((op) => op.index),
    );
    for (const op of ops) peers.set(op.index, socketPeer(bus.lane(op.index), op));
  },
  async retireBus() {
    await bus?.dispose();
    bus = undefined;
  },
  memory,
  resources() {
    equal("worker peers at quiescence", peers.size, 0);
    equal("worker bus retired", bus, undefined);
    return resources();
  },
  stop() {
    equal("live worker peers", peers.size, 0);
    control.close();
  },
};
export type WorkerCommands = typeof service;
control.on(
  "message",
  async ({ id, target, method, args }: { id: number; target: number; method: string; args: unknown[] }) => {
    try {
      const peer = target === 0 ? service : peers.get(target);
      if (!peer) throw new Error("unknown worker peer " + target);
      const value: unknown = await invoke(peer, method, args);
      if (method === "dispose" || method === "disposed") peers.delete(target);
      if (method !== "stop") control.postMessage({ id, value }, []);
    } catch (error) {
      if (method === "stop") throw error;
      control.postMessage({ id, error: error instanceof Error ? error.stack : String(error) }, []);
    }
  },
);
