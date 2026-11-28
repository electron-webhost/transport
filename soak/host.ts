import { once } from "node:events";
import { Worker, type MessagePort } from "node:worker_threads";

import { equal } from "./checks.ts";
import type { fetchPeer } from "./fetch-peer.ts";
import type { socketPeer } from "./socket-peer.ts";
import type { SocketOp } from "./types.ts";
import type { WorkerCommands } from "./worker.ts";

type Args<T> = T extends (...args: infer A) => unknown ? A : never;
type Result<T> = T extends (...args: never[]) => infer R ? Awaited<R> : never;
export type Call<T> = <K extends keyof T & string>(method: K, ...args: Args<T[K]>) => Promise<Result<T[K]>>;
export type FetchPeer = ReturnType<typeof fetchPeer>;
export type SocketPeer = ReturnType<typeof socketPeer>;

// The only dynamic dispatch boundary is the controller/worker message protocol.
export function invoke(target: object, method: string, args: unknown[]): unknown {
  const fn: unknown = Reflect.get(target, method);
  if (typeof fn !== "function" || !Object.hasOwn(target, method)) throw new Error("unknown peer command " + method);
  return Reflect.apply(fn, target, args);
}
function caller<T>(dispatch: (method: string, args: unknown[]) => unknown): Call<T> {
  // RPC arguments are indexed by the target method. Structured clone erases the paired result type.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion
  return async (method, ...args) => (await dispatch(method, args)) as Result<T[typeof method]>;
}
export function local<T extends object>(peer: T): Call<T> {
  return caller<T>((method, args) => invoke(peer, method, args));
}

export function peerHost(fail: (error: unknown) => never) {
  const worker = new Worker(new URL("./worker.ts", import.meta.url));
  worker.on("error", fail);
  let sequence = 0;
  const pending = new Map<number, PromiseWithResolvers<unknown>>();
  worker.on("message", ({ id, value, error }: { id: number; value?: unknown; error?: string }) => {
    const reply = pending.get(id);
    if (!reply) throw new Error("unknown RPC reply " + id);
    pending.delete(id);
    if (error) reply.reject(new Error(error));
    else reply.resolve(value);
  });
  let stopping = false;
  worker.on("exit", (code) => {
    if (!stopping || code) fail(new Error("unexpected worker exit " + code));
  });
  function rpc(target: number, method: string, args: unknown[] = [], transfer: MessagePort[] = []) {
    const id = ++sequence;
    const reply = Promise.withResolvers<unknown>();
    pending.set(id, reply);
    worker.postMessage({ id, target, method, args }, transfer);
    return reply.promise;
  }
  function remote<T>(id: number): Call<T> {
    return caller<T>((method, args) => rpc(id, method, args));
  }
  const service = remote<WorkerCommands>(0);
  return {
    async fetch(id: number, raw: MessagePort, coalesce: boolean) {
      await rpc(0, "fetch", [id, raw, coalesce], [raw]);
      return remote<FetchPeer>(id);
    },
    async socketBus(raw: MessagePort, ops: SocketOp[]) {
      await rpc(0, "bus", [raw, ops], [raw]);
    },
    socket: (id: number) => remote<SocketPeer>(id),
    retireBus: () => service("retireBus"),
    memory: () => service("memory"),
    resources: () => service("resources"),
    async stop() {
      equal("pending RPCs", pending.size, 0);
      stopping = true;
      const exit = once(worker, "exit");
      worker.postMessage({ target: 0, method: "stop", args: [] }, []);
      equal("worker exit", await exit, [0]);
    },
  };
}
export type Host = ReturnType<typeof peerHost>;
