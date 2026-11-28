// One physical MessageChannel carries independent PortSocket protocols. The envelope is
// test-only addressing; frames and ACKs still cross the shared native port unchanged.
import { EventEmitter, once } from "node:events";
import type { MessagePort } from "node:worker_threads";

import type { PortFrame, PortLike } from "@electron-webhost/port-socket";

import { equal, listeners } from "./checks.ts";

export class LanePort extends EventEmitter implements PortLike {
  private readonly post: (frame: PortFrame) => void;
  private early: PortFrame[] | undefined = [];
  constructor(post: (frame: PortFrame) => void) {
    super();
    this.post = post;
  }
  postMessage(frame: PortFrame) {
    this.post(frame);
  }
  onMessage(fn: (frame: unknown) => void) {
    this.on("message", fn);
    return () => this.off("message", fn);
  }
  onClose(fn: () => void) {
    this.on("close", fn);
    return () => this.off("close", fn);
  }
  start() {
    const early = this.early;
    this.early = undefined;
    for (const frame of early ?? []) this.emit("message", frame);
  }
  receive(frame: PortFrame) {
    if (this.early) this.early.push(frame);
    else this.emit("message", frame);
  }
  close() {
    this.emit("close");
  }
}

export function portBus(raw: MessagePort, indices: number[]) {
  const baseline = listeners(raw);
  const lanes = new Map(indices.map((id) => [id, new LanePort((frame) => raw.postMessage({ id, frame }, []))]));
  function receive({ id, frame }: { id: number; frame: PortFrame }) {
    lane(id).receive(frame);
  }
  function lane(id: number) {
    const p = lanes.get(id);
    if (!p) throw new Error("unknown lane " + id);
    return p;
  }
  raw.on("message", receive);
  const closed = once(raw, "close").then(() => {
    raw.off("message", receive);
    for (const port of lanes.values()) port.close();
    return equal("shared port listeners", listeners(raw), baseline);
  });
  return {
    lane,
    cut: () => raw.close(),
    async dispose() {
      raw.close();
      await closed;
    },
  };
}
