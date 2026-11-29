export type PortLink = "same-thread" | "worker";
export type Link = PortLink | "ws" | "ws-credit" | "relay";
export type Draw = (limit: number) => number;
export interface Operation {
  index: number;
  kind: string;
  link: Link;
  connection: number;
  coalesce: boolean;
}
export interface FetchOp extends Operation {
  link: PortLink;
  count: number;
  size: number;
  cut?: "headers" | "body";
}
export interface SocketOp extends Operation {
  frames: { binary: boolean; size: number }[];
  code: number;
}
export type Launch = (op: Operation, run: () => Promise<string>) => Promise<void>;
export interface Workload<T extends Operation> {
  warmWaves: number;
  plan(first: number, limit: number, warm?: number): T[];
  wave(ops: T[], launch: Launch): Promise<void>;
  close(): Promise<void>;
}
export interface Sample {
  heapUsed: number;
  external: number;
  arrayBuffers: number;
}
export interface Census {
  active: string[];
  timers: number;
}
export interface Report {
  project: string;
  index: number;
  phase: string;
  status: string;
  counts: Record<string, number>;
  outcomes: Record<string, number>;
  recent: Operation[];
  inFlight: Operation[];
  peakLanes: number;
  waveRss: { index: number; peakRss: number }[];
  warnings: string[];
  heap: { index: number; rss: number; main: Sample; worker: Sample }[];
  resources?: { main: Census; worker: Census };
  failure?: string;
  failedIndex?: number;
  load?: { operations: number; elapsedMs: number; opsPerSecond: number; planHash: string };
}
