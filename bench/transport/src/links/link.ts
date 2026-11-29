import type { MessagePort as NodeMessagePort } from "node:worker_threads";

import {
  socketFromPort,
  CREDIT_SUBPROTOCOL,
  fromNodePort,
  type MessagePortSocketOptions,
  type FromWebSocketOptions,
} from "@electron-webhost/port-socket";

import type { PeerCloseReport } from "../backlog.ts";
import type { RunConfig } from "../config.ts";
import { type Endpoint, fromSocket, rawFromNodePort } from "../endpoint.ts";
import { servePeer } from "../fetch.ts";
import { runPeer } from "../peer.ts";
import type { StatsTree } from "../stats.ts";
import { stressPeer } from "../stress-peer.ts";

/** What a link gives the sender: a stream endpoint, or a port for port-fetch, and a way to tear down. */
export interface LinkHandle {
  breakPeer?(): Promise<unknown> | void;
  endpoint?: Endpoint;
  port?: NodeMessagePort;
  /** Counters of what the link itself runs in this process besides the endpoint (the relay). */
  stats?(): Record<string, StatsTree | undefined>;
  /**
   * The peer's report of its connection closing, over a side channel (a worker message, the ws
   * server's stdout, a callback): unchecked JSON, settled once the peer reports.
   */
  peerClose?: Promise<unknown>;
  teardown(): Promise<void>;
}

/** Options for a port socket of this run: the harness's window, then `--options` socket keys. */
export function portSocketOptions(config: RunConfig): MessagePortSocketOptions {
  return { windowBytes: config.windowBytes, ...config.options.socket };
}

/**
 * The WebSocket subprotocols the client offers: the credit one when the package variant runs with
 * `options.socket.credit`, since the mode is negotiated in the handshake, not by the option alone.
 */
export function wsProtocols(config: RunConfig): string[] {
  return config.variant === "package" && config.options.socket?.credit ? [CREDIT_SUBPROTOCOL] : [];
}

/**
 * Plain mode uses half the configured window as low water. Credit mode uses the peer's window.
 * The benchmark's `ws` sockets call back on write completion. Run options can override either
 * setting. Node's built-in WebSocket requires polling because it ignores write callbacks.
 */
export function webSocketOptions(config: RunConfig): FromWebSocketOptions {
  // In credit mode the low water follows the peer's credit window unless set (half of it), so the
  // harness leaves it to the package; `--options` can still pass `lowWaterBytes`.
  const lowWater = config.options.socket?.credit ? {} : { lowWaterBytes: Math.floor(config.windowBytes / 2) };
  return { ...lowWater, sendWithCallback: true, ...config.options.socket };
}

/** The sender-side endpoint over a Node message port, raw or wrapped in a PortSocket. */
export function senderEndpoint(port: NodeMessagePort, config: RunConfig): Endpoint {
  return config.variant === "raw"
    ? rawFromNodePort(port)
    : fromSocket(socketFromPort(fromNodePort(port), portSocketOptions(config)));
}

/** The peer side over a Node message port: consumer for stream cases, server for fetch cases. */
export function startPortPeer(
  port: NodeMessagePort,
  config: RunConfig,
  report?: (report: PeerCloseReport) => void,
): { stop(): void } {
  if (config.caseSpec.fetch) {
    const server = servePeer(port, config);
    return { stop: () => server.close() };
  }
  const endpoint =
    config.variant === "raw"
      ? rawFromNodePort(port)
      : fromSocket(socketFromPort(fromNodePort(port), portSocketOptions(config)));
  if (config.stress && config.caseSpec.name === "channels") return { stop: () => endpoint.close() };
  if (config.stress && config.caseSpec.name === "storm") return stressPeer(endpoint, "storm");
  return runPeer(endpoint, config, report);
}
