import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

import { socketFromWebSocket } from "@electron-webhost/port-socket";
import { WebSocket } from "ws";

import type { RunConfig } from "../config.ts";
import { type Endpoint, fromSocket, rawFromWs } from "../endpoint.ts";
import { parseJson } from "../guards.ts";
import { type LinkHandle, webSocketOptions, wsProtocols } from "./link.ts";

/**
 * A `ws` client on this process and a `ws` server in a separate Node process on the loopback
 * interface with permessage-deflate off on both sides. Client frames are masked, as any WebSocket client's are.
 */
export async function startWsServer(
  config: RunConfig,
): Promise<{ url: string; breakPeer(): void; peerClose: Promise<unknown>; stop(): Promise<void> }> {
  const child = spawn(
    process.execPath,
    [...process.execArgv, fileURLToPath(new URL("./peer-ws-server.ts", import.meta.url)), JSON.stringify(config)],
    {
      stdio: ["pipe", "pipe", "inherit"],
    },
  );
  let reportClose: ((report: unknown) => void) | undefined;
  const peerClose = new Promise<unknown>((resolve) => (reportClose = resolve));
  const url = await new Promise<string>((resolve, reject) => {
    const lines = createInterface({ input: child.stdout });
    lines.on("line", (line) => {
      if (line.startsWith("LISTENING ")) resolve(line.slice("LISTENING ".length).trim());
      else if (line.startsWith("SERVERERROR ")) reject(new Error(line.slice("SERVERERROR ".length)));
      else if (line.startsWith("PEERCLOSE ")) reportClose?.(parseJson(line.slice("PEERCLOSE ".length)));
    });
    child.once("exit", (code) => reject(new Error(`ws server exited with ${code} before listening`)));
  });
  return {
    url,
    breakPeer: () => {
      child.stdin.write("drop");
    },
    peerClose,
    stop: () =>
      new Promise((resolve, reject) => {
        if (child.exitCode !== null || child.signalCode !== null) return resolve();
        child.once("exit", (code) => (code === 0 ? resolve() : reject(new Error("WS peer exited with " + code))));
        child.stdin.end();
      }),
  };
}

export function connectWs(url: string, config: RunConfig): { socket: WebSocket; endpoint: Endpoint } {
  const socket = new WebSocket(url, wsProtocols(config), { perMessageDeflate: false });
  const endpoint =
    config.variant === "raw" ? rawFromWs(socket) : fromSocket(socketFromWebSocket(socket, webSocketOptions(config)));
  return { socket, endpoint };
}

export async function setupWs(config: RunConfig): Promise<LinkHandle> {
  const server = await startWsServer(config);
  const { endpoint } = connectWs(server.url, config);
  await endpoint.ready();
  return {
    endpoint,
    breakPeer: () => server.breakPeer(),
    peerClose: server.peerClose,
    async teardown() {
      endpoint.close();
      await server.stop();
    },
  };
}
