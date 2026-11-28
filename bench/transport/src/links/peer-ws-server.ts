import { CREDIT_SUBPROTOCOL, socketFromWebSocket } from "@electron-webhost/port-socket";
import { WebSocketServer } from "ws";
import type { WebSocket as WsSocket } from "ws";

import { fromSocket, rawFromWs } from "../endpoint.ts";
import { expect, isRunConfig, parseJson } from "../guards.ts";
import { runPeer } from "../peer.ts";
import { startProfile } from "../profile.ts";
import { stressPeer } from "../stress-peer.ts";
import { webSocketOptions } from "./link.ts";

// The server process of the `ws` and `relay` links: one connection, the peer logic on it.
const config = expect(parseJson(process.argv[2] ?? "{}"), isRunConfig, "run config");
const finish = await startProfile(config, "server");
const server = new WebSocketServer({
  host: "127.0.0.1",
  port: 0,
  perMessageDeflate: false,
  maxPayload: 64 * 1024 * 1024,
  // Select the credit subprotocol only when offered; never the first offer by default.
  handleProtocols: (protocols) => (protocols.has(CREDIT_SUBPROTOCOL) ? CREDIT_SUBPROTOCOL : false),
});
server.on("connection", (socket) => {
  const transport = config.wsReceiver === "standard" ? withoutPause(socket) : socket;
  const endpoint =
    config.variant === "raw" ? rawFromWs(socket) : fromSocket(socketFromWebSocket(transport, webSocketOptions(config)));
  const peer =
    config.stress && config.caseSpec.name === "socket-death"
      ? stressPeer(endpoint, "socket-death")
      : runPeer(endpoint, config, (report) => process.stdout.write(`PEERCLOSE ${JSON.stringify(report)}\n`));
  socket.once("close", () => peer.stop());
});
server.once("error", (error) => {
  process.stdout.write("SERVERERROR " + error.message + "\n", () => process.exit(1));
});
server.once("listening", () => {
  const address = server.address();
  if (typeof address === "object" && address) process.stdout.write(`LISTENING ws://127.0.0.1:${address.port}\n`);
});
/**
 * The `ws` socket as the socket would see a standard `WebSocket` (a browser's): without `pause()`
 * and `resume()`, so it keeps reading whatever the consumer does and the socket's overload rule
 * closes it with `4008` instead of pausing it. Everything else is the socket itself.
 */
function withoutPause(socket: WsSocket): WsSocket {
  return new Proxy(socket, {
    get(target, key) {
      if (key === "pause" || key === "resume") return undefined;
      const value: unknown = Reflect.get(target, key, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
    set: (target, key, value) => Reflect.set(target, key, value, target),
  });
}

// Parent pipe closes on normal teardown and if the run process is killed.
process.stdin.on("data", () => {
  for (const client of server.clients) client.terminate();
});
process.stdin.resume();
process.stdin.once("end", async () => {
  await finish?.();
  server.close();
  process.exit(0);
});
