import { MessageChannel } from "node:worker_threads";

import { socketFromPort, socketFromWebSocket, fromNodePort, opened, relay } from "@electron-webhost/port-socket";
import { WebSocket } from "ws";

import type { RunConfig } from "../config.ts";
import { fromSocket, readStats } from "../endpoint.ts";
import { type LinkHandle, portSocketOptions, webSocketOptions, wsProtocols } from "./link.ts";
import { startWsServer } from "./ws.ts";

/**
 * Sender → port socket → `relay()` in this process → ws client → ws server process (peer):
 * two hops with backpressure across both. Package variant only.
 */
export async function setupRelay(config: RunConfig): Promise<LinkHandle> {
  const server = await startWsServer(config);
  const { port1, port2 } = new MessageChannel();
  const sender = socketFromPort(fromNodePort(port1), portSocketOptions(config));
  const inner = socketFromPort(fromNodePort(port2), portSocketOptions(config));
  const socket = new WebSocket(server.url, wsProtocols(config), { perMessageDeflate: false });
  const outer = socketFromWebSocket(socket, webSocketOptions(config));
  const link = relay(inner, outer, config.options.relay);
  const endpoint = fromSocket(sender);
  // Start sending only once the socket hop is open too: frames the relay holds for a connecting
  // destination count against its maxPendingBytes, and one 1 MiB frame would already exceed it.
  await Promise.all([endpoint.ready(), opened(outer)]);
  return {
    endpoint,
    peerClose: server.peerClose,
    stats: () => ({ relay: readStats(link), relayInner: readStats(inner), relayOuter: readStats(outer) }),
    async teardown() {
      endpoint.close();
      link.close();
      await link.done;
      port1.close();
      port2.close();
      await server.stop();
    },
  };
}
