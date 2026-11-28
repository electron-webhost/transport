import { MessageChannel } from "node:worker_threads";

import {
  socketFromPort,
  socketFromWebSocket,
  fromNodePort,
  opened,
  relay,
  type Relay,
} from "@electron-webhost/port-socket";
import { WebSocket } from "ws";

import type { RunConfig } from "../config.ts";
import { fromSocket, readStats, rawFromNodePort, rawFromWs, type Endpoint } from "../endpoint.ts";
import type { StatsTree } from "../stats.ts";
import { type LinkHandle, portSocketOptions, webSocketOptions, wsProtocols } from "./link.ts";
import { startWsServer } from "./ws.ts";

/** Each relay forwards from one MessageChannel to the next, ending at the same loopback WS peer. */
export async function setupRelay(config: RunConfig): Promise<LinkHandle> {
  const server = await startWsServer(config);
  const channels = Array.from({ length: config.relayHops ?? 1 }, () => new MessageChannel());
  const ws = new WebSocket(server.url, wsProtocols(config), { perMessageDeflate: false });
  const relays: Relay[] = [];
  const stats: Record<string, () => StatsTree | undefined> = {};
  let endpoint: Endpoint;
  if (config.variant === "raw") {
    endpoint = rawFromNodePort(channels[0].port1);
    const outer = rawFromWs(ws);
    await outer.ready();
    channels.forEach(({ port2 }, i) => {
      const a = rawFromNodePort(port2);
      const b = channels[i + 1] ? rawFromNodePort(channels[i + 1].port1) : outer;
      stats["rawInner" + i] = () => a.stats?.();
      stats["rawOuter" + i] = () => b.stats?.();
      a.onMessage((data) => b.send(data));
      b.onMessage((data) => a.send(data));
      a.onClose(() => b.close());
      b.onClose(() => a.close());
    });
  } else {
    const port = (p: (typeof channels)[number]["port1"]) => socketFromPort(fromNodePort(p), portSocketOptions(config));
    endpoint = fromSocket(port(channels[0].port1));
    const outer = socketFromWebSocket(ws, webSocketOptions(config));
    const ready = [endpoint.ready(), opened(outer)];
    channels.forEach(({ port2 }, i) => {
      const a = port(port2);
      const b = channels[i + 1] ? port(channels[i + 1].port1) : outer;
      relays.push(relay(a, b, config.options.relay));
      ready.push(opened(a), opened(b));
      const suffix = i === 0 ? "" : String(i + 1);
      stats["relay" + suffix] = () => readStats(relays[i]);
      stats["relayInner" + suffix] = () => readStats(a);
      stats["relayOuter" + suffix] = () => readStats(b);
    });
    await Promise.all(ready);
  }
  return {
    endpoint,
    peerClose: server.peerClose,
    stats: () => Object.fromEntries(Object.entries(stats).map(([key, read]) => [key, read()])),
    async teardown() {
      endpoint.close();
      for (const r of relays) r.close();
      await Promise.all(relays.map((r) => r.done));
      for (const c of channels) {
        c.port1.close();
        c.port2.close();
      }
      ws.terminate();
      await server.stop();
    },
  };
}
