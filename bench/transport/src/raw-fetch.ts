// Raw Node reference: multiplex heads by id and transfer native streams (including cancellation
// and their native pull backpressure). Both variants use the same Request, handler and reader.
import type { MessagePort } from "node:worker_threads";

import type { PortFetch } from "@electron-webhost/port-fetch";

interface Head {
  id: number;
  url: string;
  method: string;
  body: ReadableStream<Uint8Array> | null;
}
interface Reply {
  id: number;
  status: number;
  headers: [string, string][];
  body: ReadableStream<Uint8Array> | ArrayBuffer | null;
}
export function rawServe(port: MessagePort, handle: PortFetch) {
  let rawReplyHeads = 0;
  port.on("message", async (head: Head) => {
    const response = await handle(new Request(head.url, { method: head.method, body: head.body, duplex: "half" }));
    // A buffered JSON RPC can put its whole response in the raw reply. Streaming
    // cases transfer a reader so time to headers, cancellation and pull still work.
    const body = head.url.endsWith("/json") ? await response.arrayBuffer() : response.body;
    const reply: Reply = { id: head.id, status: response.status, headers: [...response.headers], body };
    rawReplyHeads++;
    port.postMessage(reply, reply.body ? [reply.body] : []);
  });
  return { stats: () => ({ rawReplyHeads }), close: () => port.close() };
}
export function rawClient(port: MessagePort): PortFetch {
  let id = 0;
  const waiting = new Map<number, { resolve: (r: Response) => void; reject: (e: Error) => void }>();
  port.on("message", (reply: Reply) => {
    waiting.get(reply.id)?.resolve(new Response(reply.body, { status: reply.status, headers: reply.headers }));
    waiting.delete(reply.id);
  });
  port.once("close", () => {
    for (const waiter of waiting.values()) waiter.reject(new Error("raw port closed"));
    waiting.clear();
  });
  const fetch: PortFetch = (request) =>
    new Promise((resolve, reject) => {
      const head: Head = { id: ++id, url: request.url, method: request.method, body: request.body };
      waiting.set(id, { resolve, reject });
      port.postMessage(head, head.body ? [head.body] : []);
    });
  return Object.assign(fetch, { stats: () => ({ rawRequestHeads: id }) });
}
