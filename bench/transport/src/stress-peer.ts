import type { Endpoint } from "./endpoint.ts";
// A one-byte storm must put one byte on the socket, without the scheduler's sequence header.
export function stressPeer(endpoint: Endpoint, name: string) {
  if (name === "socket-death") {
    let release: (() => void) | undefined;
    const stalled = new Promise<void>((resolve) => {
      release = resolve;
    });
    endpoint.onMessage(() => stalled);
    endpoint.onClose(() => release?.());
  } else {
    let bytes = 0;
    endpoint.onMessage((data) => {
      if (data === "count") endpoint.send(String(bytes));
      else if (data instanceof Uint8Array && data.length === 1) bytes++;
    });
  }
  return { stop: () => endpoint.close() };
}
