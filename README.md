# Electron WebHost transport

| Package                                                         | Use it for                                                                                                                                         |
| --------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| [@electron-webhost/port-fetch](packages/port-fetch/README.md)   | A Fetch handler on the other end of a message port. Multiplex requests, return responses at headers and stream each body with its own byte window. |
| [@electron-webhost/port-socket](packages/port-socket/README.md) | Ordered text and binary messages in either direction. Adapt a port or WebSocket and relay between two sockets with backpressure.                   |

Both packages are ESM-only with TypeScript declarations, zero runtime dependencies and no Electron peer dependency. They support Node worker threads, DOM ports and Electron main or utility ports. Port-socket exposes a common `PortSocket` interface for both port and WebSocket transports. Node 22 is the supported minimum. The [transport contract](docs/spec.md) defines cancellation, flow control and relay closure.

## Main process to utility process with port-fetch

In an ESM main process, create a port pair after Electron is ready. Transfer one end after the utility process emits `spawn`. Put a UTF-8 file named `health.txt` containing `ok` beside `utility.mjs`. The utility serves this file at `/health` and passes the request's abort signal to the file read.

```js
// main.mjs
import { once } from "node:events";
import { fileURLToPath } from "node:url";

import { createPortFetch, fromElectronPort } from "@electron-webhost/port-fetch";
import { app, MessageChannelMain, utilityProcess } from "electron";

app.whenReady().then(async () => {
  const child = utilityProcess.fork(fileURLToPath(new URL("./utility.mjs", import.meta.url)));
  await once(child, "spawn");
  const { port1, port2 } = new MessageChannelMain();
  try {
    child.postMessage("fetch", [port2]);
    const fetch = createPortFetch(fromElectronPort(port1), { headersTimeoutMs: 5000 });
    const response = await fetch(new Request("https://service.example/health"));
    console.log(await response.text()); // ok
  } finally {
    port1.close();
    child.kill();
    app.quit();
  }
});
```

```js
// utility.mjs
import { readFile } from "node:fs/promises";

import { fromElectronPort, servePort } from "@electron-webhost/port-fetch";

process.parentPort.once("message", ({ ports }) => {
  servePort(fromElectronPort(ports[0]), async (request) => {
    if (new URL(request.url).pathname !== "/health") return new Response(null, { status: 404 });
    const text = await readFile(new URL("./health.txt", import.meta.url), { encoding: "utf8", signal: request.signal });
    return new Response(text);
  });
});
```

## Renderer to main to an external WebSocket

The main process uses the `ws` client. Install `ws` in the Electron application and `@types/ws` for its TypeScript build. The main process owns the remote URL. In this example, `win` is the application's trusted `BrowserWindow` and `upstreamURL` is its configured WebSocket endpoint. Call `connectWindow` after the trusted page finishes loading with the preload below. For a sandboxed window, bundle the preload as CommonJS with `electron` external. The relay can accept renderer messages while the external socket is connecting.

```ts
// Main process
import { fromElectronPort, relay, socketFromPort, socketFromWebSocket } from "@electron-webhost/port-socket";
import { type BrowserWindow, MessageChannelMain } from "electron";
import WebSocket from "ws";

export function connectWindow(win: BrowserWindow, upstreamURL: string) {
  const { port1, port2 } = new MessageChannelMain();
  const local = socketFromPort(fromElectronPort(port1));
  const upstream = socketFromWebSocket(new WebSocket(upstreamURL));
  const link = relay(local, upstream);
  win.webContents.postMessage("transport-port", null, [port2]);
  win.once("closed", () => link.close());
}
```

```js
// Renderer preload
import { fromEventTargetPort, opened, socketFromPort } from "@electron-webhost/port-socket";
import { ipcRenderer } from "electron";

ipcRenderer.once("transport-port", async ({ ports }) => {
  const socket = socketFromPort(fromEventTargetPort(ports[0]));
  socket.onMessage((data) => console.log(data));
  await opened(socket);
  socket.send("hello");
  await socket.whenDrained();
});
```

## Development and verification

Use Node `^24.15.0 || >=26.0.0` and pnpm 12.14.0. From the repository root, run:

```sh
pnpm install --frozen-lockfile
pnpm check
pnpm bench --suite smoke
```

- `pnpm check` runs lint, formatting checks, type checks, all three Vitest projects and the tarball tests. Use `pnpm fmt` to format files and `pnpm lint:fix` for automatic lint fixes.
- `pnpm build` emits both public packages under their respective `dist/` directories. Tests and benchmarks that import a package by name use the built entry point.
- `pnpm test:pack` builds and packs each package, checks its file list, installs the tarball in a temporary project, exchanges messages over Node worker-thread ports and type-checks the same consumer. Set `PACK_SMOKE_NODE` to a Node executable to run the ESM consumer on a different Node version.
- WebSocket integration tests and the [benchmark](bench/transport/README.md) use loopback WebSocket listeners. Benchmark results are written under `bench/transport/results/`.

For reproducible long-running workloads, see the [soak test](docs/testing.md).

## Publishing

Versions and tags are independent for the two packages. Update the selected package's version and changelog, then run `pnpm check`.

For the first publication of **each** package, an npm maintainer packs that package and publishes its tarball manually. For example, from the repository root:

```sh
cd packages/port-fetch
pnpm pack
npm publish ./electron-webhost-port-fetch-0.1.0.tgz --access public
```

Use `packages/port-socket` and its matching archive for the other package. After each first publish, open that package's settings on npmjs.com and configure a GitHub Actions trusted publisher with owner `electron-webhost`, repository `transport` and workflow filename `release.yml`.

Leave the environment field empty for this workflow.

For subsequent releases, tag the reviewed revision with `port-fetch-v<version>` or `port-socket-v<version>` and push that tag. The release workflow verifies the tag against the selected manifest and skips an existing npm version. For a new version it checks the workspace, packs the selected package, and publishes its tarball with npm OIDC and `--provenance`.
