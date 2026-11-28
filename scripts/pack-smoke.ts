import assert from "node:assert/strict";
import { execFileSync, execSync } from "node:child_process";
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const root = resolve(import.meta.dirname, "..");
const pnpm = process.env.npm_execpath;
assert(pnpm, "Run with pnpm test:pack");
const isScript = /\.(?:cjs|mjs|js)$/i.test(pnpm);
const consumerNode = process.env.PACK_SMOKE_NODE ?? process.execPath;

const consumers = {
  "port-fetch": `
import { createPortFetch, fromNodePort, servePort } from "@electron-webhost/port-fetch";
const server = servePort(fromNodePort(port2), async (request) => {
  const headers = new Headers();
  headers.append("set-cookie", "a=1");
  headers.append("set-cookie", "b=2");
  return new Response(await request.text(), { status: 201, headers });
});
try {
  const fetch = createPortFetch(fromNodePort(port1));
  const response = await fetch(new Request("https://transport.example/", { method: "POST", body: "hello" }));
  assert.equal(response.status, 201);
  assert.deepEqual(response.headers.getSetCookie(), ["a=1", "b=2"]);
  assert.equal(await response.text(), "hello");
} finally {
  server.close();
  port1.close();
  port2.close();
}`,
  "port-socket": `
import { CREDIT_SUBPROTOCOL, fromNodePort, opened, socketFromPort } from "@electron-webhost/port-socket";
assert.equal(CREDIT_SUBPROTOCOL, "port-socket.credit.v1");
const left = socketFromPort(fromNodePort(port1));
const right = socketFromPort(fromNodePort(port2));
try {
  await Promise.all([opened(left), opened(right)]);
  const atLeft = new Promise((resolve) => left.onMessage(resolve));
  const atRight = new Promise((resolve) => right.onMessage(resolve));
  left.send("ping");
  right.send(Uint8Array.of(42));
  assert.equal(await atRight, "ping");
  assert.deepEqual(await atLeft, Uint8Array.of(42));
  await Promise.all([left.whenDrained(), right.whenDrained()]);
} finally {
  left.close();
  right.close();
}`,
};

for (const [name, example] of Object.entries(consumers)) {
  const directory = join(root, "packages", name);
  const consumer = mkdtempSync(join(tmpdir(), name + "-consumer-"));
  try {
    execFileSync(
      isScript ? process.execPath : pnpm,
      [...(isScript ? [pnpm] : []), "pack", "--pack-destination", consumer],
      {
        cwd: directory,
        stdio: "inherit",
      },
    );
    const archives = readdirSync(consumer).filter((file) => file.endsWith(".tgz"));
    assert.equal(archives.length, 1);
    const [archive] = archives;
    const expected = ["package.json", "LICENSE", "README.md", "CHANGELOG.md", "dist/spec.md"];
    for (const file of readdirSync(join(directory, "src"))) {
      if (!file.endsWith(".ts") || /\.(?:spec|test)\.ts$/.test(file)) continue;
      const stem = file.slice(0, -3);
      expected.push("dist/" + stem + ".js", "dist/" + stem + ".d.ts");
    }
    const entries = execFileSync("tar", ["-tzf", archive], { cwd: consumer, encoding: "utf8" }).trim().split(/\r?\n/);
    assert.deepEqual(
      entries.filter((path) => !path.endsWith("/")).toSorted(),
      expected.map((path) => "package/" + path).toSorted(),
    );
    writeFileSync(
      join(consumer, "package.json"),
      JSON.stringify({
        private: true,
        type: "module",
        dependencies: { ["@electron-webhost/" + name]: "file:./" + archive },
      }),
    );
    execSync("npm install --offline --ignore-scripts --no-audit --no-fund", {
      cwd: consumer,
      env: { ...process.env, npm_config_cache: join(consumer, ".npm") },
      stdio: "inherit",
    });
    const program = `import assert from "node:assert/strict";
import { MessageChannel } from "node:worker_threads";
const { port1, port2 } = new MessageChannel();
${example}\n`;
    writeFileSync(join(consumer, "consumer.mjs"), program);
    execFileSync(consumerNode, ["consumer.mjs"], { cwd: consumer, stdio: "inherit", timeout: 30_000 });
    const typeChecks =
      name === "port-socket"
        ? `
import type {
  MessagePortSocket, MessagePortSocketOptions, PortSocket, PortSocketCloseInfo, PortSocketState, PortSocketStats,
} from "@electron-webhost/port-socket";

function adapt(port: typeof port1, options: MessagePortSocketOptions): PortSocket {
  const transport: MessagePortSocket = socketFromPort(fromNodePort(port), options);
  return transport;
}
const common: PortSocket = left;
const state: PortSocketState = common.state;
const stats: PortSocketStats = common.stats();
common.onClose((info: PortSocketCloseInfo) => console.log(info.code));
`
        : "";
    writeFileSync(join(consumer, "consumer.ts"), program + typeChecks);
    writeFileSync(
      join(consumer, "tsconfig.json"),
      JSON.stringify({
        compilerOptions: {
          module: "NodeNext",
          target: "ES2022",
          lib: ["ES2023"],
          strict: true,
          noEmit: true,
          types: ["node"],
          typeRoots: [join(root, "node_modules/@types")],
        },
      }),
    );
    execSync("tsc -p tsconfig.json", { cwd: consumer, stdio: "inherit" });
    console.log("Verified " + name + " with " + consumerNode);
  } finally {
    rmSync(consumer, { recursive: true, force: true, maxRetries: 5 });
  }
}
