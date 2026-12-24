import { MessageChannel } from "node:worker_threads";

import {
  createPortFetch,
  PortBusyError,
  PortClosedError,
  PortFetchTimeoutError,
  RemoteFetchError,
} from "@electron-webhost/port-fetch";

import { weighted, equal, listeners, until } from "./checks.ts";
import {
  budget,
  checkFetch,
  chunkSize,
  cookies,
  fetchPeer,
  meteredPort,
  options,
  record,
  stream,
  verifyBody,
  windowBytes,
} from "./fetch-peer.ts";
import { local, type Call, type FetchPeer, type Host } from "./host.ts";
import type { Draw, FetchOp, PortLink, Workload } from "./types.ts";
export const weights = {
  get: 25,
  post: 17,
  slow: 10,
  sse: 6,
  busy: 8,
  "abort-head": 4,
  "abort-body": 5,
  "abort-done": 4,
  cancel: 5,
  drop: 2,
  throw: 3,
  "throw-body": 3,
  "error-body": 2,
  headers: 2,
  idle: 2,
  total: 2,
  disconnect: 2,
};

const warm = [
  ["get", "post"],
  ["slow", "abort-body", "sse", "abort-head"],
  ["throw", "throw-body", "error-body", "cancel"],
  ["drop", "drop", "get"],
  ["get", "post", "slow", "abort-done", "busy"],
  ["headers", "get"],
  ["idle", "get"],
  ["total", "get"],
  ["disconnect", "slow", "get"],
];
const timed = ["headers", "idle", "total"];
export function workload(host: Host, draw: Draw): Workload<FetchOp> {
  const primary = weighted(weights, draw);
  const sibling = weighted(
    Object.fromEntries(Object.entries(weights).filter(([k]) => ![...timed, "disconnect", "busy"].includes(k))),
    draw,
  );
  let conn: Awaited<ReturnType<typeof connect>> | undefined;

  let reuseUntil = 0;
  function plan(first: number, limit: number, w?: number): FetchOp[] {
    let kinds: string[];
    if (w !== undefined) kinds = warm[w];
    else {
      const lead = primary();
      const width = Math.min(limit, 1 + draw(budget));
      if (lead === "busy" && limit >= budget + 1) kinds = [...Array.from({ length: budget }, sibling), "busy"];
      else
        kinds = [
          lead === "busy" ? sibling() : lead,
          ...Array.from({ length: width - 1 }, () => (timed.includes(lead) ? "get" : sibling())),
        ];
    }
    const timeout = timed.includes(kinds[0]);
    const cut = kinds[0] === "disconnect";
    // On larger disconnect waves one request finishes successfully before its siblings lose the port.
    const survivor = cut && kinds.length > 2 ? kinds.length - 1 : -1;
    if (cut)
      kinds = kinds.map((kind, lane) => {
        if (!lane) return kind;
        if (lane === survivor) return "get";
        return w !== undefined ? kind : ["get", "slow", "sse"][draw(3)];
      });
    const existing = first < reuseUntil && !timeout && w === undefined ? conn : undefined;
    const connection = existing?.id ?? first;
    const link: PortLink = existing?.link ?? (w === 0 ? "same-thread" : w === 1 || draw(2) ? "worker" : "same-thread");
    const coalesce = existing?.coalesce ?? (w !== 0 && (w === 1 || !!draw(2)));
    if (!existing) reuseUntil = first + 4 + draw(12);
    if (cut || timeout) reuseUntil = 0;
    return kinds.map((kind, i) => {
      let count = [0, 1, 7, 32, 384][draw(5)];
      if (kind === "slow") count = 24;
      if (kind === "sse") count = 32;
      if (timeout) count = 1;
      if (w === 0) count = i === 0 ? 0 : 384;
      const size = kind === "slow" || count === 384 ? chunkSize : [64, 1024, chunkSize][draw(3)];
      return {
        connection,
        index: first + i,
        kind,
        count,
        size,
        link,
        coalesce,
        cut: cut && i !== survivor ? (i === 0 ? "headers" : "body") : undefined,
      };
    });
  }
  async function connect(op: FetchOp) {
    const { port1: raw, port2 } = new MessageChannel();
    const baseline = listeners(raw);
    const wire = meteredPort(raw, true);
    const client = createPortFetch(wire.port, {
      ...options(op.coalesce),
      headersTimeoutMs: op.kind === "headers" ? 160 : undefined,
      idleTimeoutMs: op.kind === "idle" ? 160 : undefined,
      timeoutMs: op.kind === "total" ? 160 : undefined,
    });
    if (op.index === 1 && process.env.SOAK_FAULT === "listener") raw.on("message", () => {});
    const call: Call<FetchPeer> =
      op.link === "worker" ? await host.fetch(op.connection, port2, op.coalesce) : local(fetchPeer(port2, op.coalesce));
    return { id: op.connection, link: op.link, coalesce: op.coalesce, client, raw, wire, baseline, call };
  }
  async function close() {
    if (!conn) return;
    const { call, raw, client, baseline, wire } = conn;
    await until("server live requests", async () => (await call("snapshot")).stats.activeRequests, 0);
    const peer = await call("snapshot");
    equal(
      "posted requests reached distinct handlers",
      [peer.stats.framesReceived.request, peer.handlers],
      [client.stats().framesSent.request, client.stats().framesSent.request],
    );
    checkFetch(client.stats());
    checkFetch(peer.stats);
    wire.check();
    equal("upload bytes consumed by handler", peer.uploadBytes, client.stats().bodyBytesSent);

    await call("dispose");
    raw.close();
    // createPortFetch installs connection-lifetime subscriptions and exposes no detach.
    await until("fetch port closed", wire.closed, true);
    wire.detach();
    equal("fetch client port listeners", listeners(raw), baseline);
    conn = undefined;
  }
  async function run(
    op: FetchOp,
    pair: Awaited<ReturnType<typeof connect>>,
    cutReady: () => Promise<void>,
    fullWindow: () => Promise<void>,
    beforeAbort: () => Promise<void>,
  ) {
    const { client, call, wire } = pair;
    const { index, kind, count, size } = op;
    const token = index;
    const ac = new AbortController();
    let sawHeaders = false;
    function request(id: number) {
      const query = new URLSearchParams({
        kind,
        token: String(id),
        count: String(count),
        size: String(size),
        cut: op.cut ?? "",
      });
      const init: RequestInit = { signal: ac.signal, headers: cookies.map((v) => ["set-cookie", v]) };
      if (kind === "post") Object.assign(init, { method: "POST", body: stream(id, count, size, wire), duplex: "half" });
      return new Request("https://soak.invalid/?" + query, init);
    }
    async function consume(id: number) {
      const response = await client(request(id));
      sawHeaders = true;
      equal("Set-Cookie sequence", response.headers.getSetCookie(), cookies);
      if (!response.body) throw new Error("missing response body");
      if (kind === "slow") {
        await until("slow stream fills its own window", () => wire.meter(id)?.received, windowBytes);
        await fullWindow();
      }
      if (op.cut === "body") {
        const reader = response.body.getReader();
        for (let seq = 0; ; seq++) {
          const { value, done } = await reader.read();
          equal(
            "interrupted body delivered an ordered prefix",
            done ? undefined : Buffer.from(value),
            record(token, seq, size, kind === "sse"),
          );
          if (seq === 0) await cutReady();
        }
      }
      if (["abort-body", "cancel", "drop", "idle", "total"].includes(kind)) {
        const reader = response.body.getReader();
        equal("first chunk before interruption", (await reader.read()).value?.length, size);
        // Nothing outlives this call: only garbage collection can end the request.
        if (kind === "drop") return;
        if (kind === "cancel") {
          await reader.cancel("consumer");
          return;
        }
        if (kind === "abort-body") {
          await beforeAbort();
          ac.abort();
        }
        await reader.read();
        throw new Error("expected body rejection, received another read");
      }
      await verifyBody(response.body, id, count, size, kind === "sse", kind === "slow");
      if (kind === "abort-done") ac.abort();
    }

    if (kind === "busy") {
      equal("full before deliberate busy request", client.stats().activeRequests, budget);
      const sent = client.stats().framesSent.request;
      const err: unknown = await client(request(token)).then(
        () => null,
        (e: unknown) => e,
      );
      equal(
        "busy admission",
        [err instanceof PortBusyError && err.budget, client.stats().framesSent.request, wire.meter(token)],
        ["requests", sent, undefined],
      );
      return "PortBusyError.requests";
    }
    // Attach rejection handling before triggering a cross-thread close/abort.
    const result = consume(token).then(
      () => ({ ok: true as const }),
      (error: unknown) => ({ ok: false as const, error }),
    );
    if (op.cut === "headers" || kind === "abort-head") {
      await until("handler entered", () => call("started", token), true);
      if (op.cut) await cutReady();
      else {
        await beforeAbort();
        ac.abort();
      }
    }
    const settled = await result;
    const error = settled.ok ? undefined : settled.error;
    let outcome = "success";
    if (op.cut) {
      equal(
        "outcome of interrupted request",
        [error instanceof PortClosedError, sawHeaders],
        [true, op.cut === "body"],
      );
      outcome = "PortClosedError";
    } else if (["headers", "idle", "total"].includes(kind)) {
      equal(
        "timeout class and phase",
        [error instanceof PortFetchTimeoutError, error instanceof PortFetchTimeoutError && error.phase],
        [true, kind],
      );
      equal("response headers before timeout", sawHeaders, kind !== "headers");
      outcome = "PortFetchTimeoutError." + kind;
    } else if (["throw", "throw-body", "error-body"].includes(kind)) {
      equal("response headers before remote failure", sawHeaders, kind !== "throw");
      const code = kind === "throw" ? "fetch-failed" : "body-failed";
      equal(
        "remote failure",
        [
          error instanceof RemoteFetchError,
          error instanceof RemoteFetchError && error.code,
          error instanceof RemoteFetchError && error.remoteName,
        ],
        [true, code, kind === "throw-body" ? "RangeError" : "TypeError"],
      );
      outcome = "RemoteFetchError." + code;
    } else if (kind === "abort-head" || kind === "abort-body") {
      equal("client abort reason", error, ac.signal.reason);
      outcome = "AbortError";
    } else if (!settled.ok) throw error;
    if (op.cut || ["abort-head", "abort-body", "cancel", "headers", "idle", "total"].includes(kind)) {
      await until("handler request.signal.aborted for " + token, () => call("aborted", token), true);
    }
    if (kind === "drop") {
      await until(
        "dropped body cancelled for " + token,
        () => {
          globalThis.gc?.();
          return call("aborted", token);
        },
        true,
      );
    }
    if (kind === "abort-done") equal("completed handler not cancelled", await call("aborted", token), false);
    if (kind === "drop") return "consumer-drop";
    return kind === "cancel" ? "consumer-cancel" : outcome;
  }
  return {
    warmWaves: warm.length,
    plan,
    close,
    async wave(ops, launch) {
      const first = ops[0];
      if (conn?.id !== first.connection) {
        await close();
        conn = await connect(first);
      }
      const pair = conn;
      const allReady = Promise.withResolvers<void>();
      let ready = 0;
      function cutReady() {
        if (++ready === ops.length) {
          equal(
            "disconnect affects exactly these live requests",
            pair.client.stats().activeRequests,
            ops.filter((op) => op.cut).length,
          );
          pair.raw.close();
          allReady.resolve();
        }
        return allReady.promise;
      }
      const overlap =
        !first.cut &&
        ops.some((op) => op.kind === "slow") &&
        ops.some((op) => op.kind === "abort-body" || op.kind === "abort-head");
      const full = Promise.withResolvers<void>(),
        aborted = Promise.withResolvers<void>();
      await Promise.all(
        ops.map((op) =>
          launch(op, async () => {
            const outcome = await run(
              op,
              pair,
              cutReady,
              async () => {
                full.resolve();
                if (overlap) await aborted.promise;
              },
              async () => {
                if (overlap) await full.promise;
              },
            );
            if (first.cut && !op.cut) void cutReady();
            if (outcome === "AbortError") aborted.resolve();
            return outcome;
          }),
        ),
      );
    },
  };
}
