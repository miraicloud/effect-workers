// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Context, Effect, Layer } from "effect";
import { ServerTiming, WaitUntil, Worker } from "../src/index.ts";
import { CacheControl, MemoryCache, SizeOf, WorkersCache } from "../src/cache.ts";
import { DurableObject } from "../src/durable-object.ts";
import { Http } from "../src/http.ts";
import { TestExecutionContext, WorkerTest } from "../src/testing.ts";

describe("Http Web Response & CORS helpers", () => {
  test("corsHeaders, preflight, and withCors apply default and custom CORS headers", () => {
    const defaults = Http.corsHeaders();
    expect(defaults["access-control-allow-origin"]).toBe("*");
    expect(defaults["access-control-allow-methods"]).toBe("GET, HEAD, POST, OPTIONS");
    expect(defaults["access-control-allow-headers"]).toBe("authorization, x-api-key, content-type");
    expect(defaults["access-control-expose-headers"]).toBe("*");

    const custom = Http.corsHeaders({
      origin: "https://mirai.cloud",
      methods: "GET, OPTIONS",
      headers: "authorization, range",
      credentials: true,
      maxAge: 600,
    });
    expect(custom["access-control-allow-origin"]).toBe("https://mirai.cloud");
    expect(custom["access-control-allow-credentials"]).toBe("true");
    expect(custom["access-control-max-age"]).toBe("600");

    const pre = Http.preflight({ headers: "authorization, range" });
    expect(pre.status).toBe(204);
    expect(pre.headers.get("access-control-max-age")).toBe("86400");
    expect(pre.headers.get("access-control-allow-headers")).toBe("authorization, range");

    const orig = new Response("ok", { status: 201, headers: { "x-custom": "1" } });
    const withCors = Http.withCors(orig);
    expect(withCors.status).toBe(201);
    expect(withCors.headers.get("x-custom")).toBe("1");
    expect(withCors.headers.get("access-control-allow-origin")).toBe("*");

    // Security invariant: never emit wildcard "*" with credentials: true
    const badCreds = Http.corsHeaders({ credentials: true });
    expect(badCreds["access-control-allow-origin"]).toBeUndefined();
    expect(badCreds["access-control-allow-credentials"]).toBeUndefined();
  });

  test("corsForRequest, preflightForRequest, and withCorsForRequest enforce dynamic Origin allowlists and Vary: Origin", () => {
    const allowedList = ["https://spooky.sh", "https://dashboard.spooky.sh"];
    const allowedSet = new Set(allowedList);
    const allowedFn = (o: string) => o.endsWith(".spooky.sh");

    const reqAllowed = new Request("https://api.spooky.sh/v1", {
      headers: { origin: "https://dashboard.spooky.sh" },
    });
    const reqBlocked = new Request("https://api.spooky.sh/v1", {
      headers: { origin: "https://evil.example.com" },
    });
    const reqNoOrigin = new Request("https://api.spooky.sh/v1");
    const reqStarOrigin = new Request("https://api.spooky.sh/v1", { headers: { origin: "*" } });

    // Array allowlist match with credentials
    const hArr = Http.corsForRequest(reqAllowed, { allowedOrigins: allowedList, credentials: true });
    expect(hArr["access-control-allow-origin"]).toBe("https://dashboard.spooky.sh");
    expect(hArr["access-control-allow-credentials"]).toBe("true");
    expect(hArr.vary).toBe("Origin");

    // Set allowlist match
    const hSet = Http.corsForRequest(reqAllowed, { allowedOrigins: allowedSet, credentials: true });
    expect(hSet["access-control-allow-origin"]).toBe("https://dashboard.spooky.sh");
    expect(hSet.vary).toBe("Origin");

    // Predicate allowlist match
    const hFn = Http.corsForRequest(reqAllowed, { allowedOrigins: allowedFn, credentials: true });
    expect(hFn["access-control-allow-origin"]).toBe("https://dashboard.spooky.sh");
    expect(hFn.vary).toBe("Origin");

    // Unmatched origin omits ACAO & credentials but ALWAYS emits Vary: Origin
    const hBlocked = Http.corsForRequest(reqBlocked, { allowedOrigins: allowedList, credentials: true });
    expect(hBlocked["access-control-allow-origin"]).toBeUndefined();
    expect(hBlocked["access-control-allow-credentials"]).toBeUndefined();
    expect(hBlocked.vary).toBe("Origin");

    // Missing Origin header omits ACAO & credentials but still emits Vary: Origin
    const hMissing = Http.corsForRequest(reqNoOrigin, { allowedOrigins: allowedList, credentials: true });
    expect(hMissing["access-control-allow-origin"]).toBeUndefined();
    expect(hMissing["access-control-allow-credentials"]).toBeUndefined();
    expect(hMissing.vary).toBe("Origin");

    // Literal "*" Origin is never reflected even if predicate returns true, and credentials + wildcard is forbidden
    const hStar = Http.corsForRequest(reqStarOrigin, { allowedOrigins: () => true, credentials: true });
    expect(hStar["access-control-allow-origin"]).toBeUndefined();
    expect(hStar["access-control-allow-credentials"]).toBeUndefined();
    const hStaticCreds = Http.corsForRequest(reqAllowed, { origin: "*", credentials: true });
    expect(hStaticCreds["access-control-allow-origin"]).toBeUndefined();
    expect(hStaticCreds["access-control-allow-credentials"]).toBeUndefined();

    // preflightForRequest returns 204 with reflected origin, max-age=86400, and Vary: Origin
    const pre = Http.preflightForRequest(reqAllowed, { allowedOrigins: allowedList, credentials: true });
    expect(pre.status).toBe(204);
    expect(pre.headers.get("access-control-allow-origin")).toBe("https://dashboard.spooky.sh");
    expect(pre.headers.get("access-control-allow-credentials")).toBe("true");
    expect(pre.headers.get("access-control-max-age")).toBe("86400");
    expect(pre.headers.get("vary")).toBe("Origin");

    // withCorsForRequest merges Vary cleanly without duplicating case-insensitively
    const baseWithVary = new Response("ok", { headers: { vary: "Accept" } });
    const merged = Http.withCorsForRequest(reqAllowed, baseWithVary, { allowedOrigins: allowedList, credentials: true });
    expect(merged.headers.get("vary")).toBe("Accept, Origin");
    expect(merged.headers.get("access-control-allow-origin")).toBe("https://dashboard.spooky.sh");
    expect(baseWithVary.headers.get("vary")).toBe("Accept"); // original untouched

    const baseAlreadyOrigin = new Response("ok", { headers: { vary: "Accept, origin, Accept-Encoding" } });
    const deduped = Http.withCorsForRequest(reqBlocked, baseAlreadyOrigin, { allowedOrigins: allowedList });
    expect(deduped.headers.get("vary")).toBe("Accept, origin, Accept-Encoding");
    expect(deduped.headers.get("access-control-allow-origin")).toBeNull();
  });

  test("json, text, errorJson, methodNotAllowed, and headOf produce canonical responses", async () => {
    const j = Http.json({ ok: true }, { status: 201, cors: true, cacheControl: "public, max-age=5", headers: { "x-id": "7" } });
    expect(j.status).toBe(201);
    expect(j.headers.get("content-type")).toBe("application/json; charset=utf-8");
    expect(j.headers.get("cache-control")).toBe("public, max-age=5");
    expect(j.headers.get("access-control-allow-origin")).toBe("*");
    expect(j.headers.get("x-id")).toBe("7");
    expect(await j.json()).toEqual({ ok: true });

    const t = Http.text("boom", { status: 503, headers: { "server-timing": "r2;dur=3" } });
    expect(t.status).toBe(503);
    expect(t.headers.get("content-type")).toBe("text/plain; charset=utf-8");
    expect(t.headers.get("cache-control")).toBe("no-store");
    expect(t.headers.get("server-timing")).toBe("r2;dur=3");
    expect(await t.text()).toBe("boom");

    const e = Http.errorJson(400, "Invalid", "bad param", { details: { field: "id" }, cors: true });
    expect(e.status).toBe(400);
    expect(e.headers.get("cache-control")).toBe("no-store");
    expect(e.headers.get("access-control-allow-origin")).toBe("*");
    expect(await e.json()).toEqual({ _tag: "Invalid", error: "Invalid", message: "bad param", details: { field: "id" } });

    const mna = Http.methodNotAllowed("GET, HEAD, OPTIONS", { cors: true });
    expect(mna.status).toBe(405);
    expect(mna.headers.get("allow")).toBe("GET, HEAD, OPTIONS");
    expect(await mna.json()).toEqual({
      _tag: "MethodNotAllowed",
      error: "MethodNotAllowed",
      message: "Allowed methods: GET, HEAD, OPTIONS",
    });

    const head = Http.headOf(j);
    expect(head.status).toBe(201);
    expect(head.headers.get("x-id")).toBe("7");
    expect(await head.text()).toBe("");
  });
});

describe("ServerTiming.format & ServerTiming.merge", () => {
  test("formats entries and merges upstream headers cleanly", () => {
    const formatted = ServerTiming.format([
      { name: "r2-block", dur: 12.346, desc: "b=4" },
      { name: "l1", desc: "hit" },
    ]);
    expect(formatted).toBe('r2-block;dur=12.35;desc="b=4", l1;desc="hit"');
    expect(ServerTiming.merge(null, undefined, "", "  ")).toBeUndefined();
    expect(ServerTiming.merge("upstream;dur=4", undefined, formatted)).toBe(
      'upstream;dur=4, r2-block;dur=12.35;desc="b=4", l1;desc="hit"',
    );

    const base = new Response("ok", { headers: { "server-timing": "up;dur=1" } });
    const timed = ServerTiming.withResponse(base, [{ name: "verify", desc: "engine" }]);
    expect(timed.headers.get("server-timing")).toBe('up;dur=1, verify;desc="engine"');
    expect(ServerTiming.withResponse(base, [])).toBe(base);
  });
});

describe("WaitUntil.toCallback & Worker.Entrypoint", () => {
  test("WaitUntil.toCallback schedules promises onto ctx.waitUntil", async () => {
    let completed = false;
    const worker = Worker.make({
      fetch: () =>
        Effect.gen(function* () {
          const waitUntilFn = yield* WaitUntil.toCallback;
          waitUntilFn(
            Promise.resolve().then(() => {
              completed = true;
            }),
          );
          return Http.json({ scheduled: true });
        }),
    });

    const t = WorkerTest.make(worker);
    const res = await t.fetch("https://example.com/");
    expect(res.status).toBe(200);
    await t.drainWaitUntil();
    expect(completed).toBe(true);
  });

  test("worker.Entrypoint delegates fetch, scheduled, and runRpc with stamped env & isolate state", async () => {
    interface TestEnv {
      readonly GREETING: string;
      readonly COUNTER: { inc(): number };
    }
    const TestEnvTag = Worker.env<TestEnv>();

    class Prefix extends Context.Service<Prefix, string>()("test/Prefix") {}

    const cronSeen: string[] = [];
    const worker = Worker.make({
      env: TestEnvTag,
      isolate: Layer.succeed(Prefix, "v2"),
      fetch: () =>
        Effect.gen(function* () {
          const env = yield* TestEnvTag;
          const prefix = yield* Prefix;
          return Http.json({ msg: `${prefix}:${env.GREETING}` });
        }),
      scheduled: (controller) =>
        Effect.sync(() => {
          cronSeen.push(controller.cron);
        }),
    });

    class CustomRpcEntrypoint extends worker.Entrypoint {
      greet(name: string): Promise<string> {
        return this.runRpc(
          Effect.gen(function* () {
            const env = yield* TestEnvTag;
            const prefix = yield* Prefix;
            const n = env.COUNTER.inc();
            return `${prefix}:${env.GREETING}:${name}:${n}`;
          }),
        );
      }
    }

    let count = 0;
    const ctx = new TestExecutionContext();
    const env: TestEnv = {
      GREETING: "hello",
      COUNTER: { inc: () => ++count },
    };
    const instance = new CustomRpcEntrypoint(ctx, env);

    const res = await instance.fetch(new Request("https://example.com/"));
    expect(await res.json()).toEqual({ msg: "v2:hello" });

    expect(await instance.greet("sui")).toBe("v2:hello:sui:1");

    await instance.scheduled!({ cron: "*/2 * * * *", scheduledTime: Date.now() });
    expect(cronSeen).toEqual(["*/2 * * * *"]);
  });
});

describe("Round 3 helpers: WorkersCache onError, CacheControl presets, DurableObject.namedStub", () => {
  test("CacheControl presets format immutable, noStore, and public TTL headers", () => {
    expect(CacheControl.immutable).toBe("public, max-age=31536000, immutable");
    expect(CacheControl.noStore).toBe("no-store");
    expect(CacheControl.public(60)).toBe("public, max-age=60");
    expect(CacheControl.public("1 day", { immutable: true })).toBe("public, max-age=86400, immutable");
    expect(CacheControl.public(30, { sMaxAge: 60, staleWhileRevalidate: 120 })).toBe(
      "public, max-age=30, s-maxage=60, stale-while-revalidate=120",
    );
  });

  test("WorkersCache.makeHandler onError maps origin exceptions and enforces no-store", async () => {
    const handler = WorkersCache.makeHandler({
      version: "v1",
      resolve: async () => {
        throw new Error("R2 down");
      },
      onError: (err) =>
        new Response(err instanceof Error ? err.message : String(err), {
          status: 503,
          headers: { "cache-control": "public, max-age=3600" },
        }),
    });

    const res = await handler(new Request("https://cache.internal/c/v1/pkg/0x2"));
    expect(res.status).toBe(503);
    expect(res.headers.get("cache-control")).toBe("no-store");
    expect(await res.text()).toBe("R2 down");
  });

  test("DurableObject.namedStub resolves idFromName + get with optional locationHint", () => {
    const seen: Array<{ id: string; opts?: unknown }> = [];
    const ns = {
      idFromName: (name: string) => `id:${name}`,
      get: (id: string, opts?: { readonly locationHint?: string }) => {
        seen.push({ id, opts });
        return { stubId: id };
      },
    };

    expect(DurableObject.namedStub(ns, "mainnet")).toEqual({ stubId: "id:mainnet" });
    expect(DurableObject.namedStub(ns, "mainnet", { locationHint: "wnam" })).toEqual({ stubId: "id:mainnet" });
    expect(seen).toEqual([
      { id: "id:mainnet", opts: undefined },
      { id: "id:mainnet", opts: { locationHint: "wnam" } },
    ]);
  });

  test("MemoryCache.isolate keysSync, entriesSync, and explicit now override honor TTL without mutating stats", () => {
    const store = MemoryCache.isolate<string, string>({
      name: "test-sync",
      maxBytes: 4096,
      sizeOf: SizeOf.utf8,
    });
    store.setSync("perm", "a", { now: 1000 });
    store.setSync("ephem", "b", { ttl: 500, now: 1000 });

    expect(store.keysSync(1200)).toEqual(["perm", "ephem"]);
    expect(store.entriesSync(1200)).toEqual([
      ["perm", "a"],
      ["ephem", "b"],
    ]);
    expect(store.keysSync(1600)).toEqual(["perm"]);
    expect(store.entriesSync(1600)).toEqual([["perm", "a"]]);
    expect(store.statsSync().hits).toBe(0);
    expect(store.statsSync().misses).toBe(0);
    expect(store.getSync("ephem", 1600)).toBeUndefined();
    expect(store.getSync("perm", 1600)).toBe("a");
    expect(store.statsSync().hits).toBe(1);
    expect(store.statsSync().misses).toBe(1);
  });

  test("ServerTiming.parse round-trips ServerTiming.format including quoted commas and missing params", () => {
    const formatted = ServerTiming.format([
      { name: "r2-get", dur: 12.34, desc: "640 B, apac" },
      { name: "cache", desc: "HIT" },
      { name: "decode", dur: 0.5 },
    ]);
    expect(ServerTiming.parse(formatted)).toEqual([
      { name: "r2-get", dur: 12.34, desc: "640 B, apac" },
      { name: "cache", desc: "HIT" },
      { name: "decode", dur: 0.5 },
    ]);
    expect(ServerTiming.parse(null)).toEqual([]);
    expect(ServerTiming.parse(undefined)).toEqual([]);
    expect(ServerTiming.parse("   ")).toEqual([]);
    expect(ServerTiming.parse('edge;dur=bad;desc="ok"')).toEqual([{ name: "edge", desc: "ok" }]);
  });
});
