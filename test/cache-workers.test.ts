// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Effect } from "effect";
import { TestClock } from "effect/testing";
import {
  buildCacheUrl,
  DEFAULT_MAX_BODY_BYTES,
  formatCacheControl,
  fromBase64Url,
  isHitStatus,
  normalizeCacheStatus,
  toBase64Url,
  WorkersCache,
} from "../src/cache/workers.ts";

const runWithClock = <A, E>(fx: Effect.Effect<A, E>) =>
  Effect.runPromise(Effect.provide(fx, TestClock.layer()));

describe("WorkersCache (Cloudflare Tiered Workers Cache L2)", () => {
  test("buildCacheUrl builds deterministic /c/<version>/... URLs with sorted query params", () => {
    const a = buildCacheUrl("https://cache.internal/", "v2", "blocks/42", { z: "1", a: "2" });
    const b = buildCacheUrl("https://cache.internal", "v2", "/blocks/42", { a: "2", z: "1" });
    expect(a).toBe("https://cache.internal/c/v2/blocks/42?a=2&z=1");
    expect(a).toBe(b);
  });

  test("cf-cache-status normalization treats HIT|STALE|UPDATING|REVALIDATED as HIT", () => {
    for (const s of ["HIT", "hit", "STALE", "UPDATING", "REVALIDATED"]) {
      expect(isHitStatus(s)).toBe(true);
      expect(normalizeCacheStatus(s)).toBe("HIT");
    }
    expect(isHitStatus("MISS")).toBe(false);
    expect(normalizeCacheStatus("MISS")).toBe("MISS");
    expect(normalizeCacheStatus("EXPIRED")).toBe("MISS");
    expect(normalizeCacheStatus("DYNAMIC")).toBe("MISS");
    expect(normalizeCacheStatus(null)).toBe("MISS");
    expect(normalizeCacheStatus("BYPASS")).toBe("BYPASS");
  });

  test("base64url helpers round-trip binary payloads and reject invalid input", () => {
    const sample = new Uint8Array([0, 1, 2, 62, 63, 250, 251, 255]);
    const encoded = toBase64Url(sample);
    expect(encoded).not.toContain("+");
    expect(encoded).not.toContain("/");
    expect(encoded).not.toContain("=");
    expect(fromBase64Url(encoded)).toEqual(sample);
    expect(fromBase64Url("not valid!!")).toBeUndefined();
  });

  test("formatCacheControl formats public, max-age, s-maxage, immutable, swr, and no-store", () => {
    expect(
      formatCacheControl({
        maxAge: 60,
        sMaxAge: "1 hour",
        immutable: true,
        staleWhileRevalidate: "30 seconds",
      }),
    ).toBe("public, max-age=60, s-maxage=3600, immutable, stale-while-revalidate=30");
    expect(formatCacheControl({ noStore: true, maxAge: 60 })).toBe("no-store");
    expect(formatCacheControl({})).toBe("no-store");
  });

  test("strips sensitive inbound headers and forwards safe headers", async () => {
    const seen: Array<Headers> = [];
    const handler = WorkersCache.makeHandler({
      version: "v1",
      defaultPolicy: { maxAge: 60 },
      resolve: (ctx) => {
        seen.push(ctx.request.headers);
        return new Response("ok");
      },
    });

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* WorkersCache;
        const res = yield* cache.get("/items/1", {
          headers: {
            authorization: "Bearer SECRET",
            cookie: "session=SECRET",
            "x-api-key": "mk_live_SECRET",
            "proxy-authorization": "Basic SECRET",
            "x-tenant": "public-chain",
          },
        });
        expect(res.response.status).toBe(200);
        expect(res.status).toBe("MISS");
      }).pipe(Effect.provide(WorkersCache.layerTest(handler))),
    );

    expect(seen).toHaveLength(1);
    const h = seen[0]!;
    expect(h.get("authorization")).toBeNull();
    expect(h.get("cookie")).toBeNull();
    expect(h.get("x-api-key")).toBeNull();
    expect(h.get("proxy-authorization")).toBeNull();
    expect(h.get("x-tenant")).toBe("public-chain");
  });

  test("POST <= maxBodyBytes uses SHA-256 synthetic GET + base64url header and caches hits; > 6144 B bypasses", async () => {
    let originCalls = 0;
    const handler = WorkersCache.makeHandler({
      version: "v1",
      defaultPolicy: { maxAge: 30, sMaxAge: 120 },
      resolve: (ctx) => {
        originCalls++;
        const text = ctx.body ? new TextDecoder().decode(ctx.body) : "";
        return new Response(
          JSON.stringify({
            call: originCalls,
            bytes: ctx.body?.byteLength ?? 0,
            bypassed: ctx.bypassed,
            echo: text.slice(0, 32),
          }),
          { headers: { "content-type": "application/json" } },
        );
      },
    });

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* WorkersCache;

        // Small POST payload -> cached synthetic GET
        const body = JSON.stringify({ jsonrpc: "2.0", id: 1, method: "eth_blockNumber", params: [] });
        const r1 = yield* cache.post("/rpc", body);
        expect(r1.status).toBe("MISS");
        expect(r1.bypassed).toBe(false);
        expect(yield* Effect.promise(() => r1.response.json())).toMatchObject({ call: 1, bypassed: false });

        // Identical POST payload -> HIT from simulated Tiered Cache (origin not called!)
        const r2 = yield* cache.post("/rpc", body);
        expect(r2.status).toBe("HIT");
        expect(r2.bypassed).toBe(false);
        expect(originCalls).toBe(1);
        expect(yield* Effect.promise(() => r2.response.json())).toMatchObject({ call: 1 });

        // Different POST payload -> distinct SHA-256 -> MISS
        const other = JSON.stringify({ jsonrpc: "2.0", id: 2, method: "eth_chainId", params: [] });
        const r3 = yield* cache.post("/rpc", other);
        expect(r3.status).toBe("MISS");
        expect(originCalls).toBe(2);

        // Oversize POST (> DEFAULT_MAX_BODY_BYTES = 6144) -> BYPASS every time!
        const largeBody = "x".repeat(DEFAULT_MAX_BODY_BYTES + 1);
        const b1 = yield* cache.post("/rpc", largeBody);
        const b2 = yield* cache.post("/rpc", largeBody);
        expect(b1.status).toBe("BYPASS");
        expect(b1.bypassed).toBe(true);
        expect(b2.status).toBe("BYPASS");
        expect(b2.bypassed).toBe(true);
        expect(b1.response.headers.get("cache-control")).toBe("no-store");
        expect(originCalls).toBe(4);
      }).pipe(Effect.provide(WorkersCache.layerTest(handler))),
    );
  });

  test("makeHandler enforces allowlist, version, hash integrity, strips unsafe headers, and honors shouldCache (incl. HTTP 200 JSON-RPC errors)", async () => {
    let calls = 0;
    const handler = WorkersCache.makeHandler({
      version: "v1",
      allowPaths: ["/rpc", "/blocks/"],
      defaultPolicy: { maxAge: 60, sMaxAge: 300 },
      stripResponseHeaders: ["x-internal-debug"],
      shouldCache: async (res) => {
        if (res.headers.get("content-type")?.includes("application/json")) {
          const data = (await res.json()) as { error?: unknown };
          return data.error === undefined;
        }
        return true;
      },
      resolve: (ctx) => {
        calls++;
        if (ctx.path === "/rpc") {
          const payload = ctx.body ? JSON.parse(new TextDecoder().decode(ctx.body)) : {};
          if (payload.method === "fail_rpc") {
            // HTTP 200 with JSON-RPC error — must receive Cache-Control: no-store!
            return new Response(JSON.stringify({ jsonrpc: "2.0", error: { code: -32000, message: "boom" } }), {
              status: 200,
              headers: { "content-type": "application/json" },
            });
          }
          return new Response(JSON.stringify({ jsonrpc: "2.0", result: `ok-${calls}` }), {
            status: 200,
            headers: {
              "content-type": "application/json",
              "set-cookie": "a=b",
              pragma: "no-cache",
              "server-timing": "db;dur=12",
              vary: "Origin",
              "access-control-allow-origin": "*",
              "access-control-expose-headers": "x-foo",
              "x-internal-debug": "trace-123",
              "x-keep": "yes",
            },
          });
        }
        if (ctx.path === "/blocks/404") {
          return new Response("not found", { status: 404 });
        }
        return new Response("block-data");
      },
    });

    // Wrong version -> 404 no-store
    const wrongVer = await handler(new Request("https://cache.internal/c/v9/rpc"));
    expect(wrongVer.status).toBe(404);
    expect(wrongVer.headers.get("cache-control")).toBe("no-store");

    // Non-allowlisted path -> 404 no-store
    const denied = await handler(new Request("https://cache.internal/c/v1/admin/secret"));
    expect(denied.status).toBe(404);
    expect(denied.headers.get("cache-control")).toBe("no-store");

    // Unbypassed POST -> 405 no-store
    const badMethod = await handler(new Request("https://cache.internal/c/v1/rpc", { method: "POST" }));
    expect(badMethod.status).toBe(405);
    expect(badMethod.headers.get("cache-control")).toBe("no-store");

    // Tampered _h hash -> 400 no-store
    const badHash = await handler(
      new Request("https://cache.internal/c/v1/rpc?_h=deadbeef", {
        headers: { "x-cf-cache-body": toBase64Url(new TextEncoder().encode("{}")) },
      }),
    );
    expect(badHash.status).toBe(400);
    expect(badHash.headers.get("cache-control")).toBe("no-store");

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* WorkersCache;

        // HTTP 200 JSON-RPC error -> shouldCache returns false -> no-store -> never cached
        const e1 = yield* cache.post("/rpc", JSON.stringify({ method: "fail_rpc" }));
        const e2 = yield* cache.post("/rpc", JSON.stringify({ method: "fail_rpc" }));
        expect(e1.response.status).toBe(200);
        expect(e1.response.headers.get("cache-control")).toBe("no-store");
        expect(e1.status).toBe("MISS");
        expect(e2.status).toBe("MISS");

        // Non-200 -> no-store -> never cached
        const n1 = yield* cache.get("/blocks/404");
        expect(n1.response.status).toBe(404);
        expect(n1.response.headers.get("cache-control")).toBe("no-store");

        // Cacheable 200 -> unsafe response headers stripped, safe headers kept, cached for s-maxage=300
        const ok1 = yield* cache.post("/rpc", JSON.stringify({ method: "eth_chainId" }));
        expect(ok1.status).toBe("MISS");
        expect(ok1.response.headers.get("cache-control")).toBe("public, max-age=60, s-maxage=300");
        expect(ok1.response.headers.get("set-cookie")).toBeNull();
        expect(ok1.response.headers.get("pragma")).toBeNull();
        expect(ok1.response.headers.get("server-timing")).toBeNull();
        expect(ok1.response.headers.get("vary")).toBeNull();
        expect(ok1.response.headers.get("access-control-allow-origin")).toBeNull();
        expect(ok1.response.headers.get("access-control-expose-headers")).toBeNull();
        expect(ok1.response.headers.get("x-internal-debug")).toBeNull();
        expect(ok1.response.headers.get("x-keep")).toBe("yes");

        // Advance TestClock 100s -> still HIT (s-maxage=300 > max-age=60)
        yield* TestClock.adjust("100 seconds");
        const ok2 = yield* cache.post("/rpc", JSON.stringify({ method: "eth_chainId" }));
        expect(ok2.status).toBe("HIT");
        expect(ok2.response.headers.get("age")).toBe("100");

        // Advance TestClock another 205s (total 305s > 300s) -> MISS again
        yield* TestClock.adjust("205 seconds");
        const ok3 = yield* cache.post("/rpc", JSON.stringify({ method: "eth_chainId" }));
        expect(ok3.status).toBe("MISS");
      }).pipe(Effect.provide(WorkersCache.layerTest(handler))),
    );
  });

  test("layer(fetcher) and layerPassthrough work cleanly", async () => {
    const fetcherCalls: string[] = [];
    const fakeBinding = {
      fetch: async (input: Request | URL | string) => {
        const req = input instanceof Request ? input : new Request(String(input));
        fetcherCalls.push(req.url);
        return new Response("edge-hit", { headers: { "cf-cache-status": "REVALIDATED" } });
      },
    };

    const res = await Effect.runPromise(
      Effect.gen(function* () {
        const wc = yield* WorkersCache;
        return yield* wc.get("/hello");
      }).pipe(Effect.provide(WorkersCache.layer(fakeBinding, { version: "v3" }))),
    );
    expect(fetcherCalls).toEqual(["https://cache.internal/c/v3/hello"]);
    expect(res.status).toBe("HIT");
    expect(res.rawStatus).toBe("REVALIDATED");

    const passthrough = await Effect.runPromise(
      Effect.gen(function* () {
        const wc = yield* WorkersCache;
        return yield* wc.get("/hello");
      }).pipe(Effect.provide(WorkersCache.layerPassthrough)),
    );
    expect(passthrough.status).toBe("BYPASS");
    expect(passthrough.bypassed).toBe(true);
  });

  test("layerTest honors stale-while-revalidate (STALE -> normalized HIT) and custom bypassFetcher", async () => {
    const handler = WorkersCache.makeHandler({
      version: "v1",
      defaultPolicy: { maxAge: 10, staleWhileRevalidate: 20 },
      resolve: () => new Response("payload"),
    });

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* WorkersCache;
        const r1 = yield* cache.get("/swr");
        expect(r1.rawStatus).toBe("MISS");

        yield* TestClock.adjust("15 seconds");
        const r2 = yield* cache.get("/swr");
        expect(r2.rawStatus).toBe("STALE");
        expect(r2.status).toBe("HIT");

        yield* TestClock.adjust("20 seconds");
        const r3 = yield* cache.get("/swr");
        expect(r3.rawStatus).toBe("MISS");
      }).pipe(Effect.provide(WorkersCache.layerTest(handler))),
    );

    // Custom bypassFetcher receives oversize POSTs directly instead of primary fetcher
    let primaryCalls = 0;
    let bypassCalls = 0;
    const svc = WorkersCache.make(
      {
        fetch: async () => {
          primaryCalls++;
          return new Response("primary");
        },
      },
      {
        maxBodyBytes: 8,
        stripRequestHeaders: ["x-secret"],
        bypassFetcher: {
          fetch: async (req) => {
            bypassCalls++;
            const r = req instanceof Request ? req : new Request(String(req));
            expect(r.headers.get("x-secret")).toBeNull();
            expect(r.headers.get("x-cf-cache-bypass")).toBe("1");
            return new Response("bypassed");
          },
        },
      },
    );

    const bypassed = await Effect.runPromise(
      svc.post("/rpc", "123456789", { headers: { "x-secret": "drop-me" } }),
    );
    expect(bypassed.bypassed).toBe(true);
    expect(bypassed.status).toBe("BYPASS");
    expect(primaryCalls).toBe(0);
    expect(bypassCalls).toBe(1);
  });

  test("makeHandler preserveResponseHeaders keeps explicitly opted-in headers like server-timing", async () => {
    const handler = WorkersCache.makeHandler({
      version: "v2",
      preserveResponseHeaders: ["server-timing"],
      resolve: () =>
        new Response("payload", {
          status: 200,
          headers: {
            "cache-control": "public, max-age=60",
            "server-timing": "r2-block;dur=7",
            "set-cookie": "drop=1",
            vary: "Origin",
          },
        }),
    });

    const res = await handler(new Request("https://cache.internal/c/v2/manifest"));
    expect(res.status).toBe(200);
    expect(res.headers.get("server-timing")).toBe("r2-block;dur=7");
    expect(res.headers.get("set-cookie")).toBeNull();
    expect(res.headers.get("vary")).toBeNull();
  });

  test("makeHandler supports multiple cache versions and passes matched version to resolve", async () => {
    const handler = WorkersCache.makeHandler({
      version: ["v2", "v1"],
      defaultPolicy: { maxAge: 31536000, immutable: true },
      resolve: ({ version, path }) =>
        new Response(JSON.stringify({ version, path }), {
          status: 200,
          headers: { "content-type": "application/json" },
        }),
    });

    const v2 = await handler(new Request("https://cache.internal/c/v2/root"));
    expect(v2.status).toBe(200);
    expect(await v2.json()).toEqual({ version: "v2", path: "/root" });
    expect(v2.headers.get("cache-control")).toBe("public, max-age=31536000, immutable");

    const v1 = await handler(new Request("https://cache.internal/c/v1/bundle/42"));
    expect(v1.status).toBe(200);
    expect(await v1.json()).toEqual({ version: "v1", path: "/bundle/42" });

    const v3 = await handler(new Request("https://cache.internal/c/v3/root"));
    expect(v3.status).toBe(404);
    expect(v3.headers.get("cache-control")).toBe("no-store");

    expect(() =>
      WorkersCache.makeHandler({
        version: [],
        resolve: () => new Response("never"),
      }),
    ).toThrow(RangeError);
  });
});
