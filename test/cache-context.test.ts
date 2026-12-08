// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Effect, Exit } from "effect";
import { CacheContext, CachePurgeError, type ExecutionContextLike, Worker } from "../src/index.ts";
import { CacheControl, formatCacheControl, WorkersCache } from "../src/cache.ts";
import { Http } from "../src/http.ts";
import { WorkerTest } from "../src/testing.ts";

describe("Issue #1: CacheContext (ctx.cache), WorkersCache policy headers, and WorkerTest purge simulation", () => {
  test("formatCacheControl & CacheControl.public support mustRevalidate and maxAge: 0", () => {
    expect(formatCacheControl({ maxAge: 0, mustRevalidate: true })).toBe("public, max-age=0, must-revalidate");
    expect(CacheControl.public(0, { mustRevalidate: true })).toBe("public, max-age=0, must-revalidate");
    expect(
      formatCacheControl({ sMaxAge: "1 hour", staleWhileRevalidate: "1 day" }),
    ).toBe("public, s-maxage=3600, stale-while-revalidate=86400");
  });

  test("WorkersCache.makeHandler emits Cache-Tag, Cloudflare-CDN-Cache-Control, and Vary while preserving safe defaults", async () => {
    const handler = WorkersCache.makeHandler({
      version: "v1",
      resolve: (ctx) => {
        if (ctx.path === "/article") {
          return {
            response: new Response("hello", {
              headers: {
                "content-type": "text/html",
                "set-cookie": "sid=secret",
                "vary": "Cookie", // stripped by default, then policy.vary adds Accept
              },
            }),
            policy: {
              maxAge: 0,
              mustRevalidate: true,
              cdnCacheControl: { sMaxAge: "1 hour", staleWhileRevalidate: "1 day" },
              tags: ["site:1", "article:42", "site:1"],
              vary: ["Accept", "accept"],
            },
          };
        }
        if (ctx.path === "/cdn-string") {
          return {
            response: new Response("ok"),
            policy: {
              cdnCacheControl: "public, s-maxage=600",
              tags: ["raw-tag"],
            },
          };
        }
        if (ctx.path === "/default-strip") {
          return {
            response: new Response("plain", { headers: { vary: "Accept-Encoding" } }),
            policy: { sMaxAge: 60 },
          };
        }
        if (ctx.path === "/uncacheable") {
          return {
            response: new Response("err", {
              status: 500,
              headers: { "cache-tag": "should-strip", "cloudflare-cdn-cache-control": "public, s-maxage=60" },
            }),
            policy: { sMaxAge: 60, tags: ["ignored"] },
          };
        }
        return null;
      },
    });

    const article = await handler(new Request("https://cache.internal/c/v1/article"));
    expect(article.status).toBe(200);
    expect(article.headers.get("set-cookie")).toBeNull();
    expect(article.headers.get("cache-control")).toBe("public, max-age=0, must-revalidate");
    expect(article.headers.get("cloudflare-cdn-cache-control")).toBe(
      "public, s-maxage=3600, stale-while-revalidate=86400",
    );
    expect(article.headers.get("cache-tag")).toBe("site:1, article:42");
    expect(article.headers.get("vary")).toBe("Accept");

    const cdnStr = await handler(new Request("https://cache.internal/c/v1/cdn-string"));
    expect(cdnStr.headers.get("cloudflare-cdn-cache-control")).toBe("public, s-maxage=600");
    expect(cdnStr.headers.get("cache-control")).toBeNull();
    expect(cdnStr.headers.get("cache-tag")).toBe("raw-tag");

    const stripped = await handler(new Request("https://cache.internal/c/v1/default-strip"));
    expect(stripped.headers.get("vary")).toBeNull();

    const uncacheable = await handler(new Request("https://cache.internal/c/v1/uncacheable"));
    expect(uncacheable.status).toBe(500);
    expect(uncacheable.headers.get("cache-control")).toBe("no-store");
    expect(uncacheable.headers.get("cloudflare-cdn-cache-control")).toBeNull();
    expect(uncacheable.headers.get("cache-tag")).toBeNull();
  });

  test("WorkerTest simulates ctx.cache.purge({ tags, pathPrefixes, purgeEverything }) HIT -> MISS transitions", async () => {
    let version = 1;
    const cachedHandler = WorkersCache.makeHandler({
      version: "v1",
      resolve: (ctx) => {
        if (ctx.path === "/docs/intro") {
          return {
            response: new Response(`intro-v${version}`),
            policy: {
              maxAge: 0,
              mustRevalidate: true,
              cdnCacheControl: { sMaxAge: "10 minutes" },
              tags: ["docs", "doc:intro"],
              vary: ["Accept"],
            },
          };
        }
        if (ctx.path === "/blog/hello") {
          return {
            response: new Response(`blog-v${version}`),
            policy: {
              sMaxAge: "10 minutes",
              tags: ["blog"],
            },
          };
        }
        return null;
      },
    });

    // Wire a Worker whose fetch purges via CacheContext and exposes cached entrypoint
    const edgeApp = Worker.make({
      cached: (request) => Effect.promise(() => cachedHandler(request)),
      fetch: (request) =>
        Effect.gen(function* () {
          const url = new URL(request.url);
          if (request.method === "POST" && url.pathname === "/purge/tag") {
            yield* CacheContext.purge({ tags: [url.searchParams.get("t")!] });
            return Http.json({ ok: true });
          }
          if (request.method === "POST" && url.pathname === "/purge/prefix") {
            yield* CacheContext.purge({ pathPrefixes: [url.searchParams.get("p")!] });
            return Http.json({ ok: true });
          }
          if (request.method === "POST" && url.pathname === "/purge/all") {
            yield* CacheContext.purge({ purgeEverything: true });
            return Http.json({ ok: true });
          }
          return Http.json({ available: yield* CacheContext.available });
        }),
    });

    const t = WorkerTest.make(edgeApp);
    const cachedFetcher = (t.context().exports as { Cached: { fetch: typeof fetch } }).Cached;

    // 1. Cold fetch -> MISS, cached via Cloudflare-CDN-Cache-Control even though browser max-age=0
    const r1 = await cachedFetcher.fetch("https://cache.internal/c/v1/docs/intro");
    expect(r1.headers.get("cf-cache-status")).toBe("MISS");
    expect(await r1.text()).toBe("intro-v1");

    const b1 = await cachedFetcher.fetch("https://cache.internal/c/v1/blog/hello");
    expect(b1.headers.get("cf-cache-status")).toBe("MISS");
    expect(await b1.text()).toBe("blog-v1");

    // 2. Warm fetches -> HIT
    const r2 = await cachedFetcher.fetch("https://cache.internal/c/v1/docs/intro");
    expect(r2.headers.get("cf-cache-status")).toBe("HIT");
    expect(await r2.text()).toBe("intro-v1");

    // 3. Purge by tag ("docs") -> /docs/intro becomes MISS, /blog/hello stays HIT!
    version = 2;
    const p1 = await t.fetch("https://edge.example.com/purge/tag?t=docs", { method: "POST" });
    expect(p1.status).toBe(200);

    const r3 = await cachedFetcher.fetch("https://cache.internal/c/v1/docs/intro");
    expect(r3.headers.get("cf-cache-status")).toBe("MISS");
    expect(await r3.text()).toBe("intro-v2");

    const b2 = await cachedFetcher.fetch("https://cache.internal/c/v1/blog/hello");
    expect(b2.headers.get("cf-cache-status")).toBe("HIT");
    expect(await b2.text()).toBe("blog-v1");

    // 4. Purge by pathPrefix ("c/v1/blog/" without leading slash works like Cloudflare!)
    version = 3;
    await t.fetch("https://edge.example.com/purge/prefix?p=c/v1/blog/", { method: "POST" });

    const b3 = await cachedFetcher.fetch("https://cache.internal/c/v1/blog/hello");
    expect(b3.headers.get("cf-cache-status")).toBe("MISS");
    expect(await b3.text()).toBe("blog-v3");

    const r4 = await cachedFetcher.fetch("https://cache.internal/c/v1/docs/intro");
    expect(r4.headers.get("cf-cache-status")).toBe("HIT");

    // 5. Purge everything -> both become MISS
    version = 4;
    await t.fetch("https://edge.example.com/purge/all", { method: "POST" });
    expect(t.cached().entries).toBe(0);
    expect(t.cached().purges).toBe(3);
    expect(t.cached().purgedEntries).toBe(4);

    const r5 = await cachedFetcher.fetch("https://cache.internal/c/v1/docs/intro");
    expect(r5.headers.get("cf-cache-status")).toBe("MISS");
    expect(await r5.text()).toBe("intro-v4");
  });

  test("WorkerTest simulates ctx.cache.invalidate (304 REVALIDATED with ETag, and MISS when origin returns 200)", async () => {
    let etag = '"v1"';
    let body = "payload-v1";
    const cachedHandler = WorkersCache.makeHandler({
      version: "v1",
      resolve: (ctx) => {
        if (ctx.path === "/item") {
          if (ctx.request.headers.get("if-none-match") === etag) {
            return new Response(null, { status: 304, headers: { etag } });
          }
          return {
            response: new Response(body, { headers: { etag } }),
            policy: { sMaxAge: 300, tags: ["item"] },
          };
        }
        return null;
      },
    });

    const app = Worker.make({
      cached: (req) => Effect.promise(() => cachedHandler(req)),
      fetch: () =>
        Effect.gen(function* () {
          yield* CacheContext.invalidate({ tags: ["item"] });
          return Http.json({ invalidated: true });
        }),
    });

    const t = WorkerTest.make(app);
    const cachedFetcher = (t.context().exports as { Cached: { fetch: typeof fetch } }).Cached;

    // Warm cache
    const first = await cachedFetcher.fetch("https://cache.internal/c/v1/item");
    expect(first.headers.get("cf-cache-status")).toBe("MISS");
    expect(await first.text()).toBe("payload-v1");

    const hit = await cachedFetcher.fetch("https://cache.internal/c/v1/item");
    expect(hit.headers.get("cf-cache-status")).toBe("HIT");

    // Soft-invalidate while ETag unchanged -> origin returns 304 -> REVALIDATED with cached body!
    await t.fetch("https://example.com/invalidate");
    const reval = await cachedFetcher.fetch("https://cache.internal/c/v1/item");
    expect(reval.headers.get("cf-cache-status")).toBe("REVALIDATED");
    expect(await reval.text()).toBe("payload-v1");

    // Subsequent fetch is HIT again
    const hitAgain = await cachedFetcher.fetch("https://cache.internal/c/v1/item");
    expect(hitAgain.headers.get("cf-cache-status")).toBe("HIT");

    // Soft-invalidate after content + ETag changed -> origin returns 200 -> MISS with new body!
    etag = '"v2"';
    body = "payload-v2";
    await t.fetch("https://example.com/invalidate");
    const refreshed = await cachedFetcher.fetch("https://cache.internal/c/v1/item");
    expect(refreshed.headers.get("cf-cache-status")).toBe("MISS");
    expect(await refreshed.text()).toBe("payload-v2");
    expect(t.cached().invalidations).toBe(2);
  });

  test("CacheContext fails with typed CachePurgeError for Unavailable, InvalidOptions, and RuntimeError", async () => {
    const errors: Array<CachePurgeError> = [];

    const app = Worker.make({
      fetch: (request) =>
        Effect.gen(function* () {
          const mode = new URL(request.url).searchParams.get("mode");
          const eff =
            mode === "invalid"
              ? CacheContext.purge({ purgeEverything: true, tags: ["a"] })
              : mode === "full-url"
              ? CacheContext.purge({ pathPrefixes: ["https://example.com/blog/"] })
              : CacheContext.invalidate({ tags: ["x"] });
          const exit = yield* Effect.exit(eff);
          if (Exit.isFailure(exit)) {
            const err = exit.cause.reasons.find((r) => r._tag === "Fail");
            if (err && err._tag === "Fail") errors.push(err.error);
          }
          return Http.json({ available: yield* CacheContext.available });
        }),
    });

    // 1. Unavailable when cache: false
    const unavailableTest = WorkerTest.make(app, { cache: false });
    const res1 = await unavailableTest.fetch("https://example.com/?mode=unavailable");
    expect(await res1.json()).toEqual({ available: false });
    expect(errors[0]).toBeInstanceOf(CachePurgeError);
    expect(errors[0]?.reason).toBe("Unavailable");
    expect(errors[0]?.operation).toBe("invalidate");

    // 2. InvalidOptions when combining purgeEverything + tags
    const simTest = WorkerTest.make(app);
    await simTest.fetch("https://example.com/?mode=invalid");
    expect(errors[1]?.reason).toBe("InvalidOptions");
    expect(errors[1]?.operation).toBe("purge");

    // 3. RuntimeError when pathPrefixes contains a full URL
    await simTest.fetch("https://example.com/?mode=full-url");
    expect(errors[2]?.reason).toBe("RuntimeError");
    expect(errors[2]?.message).toContain("paths only");

    // 4. RuntimeError when custom ctx.cache rejects
    const failingTest = WorkerTest.make(app, {
      cache: {
        purge: async () => {
          throw new Error("edge purge throttled");
        },
        invalidate: async () => {
          throw new Error("edge invalidate throttled");
        },
      },
    });
    await failingTest.fetch("https://example.com/?mode=unavailable");
    expect(errors[3]?.reason).toBe("RuntimeError");
    expect(errors[3]?.message).toBe("edge invalidate throttled");
  });

  test("ExecutionContextLike.cache accepts strict Cloudflare-style union cache types", () => {
    type StrictCloudflarePurge =
      | { tags: string[] }
      | { pathPrefixes: string[] }
      | { purgeEverything: true };
    interface StrictCloudflareCtx {
      waitUntil(promise: Promise<unknown>): void;
      cache: {
        purge(options: StrictCloudflarePurge): Promise<void>;
        invalidate(options: StrictCloudflarePurge): Promise<void>;
      };
    }
    const cfCtx: StrictCloudflareCtx = {
      waitUntil: () => {},
      cache: {
        purge: async () => {},
        invalidate: async () => {},
      },
    };
    const asLike: ExecutionContextLike = cfCtx;
    expect(asLike.cache).toBeDefined();
  });
});
