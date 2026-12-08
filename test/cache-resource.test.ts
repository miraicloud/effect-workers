// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Effect, Exit, Schema } from "effect";
import { HttpRouter, HttpServerResponse } from "effect/http";
import { Cache, CacheOriginError } from "../src/cache.ts";
import { Http } from "../src/http.ts";
import { Invocation, Worker } from "../src/index.ts";
import { WorkerTest } from "../src/testing.ts";

const Product = Schema.Struct({ id: Schema.String, name: Schema.String, price: Schema.Number });
type Product = typeof Product.Type;
class NotFound extends Schema.TaggedError<NotFound>()("NotFound", { id: Schema.String }) {}
class Exploded extends Schema.TaggedError<Exploded>()("Exploded", {}) {}

interface TestEnv {
  readonly DB: { find(id: string): Product | undefined };
}
const Env = Worker.env<TestEnv>();

const rows: Record<string, Product> = {
  p1: { id: "p1", name: "Kettle", price: 30 },
  p2: { id: "p2", name: "Teapot", price: 45 },
};
const DB = { find: (id: string) => rows[id] };

/** Fresh resource + app per test (L1 stores live at module scope, like in a real Worker). */
const setup = (options: { readonly serverTiming?: boolean } = {}) => {
  const loads: Record<string, number> = {};
  const kinds: string[] = [];
  const Products = Cache.resource("products", {
    schema: Product,
    errors: { NotFound: { schema: NotFound, status: 404 } },
    l1: { maxBytes: 1024 * 1024, ttl: "30 seconds", swr: "5 minutes" },
    l2: { ttl: "5 minutes" },
    load: (id: string) =>
      Effect.gen(function* () {
        const { DB } = yield* Env;
        loads[id] = (loads[id] ?? 0) + 1;
        kinds.push((yield* Invocation).kind);
        if (id === "boom") return yield* new Exploded();
        const row = DB.find(id);
        if (row === undefined) return yield* new NotFound({ id });
        return row;
      }),
  });
  const Routes = HttpRouter.addAll([
    HttpRouter.route("GET", "/products/:id", Effect.gen(function* () {
      const { id } = yield* HttpRouter.schemaPathParams(Schema.Struct({ id: Schema.String }));
      const { value, tier, stale } = yield* Products.get(id);
      return yield* HttpServerResponse.json(value, { headers: { "x-cache": tier, "x-stale": String(stale) } });
    })),
  ]);
  const app = Worker.make({
    env: Env,
    caches: [Products],
    fetch: Http.serve(Routes, { errors: { NotFound: 404 }, serverTiming: options.serverTiming }),
    logger: false,
  });
  return { app, Products, loads, kinds };
};

describe("Cache.resource", () => {
  test("Worker.make + app.Cached: L1 -> L2 -> origin, with load running inside Cached", async () => {
    const { app, Products, loads, kinds } = setup();
    const w = WorkerTest.make(app, { bindings: { DB } });

    const r1 = await w.fetch("https://shop.test/products/p1");
    expect(r1.status).toBe(200);
    expect(await r1.json()).toEqual(rows.p1!);
    expect(r1.headers.get("x-cache")).toBe("origin");
    expect(loads.p1).toBe(1);
    expect(kinds).toEqual(["cache"]); // load ran in the Cached sub-invocation
    expect(w.cached().originCalls).toBe(1);

    const r2 = await w.fetch("https://shop.test/products/p1");
    expect(r2.headers.get("x-cache")).toBe("l1");

    // L1 dropped (e.g. a different isolate): L2 HIT, no load.
    await Effect.runPromise(Products.invalidate("p1"));
    await w.adjust("10 seconds");
    const r3 = await w.fetch("https://shop.test/products/p1");
    expect(r3.headers.get("x-cache")).toBe("l2");
    expect(loads.p1).toBe(1);

    // L1 stale within swr: served stale, refreshed in waitUntil from L2.
    await w.adjust("31 seconds");
    const r4 = await w.fetch("https://shop.test/products/p1");
    expect(r4.headers.get("x-cache")).toBe("l1");
    expect(r4.headers.get("x-stale")).toBe("true");
    await w.drainWaitUntil();
    expect(loads.p1).toBe(1);
    const r5 = await w.fetch("https://shop.test/products/p1");
    expect(r5.headers.get("x-stale")).toBe("false");

    // Everything expired: origin again.
    await w.adjust("10 minutes");
    const r6 = await w.fetch("https://shop.test/products/p1");
    expect(r6.headers.get("x-cache")).toBe("origin");
    expect(loads.p1).toBe(2);
    expect(Products.stats()).toMatchObject({ l1Hits: 3, l2Hits: 2, originLoads: 2, localLoads: 0 });
  });

  test("a NotFound round-trips as a typed 404 and load() runs EXACTLY ONCE per request", async () => {
    const { app, Products, loads } = setup();
    const w = WorkerTest.make(app, { bindings: { DB } });

    const res = await w.fetch("https://shop.test/products/nope");
    expect(res.status).toBe(404);
    expect(res.headers.get("content-type")).toBe("application/problem+json");
    expect(await res.json()).toMatchObject({ title: "NotFound", status: 404 });
    expect(loads.nope).toBe(1); // zero double query
    expect(w.cached()).toMatchObject({ originCalls: 1, entries: 0 }); // 404 is no-store

    // The typed error itself, through the resource API:
    const exit = await new Promise<Exit.Exit<unknown, unknown>>((resolve) => {
      const probe = Worker.make({
        env: Env,
        caches: [Products],
        fetch: () =>
          Effect.exit(Products.get("nope")).pipe(
            Effect.map((e) => {
              resolve(e);
              return new Response("ok");
            }),
          ),
      });
      void WorkerTest.make(probe, { bindings: { DB } }).fetch("https://shop.test/");
    });
    expect(Exit.isFailure(exit)).toBe(true);
    if (Exit.isFailure(exit)) {
      const error = exit.cause.reasons[0]?._tag === "Fail" ? exit.cause.reasons[0].error : undefined;
      expect(error).toBeInstanceOf(NotFound);
      expect(error).toMatchObject({ id: "nope" });
    }
    expect(loads.nope).toBe(2); // one per request, never two
  });

  test("an undeclared origin failure surfaces as CacheOriginError without a second load", async () => {
    const { app, Products, loads } = setup();
    const w = WorkerTest.make(app, { bindings: { DB } });
    let error: unknown;
    const probe = Worker.make({
      env: Env,
      caches: [Products],
      logger: false,
      fetch: () =>
        Effect.flip(Products.get("boom")).pipe(Effect.map((e) => {
          error = e;
          return new Response("ok");
        })),
    });
    await WorkerTest.make(probe, { bindings: { DB } }).fetch("https://shop.test/");
    expect(error).toBeInstanceOf(CacheOriginError);
    expect(error).toMatchObject({ resource: "products", key: "boom", status: 500 });
    expect(loads.boom).toBe(1);
    expect((await w.fetch("https://shop.test/products/boom")).status).toBe(500);
    expect(loads.boom).toBe(2);
  });

  test("ctx.props are normalised: callers with different props share one L2 entry", async () => {
    const { app, Products } = setup();
    const w = WorkerTest.make(app, { bindings: { DB } });
    await w.fetch("https://shop.test/products/p2", { props: { tenant: "a" } });
    await Effect.runPromise(Products.invalidate("p2"));
    const second = await w.fetch("https://shop.test/products/p2", { props: { tenant: "b" } });
    expect(second.headers.get("x-cache")).toBe("l2");
    expect(w.cached()).toMatchObject({ originCalls: 1, entries: 1, props: [{}] });

    // Contrast: the unspecialised loopback carries the caller's props into the cache key.
    const url = "https://cache.internal/c/v1/products/p2";
    await (w.context({ props: { tenant: "a" } }).exports as any).Cached.fetch(url);
    await (w.context({ props: { tenant: "b" } }).exports as any).Cached.fetch(url);
    expect(w.cached().entries).toBe(3);
  });

  test("L1 stores are reserved from the isolate MemoryBudget by Worker.make", () => {
    const { app } = setup();
    const stats = app.runtime.memoryBudget.stats();
    expect(stats.cacheBytes).toBe(1024 * 1024);
    expect(app.runtime.memoryBudget.caches.stats().caches["products@v1"]?.maxBytes).toBe(1024 * 1024);
  });

  test("falls back to env.CACHED, then to a local load when no L2 is reachable", async () => {
    const viaBinding = setup();
    const harness = WorkerTest.make(viaBinding.app, { bindings: { DB }, cached: false });
    const binding = { fetch: (req: Request) => new viaBinding.app.Cached(harness.context(), harness.env).fetch(req) };
    const w = WorkerTest.make(viaBinding.app, { bindings: { DB, CACHED: binding }, cached: false });
    const r = await w.fetch("https://shop.test/products/p1");
    expect(r.headers.get("x-cache")).toBe("origin");
    expect(viaBinding.kinds).toEqual(["cache"]);

    const local = setup();
    const w2 = WorkerTest.make(local.app, { bindings: { DB }, cached: false });
    const r2 = await w2.fetch("https://shop.test/products/p1");
    expect(r2.headers.get("x-cache")).toBe("origin");
    expect(local.kinds).toEqual(["fetch"]); // ran in the caller: no Cached reachable
    expect(local.Products.stats().localLoads).toBe(1);
  });

  test("an L2 transport failure degrades to a single local load", async () => {
    const { app, loads, Products } = setup();
    const broken = { fetch: () => Promise.reject(new Error("binding down")) };
    const w = WorkerTest.make(app, { bindings: { DB, CACHED: broken }, cached: false });
    const r = await w.fetch("https://shop.test/products/p2");
    expect(r.status).toBe(200);
    expect(loads.p2).toBe(1);
    expect(Products.stats().l2TransportErrors).toBe(1);
  });

  test("ServerTiming tags the tier that served the value", async () => {
    const { app } = setup({ serverTiming: true });
    const w = WorkerTest.make(app, { bindings: { DB } });
    const r1 = await w.fetch("https://shop.test/products/p1");
    expect(r1.headers.get("server-timing")).toBe("cache;dur=0;desc=\"products origin\"");
    const r2 = await w.fetch("https://shop.test/products/p1");
    expect(r2.headers.get("server-timing")).toBe("cache;dur=0;desc=\"products l1\"");
  });

  test("rejects invalid names and 2xx error statuses", () => {
    expect(() => Cache.resource("bad/name", { schema: Product, load: () => Effect.die("x") })).toThrow(RangeError);
    expect(() =>
      Cache.resource("ok", {
        schema: Product,
        errors: { NotFound: { schema: NotFound, status: 200 } },
        load: () => Effect.die("x"),
      })
    ).toThrow(RangeError);
  });
});
