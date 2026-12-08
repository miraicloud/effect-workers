// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Effect, Layer, Option, Schema } from "effect";
import { TestClock } from "effect/testing";
import { Codec } from "../src/cache/codec.ts";
import { MemoryCache, SizeOf } from "../src/cache/memory.ts";
import { TieredCache, TieredCacheOriginError } from "../src/cache/tiered.ts";
import { WorkersCache } from "../src/cache/workers.ts";

const BlockSchema = Schema.Struct({
  height: Schema.Number,
  hash: Schema.String,
});
type Block = Schema.Schema.Type<typeof BlockSchema>;
const BlockCodec = Codec.json(BlockSchema);

const runWithClock = <A, E>(fx: Effect.Effect<A, E>) =>
  Effect.runPromise(Effect.provide(fx, TestClock.layer()));

describe("TieredCache (L1 -> L2 -> Origin)", () => {
  test("full L1 + L2 + Origin lifecycle with Layer composition and TestClock", async () => {
    const l1Store = MemoryCache.make<string, Block>({
      name: "blocks-l1",
      maxBytes: 64 * 1024,
      sizeOf: BlockCodec.sizeOf,
      ttl: "10 seconds",
    });

    let cachedEntrypointHits = 0;
    const l2Handler = WorkersCache.makeHandler({
      version: "v1",
      defaultPolicy: { maxAge: 60, sMaxAge: 60 },
      resolve: (ctx) => {
        cachedEntrypointHits++;
        const height = Number(ctx.path.replace("/blocks/", ""));
        return new Response(JSON.stringify({ height, hash: `0xblock-${height}` }), {
          headers: { "content-type": "application/json" },
        });
      },
    });

    const BlockTiered = TieredCache.Tag<Block, "app/BlockTiered">("app/BlockTiered");
    const CacheLive = BlockTiered.layer({ codec: BlockCodec }).pipe(
      Layer.provide(MemoryCache.layer(l1Store)),
      Layer.provide(WorkersCache.layerTest(l2Handler)),
    );

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* BlockTiered;
        let fallbackOriginCalls = 0;
        const origin = Effect.sync(() => {
          fallbackOriginCalls++;
          return { height: 10, hash: "0xfallback" };
        });

        // 1. Cold L1 + Cold L2 -> L2 fetches from Cached entrypoint (MISS -> "origin") & promotes to L1
        const r1 = yield* cache.getOrLoad("/blocks/10", origin);
        expect(r1).toEqual({ value: { height: 10, hash: "0xblock-10" }, tier: "origin", ageMs: 0 });
        expect(cachedEntrypointHits).toBe(1);
        expect(fallbackOriginCalls).toBe(0);

        // 2. Warm L1 at t = 4s -> served directly from L1 (no L2 call)
        yield* TestClock.adjust("4 seconds");
        const r2 = yield* cache.getOrLoad("/blocks/10", origin);
        expect(r2).toEqual({ value: { height: 10, hash: "0xblock-10" }, tier: "l1", ageMs: 4_000 });
        expect(cachedEntrypointHits).toBe(1);

        // 3. L1 expires at t = 15s, L2 (60s TTL) is still warm -> L2 HIT & re-promotes into L1!
        yield* TestClock.adjust("11 seconds");
        const r3 = yield* cache.getOrLoad("/blocks/10", origin);
        expect(r3.tier).toBe("l2");
        expect(r3.value).toEqual({ height: 10, hash: "0xblock-10" });
        expect(r3.ageMs).toBe(15_000);
        expect(cachedEntrypointHits).toBe(1);

        // 4. Re-promoted L1 serves immediately at t = 17s
        yield* TestClock.adjust("2 seconds");
        const r4 = yield* cache.getOrLoad("/blocks/10", origin);
        expect(r4).toEqual({ value: { height: 10, hash: "0xblock-10" }, tier: "l1", ageMs: 2_000 });

        // 5. Invalidate L1 + expire L2 (t = 70s) -> origin reload
        yield* cache.invalidate("/blocks/10");
        yield* TestClock.adjust("55 seconds");
        const r5 = yield* cache.getOrLoad("/blocks/10", origin);
        expect(r5.tier).toBe("origin");
        expect(cachedEntrypointHits).toBe(2);

        const stats = yield* cache.stats();
        expect(stats.l1Hits).toBe(2);
        expect(stats.l2Hits).toBe(1);
        expect(stats.originLoads).toBe(2);
        expect(stats.l1?.entries).toBe(1);
      }).pipe(Effect.provide(CacheLive)),
    );
  });

  test("L1-only and L2-only compositions work seamlessly with TieredCache.layer", async () => {
    // L1-only (no WorkersCache layer provided)
    const l1OnlyLayer = TieredCache.layer({ codec: Codec.text }).pipe(
      Layer.provide(MemoryCache.layerFresh<string>({ maxBytes: 4096, sizeOf: SizeOf.utf8 })),
    );

    let originCalls = 0;
    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* TieredCache;
        const load = Effect.sync(() => `val-${++originCalls}`);
        const a = yield* cache.getOrLoad("k1", load);
        const b = yield* cache.getOrLoad("k1", load);
        expect(a).toEqual({ value: "val-1", tier: "origin", ageMs: 0 });
        expect(b).toEqual({ value: "val-1", tier: "l1", ageMs: 0 });
        expect(originCalls).toBe(1);
      }).pipe(Effect.provide(l1OnlyLayer)),
    );

    // L2-only (no MemoryCache layer provided)
    let edgeOriginCalls = 0;
    const handler = WorkersCache.makeHandler({
      version: "v1",
      defaultPolicy: { maxAge: 120 },
      resolve: () => new Response(`edge-${++edgeOriginCalls}`),
    });
    const l2OnlyLayer = TieredCache.layer({ codec: Codec.text }).pipe(
      Layer.provide(WorkersCache.layerTest(handler)),
    );

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* TieredCache;
        const fallback = Effect.succeed("unused");
        const a = yield* cache.getOrLoad("/doc/1", fallback);
        const b = yield* cache.getOrLoad("/doc/1", fallback);
        expect(a.tier).toBe("origin");
        expect(a.value).toBe("edge-1");
        expect(b.tier).toBe("l2");
        expect(b.value).toBe("edge-1");
        expect(edgeOriginCalls).toBe(1);
        expect((yield* cache.stats()).l1).toBeUndefined();
      }).pipe(Effect.provide(l2OnlyLayer)),
    );
  });

  test("WorkersCache.layerPassthrough falls straight through to origin and promotes into L1", async () => {
    const l1Store = MemoryCache.make<string, string>({
      maxBytes: 4096,
      sizeOf: SizeOf.utf8,
    });
    const PassthroughLive = TieredCache.layer({ codec: Codec.text }).pipe(
      Layer.provide(MemoryCache.layer(l1Store)),
      Layer.provide(WorkersCache.layerPassthrough),
    );

    let calls = 0;
    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* TieredCache;
        const r1 = yield* cache.getOrLoad("k", Effect.sync(() => `origin-${++calls}`));
        const r2 = yield* cache.getOrLoad("k", Effect.sync(() => `origin-${++calls}`));
        expect(r1).toEqual({ value: "origin-1", tier: "origin", ageMs: 0 });
        expect(r2).toEqual({ value: "origin-1", tier: "l1", ageMs: 0 });
        expect(calls).toBe(1);
      }).pipe(Effect.provide(PassthroughLive)),
    );
  });

  test("corrupt or schema-drifted L2 entries self-recover by falling through to origin", async () => {
    const BlockV2 = Schema.Struct({
      height: Schema.Number,
      hash: Schema.String,
      epoch: Schema.Number,
    });
    const BlockV2Codec = Codec.json(BlockV2);

    // L2 serves an old v1 payload missing `epoch` (schema drift!)
    const staleL2Handler = WorkersCache.makeHandler({
      version: "v1",
      defaultPolicy: { maxAge: 300 },
      resolve: () =>
        new Response(JSON.stringify({ height: 99, hash: "0xold" }), {
          headers: { "content-type": "application/json" },
        }),
    });

    const BlockL1 = MemoryCache.Tag<string, Schema.Schema.Type<typeof BlockV2>, "app/BlockV2L1">(
      "app/BlockV2L1",
    );
    const BlockV2Tiered = TieredCache.Tag<Schema.Schema.Type<typeof BlockV2>, "app/BlockV2Tiered">(
      "app/BlockV2Tiered",
    );

    const Live = BlockV2Tiered.layer({ codec: BlockV2Codec, l1Tag: BlockL1 }).pipe(
      Layer.provide(BlockL1.layerFresh({ maxBytes: 8192, sizeOf: BlockV2Codec.sizeOf })),
      Layer.provide(WorkersCache.layerTest(staleL2Handler)),
    );

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* BlockV2Tiered;

        // Read-only get returns Option.none() instead of throwing on drifted L2 payload
        expect(yield* cache.get("/blocks/99")).toEqual(Option.none());

        // getOrLoad recovers cleanly by falling through to origin and caching fresh v2 in L1
        let originLoads = 0;
        const fresh = yield* cache.getOrLoad(
          "/blocks/99",
          Effect.sync(() => {
            originLoads++;
            return { height: 99, hash: "0xnew", epoch: 7 };
          }),
        );
        expect(fresh).toEqual({ value: { height: 99, hash: "0xnew", epoch: 7 }, tier: "origin", ageMs: 0 });
        expect(originLoads).toBe(1);

        // Subsequent read hits L1 with the valid v2 value
        const hit = yield* cache.getOrLoad("/blocks/99", Effect.die("should not hit origin"));
        expect(hit).toEqual({ value: { height: 99, hash: "0xnew", epoch: 7 }, tier: "l1", ageMs: 0 });

        const stats = yield* cache.stats();
        expect(stats.decodeRecoveries).toBe(2);
      }).pipe(Effect.provide(Live)),
    );
  });

  test("degrades gracefully to origin when L2 binding throws", async () => {
    const failingFetcher = {
      fetch: () => Promise.reject(new Error("CACHED binding unavailable")),
    };
    const Live = TieredCache.layer({ codec: Codec.text }).pipe(
      Layer.provide(MemoryCache.layerFresh<string>({ maxBytes: 4096, sizeOf: SizeOf.utf8 })),
      Layer.provide(WorkersCache.layer(failingFetcher)),
    );

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* TieredCache;
        const res = yield* cache.getOrLoad("k", Effect.succeed("origin-ok"));
        expect(res).toEqual({ value: "origin-ok", tier: "origin", ageMs: 0 });
        expect((yield* cache.stats()).l2Errors).toBe(1);
      }).pipe(Effect.provide(Live)),
    );
  });

  test("a 404 + no-store from Cached fails typed and never runs the origin a second time", async () => {
    let cachedOriginRuns = 0;
    const handler = WorkersCache.makeHandler({
      version: "v1",
      defaultPolicy: { sMaxAge: 60 },
      resolve: () => {
        cachedOriginRuns++;
        return null; // origin found nothing -> 404 + no-store
      },
    });
    const Live = TieredCache.layer({ codec: Codec.text }).pipe(
      Layer.provide(MemoryCache.layerFresh<string>({ maxBytes: 4096, sizeOf: SizeOf.utf8 })),
      Layer.provide(WorkersCache.layerTest(handler)),
    );

    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* TieredCache;
        let localOriginRuns = 0;
        const origin = Effect.sync(() => `local-${++localOriginRuns}`);
        const error = yield* Effect.flip(cache.getOrLoad("/missing", origin));
        expect(error).toBeInstanceOf(TieredCacheOriginError);
        expect(error).toMatchObject({ key: "/missing", status: 404 });
        expect(cachedOriginRuns).toBe(1);
        expect(localOriginRuns).toBe(0);
        expect(yield* cache.get("/missing")).toEqual(Option.none());
        expect(cachedOriginRuns).toBe(2); // no-store: every lookup reaches the origin exactly once
        expect((yield* cache.stats()).l2OriginErrors).toBe(1);
      }).pipe(Effect.provide(Live)),
    );
  });

  test('l2Failure: "fallthrough" opts back into a local origin load', async () => {
    const handler = WorkersCache.makeHandler({ version: "v1", resolve: () => null });
    const Live = TieredCache.layer({ codec: Codec.text, l2Failure: "fallthrough" }).pipe(
      Layer.provide(WorkersCache.layerTest(handler)),
    );
    await runWithClock(
      Effect.gen(function* () {
        const cache = yield* TieredCache;
        const res = yield* cache.getOrLoad("/k", Effect.succeed("local"));
        expect(res).toEqual({ value: "local", tier: "origin", ageMs: 0 });
      }).pipe(Effect.provide(Live)),
    );
  });
});
