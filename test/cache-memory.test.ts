// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Deferred, Effect, Fiber, Layer, Option } from "effect";
import { TestClock } from "effect/testing";
import { MemoryCache, SizeOf } from "../src/cache/memory.ts";

const runWithTestClock = <A, E>(fx: Effect.Effect<A, E>) =>
  Effect.runPromise(Effect.provide(fx, TestClock.layer()));

describe("MemoryCache (SIEVE L1)", () => {
  test("SizeOf helpers measure bytes, utf8, jsonEstimate, and constant", () => {
    expect(SizeOf.bytes(new Uint8Array(128))).toBe(128);
    expect(SizeOf.utf8("abc")).toBe(3);
    expect(SizeOf.utf8("🌐")).toBe(4);
    expect(SizeOf.jsonEstimate({ a: 1, b: "test" })).toBeGreaterThan(64);
    expect(SizeOf.constant(64)("anything")).toBe(64);
  });

  test("SIEVE eviction is scan-resistant: retains hot visited keys over one-hit scans", async () => {
    const store = MemoryCache.make<string, string>({
      name: "sieve-test",
      maxBytes: 300,
      sizeOf: SizeOf.constant(100),
    });

    await runWithTestClock(
      Effect.gen(function* () {
        // Fill cache with hot1, cold1, hot2 (300/300 bytes)
        yield* store.set("hot1", "v1");
        yield* store.set("cold1", "v2");
        yield* store.set("hot2", "v3");

        // Mark hot1 and hot2 as visited; cold1 remains unvisited
        expect(yield* store.get("hot1")).toEqual(Option.some("v1"));
        expect(yield* store.get("hot2")).toEqual(Option.some("v3"));

        // Insert a one-hit scan item: SIEVE sweeps from tail (hot1 visited -> cleared, cold1 unvisited -> evicted!)
        yield* store.set("scan1", "s1");

        expect(yield* store.has("cold1")).toBe(false);
        expect(yield* store.has("hot1")).toBe(true);
        expect(yield* store.has("hot2")).toBe(true);
        expect(yield* store.has("scan1")).toBe(true);

        // Touch hot1 and hot2 again so they stay hot across a burst of scans
        yield* store.get("hot1");
        yield* store.get("hot2");

        for (let i = 2; i <= 10; i++) {
          yield* store.set(`scan${i}`, `s${i}`);
          // Keep hot keys visited periodically
          yield* store.get("hot1");
          yield* store.get("hot2");
        }

        expect(yield* store.has("hot1")).toBe(true);
        expect(yield* store.has("hot2")).toBe(true);
        const s = yield* store.stats();
        expect(s.bytes).toBeLessThanOrEqual(300);
        expect(s.entries).toBe(3);
        expect(s.evictions).toBeGreaterThanOrEqual(10);
      }),
    );
  });

  test("enforces maxBytes, maxEntries, maxEntryBytes, and dynamic setMaxBytes", async () => {
    const store = MemoryCache.make<string, Uint8Array>({
      name: "bounds",
      maxBytes: 256,
      maxEntries: 2,
      maxEntryBytes: 128,
      sizeOf: SizeOf.bytes,
    });

    await runWithTestClock(
      Effect.gen(function* () {
        // Oversize entry (> maxEntryBytes) is skipped and counted
        expect(yield* store.set("huge", new Uint8Array(200))).toBe(false);
        expect((yield* store.stats()).oversizeSkips).toBe(1);
        expect(yield* store.has("huge")).toBe(false);

        // Two entries fit within maxEntries=2 and maxBytes=256
        expect(yield* store.set("a", new Uint8Array(100))).toBe(true);
        expect(yield* store.set("b", new Uint8Array(100))).toBe(true);
        expect((yield* store.stats()).entries).toBe(2);
        expect((yield* store.stats()).bytes).toBe(200);

        // Third entry evicts due to maxEntries=2 even though bytes would allow 56 more
        expect(yield* store.set("c", new Uint8Array(50))).toBe(true);
        expect((yield* store.stats()).entries).toBe(2);

        // Updating an existing key with an oversize payload removes the old entry
        expect(yield* store.set("c", new Uint8Array(200))).toBe(false);
        expect(yield* store.has("c")).toBe(false);
        expect((yield* store.stats()).oversizeSkips).toBe(2);

        // Dynamic rebalance shrinks maxBytes and evicts immediately
        yield* store.set("x", new Uint8Array(80));
        yield* store.set("y", new Uint8Array(80));
        yield* store.setMaxBytes(90);
        const s = yield* store.stats();
        expect(s.maxBytes).toBe(90);
        expect(s.bytes).toBeLessThanOrEqual(90);
        expect(s.entries).toBe(1);
      }),
    );
  });

  test("pure-data invariant rejects Response, Request, ReadableStream, and Promise", async () => {
    const store = MemoryCache.make<string, unknown>({
      name: "pure",
      maxBytes: 1024,
      sizeOf: SizeOf.constant(16),
    });

    const impureValues: ReadonlyArray<unknown> = [
      new Response("nope"),
      new Request("https://example.com"),
      new ReadableStream(),
      Promise.resolve("nope"),
      { then: () => {} },
    ];

    for (const bad of impureValues) {
      const exit = await runWithTestClock(Effect.exit(store.set("k", bad)));
      expect(exit._tag).toBe("Failure");
    }
  });

  test("Clock-driven TTL and SWR with TestClock (zero sleep)", async () => {
    const store = MemoryCache.make<string, string>({
      name: "ttl-swr",
      maxBytes: 1024,
      sizeOf: SizeOf.utf8,
      ttl: "10 seconds",
      swr: "20 seconds",
    });

    await runWithTestClock(
      Effect.gen(function* () {
        yield* store.set("k", "v1");

        // Fresh at t = 5s
        yield* TestClock.adjust("5 seconds");
        const fresh = yield* store.getWithMeta("k");
        expect(fresh).toEqual(Option.some({ value: "v1", fresh: true, ageMs: 5_000 }));

        // Stale-while-revalidate at t = 15s (between 10s ttl and 30s ttl+swr)
        yield* TestClock.adjust("10 seconds");
        const stale = yield* store.getWithMeta("k");
        expect(stale).toEqual(Option.some({ value: "v1", fresh: false, ageMs: 15_000 }));

        // getOrLoad with onStale serves stale immediately and supplies refresh Effect
        let scheduledRefresh: Effect.Effect<string> | undefined;
        let loadCalls = 0;
        const served = yield* store.getOrLoad(
          "k",
          Effect.sync(() => {
            loadCalls++;
            return "v2";
          }),
          {
            onStale: (refresh) => {
              scheduledRefresh = refresh;
            },
          },
        );
        expect(served).toBe("v1");
        expect(loadCalls).toBe(0);
        expect(scheduledRefresh).toBeDefined();

        // Execute the scheduled refresh (simulating ctx.waitUntil)
        expect(yield* scheduledRefresh!).toBe("v2");
        expect(loadCalls).toBe(1);
        expect(yield* store.getWithMeta("k")).toEqual(
          Option.some({ value: "v2", fresh: true, ageMs: 0 }),
        );

        // Hard expiry after ttl + swr (30s)
        yield* TestClock.adjust("31 seconds");
        expect(yield* store.getWithMeta("k")).toEqual(Option.none());
        expect(yield* store.has("k")).toBe(false);

        const s = yield* store.stats();
        expect(s.hits).toBe(2);
        expect(s.staleHits).toBe(2);
        expect(s.misses).toBe(1);
        expect(s.hitRate).toBeCloseTo(4 / 5, 5);
      }),
    );
  });

  test("negative caching (notFoundTtl) and cacheWhen predicate", async () => {
    const store = MemoryCache.make<string, Option.Option<string>>({
      name: "accounts",
      maxBytes: 4096,
      sizeOf: SizeOf.constant(64),
      ttl: "5 minutes",
      notFoundTtl: "10 seconds",
    });

    await runWithTestClock(
      Effect.gen(function* () {
        let missingLoads = 0;
        let presentLoads = 0;

        // Negative result cached for shorter notFoundTtl (10s)
        const r1 = yield* store.getOrLoad(
          "missing",
          Effect.sync(() => {
            missingLoads++;
            return Option.none<string>();
          }),
        );
        expect(r1).toEqual(Option.none());
        expect(missingLoads).toBe(1);

        // Present result cached for full ttl (5m)
        const p1 = yield* store.getOrLoad(
          "alice",
          Effect.sync(() => {
            presentLoads++;
            return Option.some("Alice");
          }),
        );
        expect(p1).toEqual(Option.some("Alice"));
        expect(presentLoads).toBe(1);

        // At 5s both are cached
        yield* TestClock.adjust("5 seconds");
        yield* store.getOrLoad("missing", Effect.sync(() => (missingLoads++, Option.none())));
        yield* store.getOrLoad("alice", Effect.sync(() => (presentLoads++, Option.some("Alice2"))));
        expect(missingLoads).toBe(1);
        expect(presentLoads).toBe(1);

        // At 11s missing has expired, alice is still cached
        yield* TestClock.adjust("6 seconds");
        yield* store.getOrLoad("missing", Effect.sync(() => (missingLoads++, Option.none())));
        yield* store.getOrLoad("alice", Effect.sync(() => (presentLoads++, Option.some("Alice2"))));
        expect(missingLoads).toBe(2);
        expect(presentLoads).toBe(1);

        // cacheWhen: false skips storing
        let skippedLoads = 0;
        const loadSkip = Effect.sync(() => {
          skippedLoads++;
          return Option.some("transient");
        });
        yield* store.getOrLoad("ephemeral", loadSkip, { cacheWhen: () => false });
        yield* store.getOrLoad("ephemeral", loadSkip, { cacheWhen: () => false });
        expect(skippedLoads).toBe(2);
      }),
    );
  });

  test("coalesce: 'none' (default Workers-safe) vs 'in-flight' (Node/Bun deduplication)", async () => {
    // 1. Default coalesce: "none" — two concurrent fibers each invoke load independently
    const noneStore = MemoryCache.isolate<string, string>({
      name: "workers-isolate",
      maxBytes: 1024,
      sizeOf: SizeOf.utf8,
    });

    await runWithTestClock(
      Effect.gen(function* () {
        const gate = yield* Deferred.make<void>();
        let loads = 0;
        const load = Effect.gen(function* () {
          loads++;
          yield* Deferred.await(gate);
          return `val-${loads}`;
        });

        const f1 = yield* Effect.forkChild(noneStore.getOrLoad("k", load));
        const f2 = yield* Effect.forkChild(noneStore.getOrLoad("k", load));
        yield* Effect.yieldNow;
        yield* Deferred.succeed(gate, undefined);
        yield* Effect.all([Fiber.join(f1), Fiber.join(f2)]);
        expect(loads).toBe(2);
      }),
    );

    // 2. Opt-in coalesce: "in-flight" — concurrent fibers share one load; errors never poison
    const coalescedStore = MemoryCache.make<string, string>({
      name: "server-coalesced",
      maxBytes: 1024,
      sizeOf: SizeOf.utf8,
      coalesce: "in-flight",
    });

    await runWithTestClock(
      Effect.gen(function* () {
        const gate = yield* Deferred.make<void>();
        let loads = 0;
        const load = Effect.gen(function* () {
          loads++;
          yield* Deferred.await(gate);
          return "shared-value";
        });

        const f1 = yield* Effect.forkChild(coalescedStore.getOrLoad("k", load));
        const f2 = yield* Effect.forkChild(coalescedStore.getOrLoad("k", load));
        const f3 = yield* Effect.forkChild(coalescedStore.getOrLoad("k", load));
        yield* Effect.yieldNow;
        yield* Deferred.succeed(gate, undefined);
        const results = yield* Effect.all([Fiber.join(f1), Fiber.join(f2), Fiber.join(f3)]);
        expect(results).toEqual(["shared-value", "shared-value", "shared-value"]);
        expect(loads).toBe(1);

        // Failing in-flight load does not poison subsequent callers
        let attempts = 0;
        const flaky = Effect.suspend(() => {
          attempts++;
          return attempts === 1 ? Effect.fail("boom") : Effect.succeed("recovered");
        });
        expect(yield* Effect.flip(coalescedStore.getOrLoad("err-key", flaky))).toBe("boom");
        expect(yield* coalescedStore.getOrLoad("err-key", flaky)).toBe("recovered");
        expect(attempts).toBe(2);
      }),
    );
  });

  test("MemoryCache.budget partitions isolate RAM and reports aggregated stats", async () => {
    const budget = MemoryCache.budget(1000);
    const blocks = budget.create<string, Uint8Array>("blocks", {
      maxBytes: 600,
      sizeOf: SizeOf.bytes,
    });
    const receipts = budget.create<string, Uint8Array>("receipts", {
      share: 0.4,
      sizeOf: SizeOf.bytes,
    });

    expect(budget.allocatedBytes()).toBe(1000);
    expect(budget.remainingBytes()).toBe(0);
    expect(() =>
      budget.create("overflow", { maxBytes: 1, sizeOf: SizeOf.bytes }),
    ).toThrow(RangeError);
    expect(() =>
      budget.create("blocks", { maxBytes: 1, sizeOf: SizeOf.bytes }),
    ).toThrow(RangeError);

    await runWithTestClock(
      Effect.gen(function* () {
        yield* blocks.set("b1", new Uint8Array(250));
        yield* receipts.set("r1", new Uint8Array(150));
        yield* blocks.get("b1");
        yield* receipts.get("missing");

        const agg = budget.stats();
        expect(agg.totalBytes).toBe(1000);
        expect(agg.usedBytes).toBe(400);
        expect(agg.totalEntries).toBe(2);
        expect(agg.totalHits).toBe(1);
        expect(agg.totalMisses).toBe(1);
        expect(agg.hitRate).toBe(0.5);
        expect(agg.caches.blocks?.bytes).toBe(250);
        expect(agg.caches.receipts?.bytes).toBe(150);
      }),
    );
  });

  test("Effect Service + Layer ergonomics: layer(store), layerFresh, and custom MemoryCache.Tag", async () => {
    // Module-scoped store persists across separate Effect runs (simulating warm Workers requests)
    const moduleStore = MemoryCache.make<string, string>({
      name: "module-scoped",
      maxBytes: 1024,
      sizeOf: SizeOf.utf8,
    });

    const req1 = Effect.gen(function* () {
      const cache = yield* MemoryCache;
      yield* cache.set("k", "persisted");
    });
    const req2 = Effect.gen(function* () {
      const cache = yield* MemoryCache;
      return yield* cache.get("k");
    });

    await Effect.runPromise(req1.pipe(Effect.provide(MemoryCache.layer(moduleStore))));
    const got = await Effect.runPromise(req2.pipe(Effect.provide(MemoryCache.layer(moduleStore))));
    expect(got).toEqual(Option.some("persisted"));

    // layerFresh isolates every test run
    const freshLayer = MemoryCache.layerFresh<string>({ maxBytes: 1024, sizeOf: SizeOf.utf8 });
    await Effect.runPromise(req1.pipe(Effect.provide(freshLayer)));
    const freshGot = await Effect.runPromise(req2.pipe(Effect.provide(freshLayer)));
    expect(freshGot).toEqual(Option.none());

    // Multiple named custom tags coexist cleanly in one Layer
    const Blocks = MemoryCache.Tag<string, Uint8Array, "app/Blocks">("app/Blocks");
    const Accounts = MemoryCache.Tag<string, { readonly id: string }, "app/Accounts">("app/Accounts");

    const blockStore = MemoryCache.make<string, Uint8Array>({ maxBytes: 1024, sizeOf: SizeOf.bytes });
    const appLayer = Layer.merge(
      Blocks.layer(blockStore),
      Accounts.layerFresh({ maxBytes: 1024, sizeOf: SizeOf.jsonEstimate }),
    );

    const out = await Effect.runPromise(
      Effect.gen(function* () {
        const b = yield* Blocks;
        const a = yield* Accounts;
        yield* b.set("1", new Uint8Array([9, 8]));
        yield* a.set("u1", { id: "u1" });
        return {
          block: yield* b.get("1"),
          account: yield* a.get("u1"),
        };
      }).pipe(Effect.provide(appLayer)),
    );

    expect(out.block).toEqual(Option.some(new Uint8Array([9, 8])));
    expect(out.account).toEqual(Option.some({ id: "u1" }));
  });

  test("peek does not mutate SIEVE visited state or hit/miss counters; delete and clear reclaim bytes", async () => {
    const store = MemoryCache.make<string, string>({
      name: "ops",
      maxBytes: 200,
      sizeOf: SizeOf.constant(100),
      ttl: "10 seconds",
      swr: "10 seconds",
    });

    await runWithTestClock(
      Effect.gen(function* () {
        yield* store.set("a", "1");
        yield* store.set("b", "2");

        // peek reads without changing hits/misses or visited bit
        expect(yield* store.peek("a")).toEqual(Option.some("1"));
        expect(yield* store.peek("missing")).toEqual(Option.none());
        expect((yield* store.stats()).hits).toBe(0);
        expect((yield* store.stats()).misses).toBe(0);

        // Stale entry without onStale refreshes synchronously in getOrLoad
        yield* TestClock.adjust("15 seconds");
        const refreshed = yield* store.getOrLoad("a", Effect.succeed("1-fresh"));
        expect(refreshed).toBe("1-fresh");
        expect(yield* store.getWithMeta("a")).toEqual(
          Option.some({ value: "1-fresh", fresh: true, ageMs: 0 }),
        );

        // delete and clear reclaim byte accounting
        expect(yield* store.delete("a")).toBe(true);
        expect(yield* store.delete("a")).toBe(false);
        expect((yield* store.stats()).bytes).toBe(100);
        yield* store.clear();
        expect((yield* store.stats()).bytes).toBe(0);
        expect((yield* store.stats()).entries).toBe(0);
      }),
    );
  });

  test("setMaxBytes growth updates implicit maxEntryBytes and sync methods preserve SIEVE + pure-data invariants", () => {
    const store = MemoryCache.isolate<string, Uint8Array>({
      name: "grow-sync",
      maxBytes: 100,
      sizeOf: SizeOf.bytes,
    });

    // Initially rejects 150-byte entry
    expect(store.setSync("big", new Uint8Array(150))).toBe(false);
    expect(store.hasSync("big")).toBe(false);

    // Growing maxBytes when maxEntryBytes was omitted admits entries up to new maxBytes
    store.setMaxBytesSync(200);
    expect(store.setSync("big", new Uint8Array(150))).toBe(true);
    expect(store.getSync("big")?.byteLength).toBe(150);
    expect(store.peekSync("big")?.byteLength).toBe(150);
    expect(store.statsSync().bytes).toBe(150);

    // Explicit precomputed bytes override
    expect(store.setSync("weighted", new Uint8Array(10), { bytes: 40 })).toBe(true);
    expect(store.statsSync().bytes).toBe(190);
    expect(store.deleteSync("weighted")).toBe(true);
    expect(store.statsSync().bytes).toBe(150);

    // Pure-data invariant still enforced on setSync
    expect(() => store.setSync("bad", Promise.resolve(new Uint8Array(1)) as unknown as Uint8Array)).toThrow(TypeError);

    store.clearSync();
    expect(store.statsSync().entries).toBe(0);
    expect(store.statsSync().bytes).toBe(0);
  });

  test("onEvict, pruneExpiredSync, and evictWhileSync fire only on capacity/expiry/predicate evictions", () => {
    const events: Array<readonly [string, number, string]> = [];
    const store = MemoryCache.isolate<string, number>({
      name: "evict-hooks",
      maxBytes: 30,
      ttl: "10 seconds",
      sizeOf: () => 10,
      onEvict: (k, v, reason) => events.push([k, v, reason]),
    });

    store.setSync("a", 1, { now: 1_000 });
    store.setSync("b", 2, { now: 2_000 });
    store.setSync("c", 3, { now: 3_000 });
    // Overwrite and explicit delete do not invoke onEvict
    store.setSync("c", 30, { now: 3_000 });
    store.deleteSync("c");
    expect(events).toEqual([]);

    store.setSync("c", 3, { now: 3_000 });
    store.getSync("a", 3_500); // mark "a" visited so SIEVE evicts "b"
    store.setSync("d", 4, { now: 4_000 });
    expect(events).toEqual([["b", 2, "capacity"]]);

    // evictWhileSync walks oldest-inserted first ("a" then "c")
    expect(store.evictWhileSync((_, v) => v < 3)).toBe(1);
    expect(events).toEqual([
      ["b", 2, "capacity"],
      ["a", 1, "predicate"],
    ]);

    // pruneExpiredSync sweeps entries whose ttl lapsed at `now`
    expect(store.pruneExpiredSync(13_000)).toBe(1); // "c" expired at 13_000, "d" expires at 14_000
    expect(events).toEqual([
      ["b", 2, "capacity"],
      ["a", 1, "predicate"],
      ["c", 3, "expired"],
    ]);
    expect(store.peekSync("d", 13_000)).toBe(4);
    store.clearSync();
    expect(events).toHaveLength(3); // clear does not fire onEvict
  });
});
