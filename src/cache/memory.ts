// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * Byte-budgeted **SIEVE** isolate L1 cache (`MemoryCache`).
 *
 * Designed specifically for Cloudflare Workers isolates (128 MiB RAM ceiling, strict
 * cross-request I/O isolation) while working identically on Bun and Node:
 *
 * - **SIEVE eviction** (Zhang et al., NSDI '24): O(1) hit path (`visited = true`, no linked-list
 *   relinking) and O(1) amortized eviction that demotes one-hit scans on the first sweep while
 *   retaining hot keys.
 * - **Strict byte budget**: enforces `maxBytes`, optional `maxEntries`, and `maxEntryBytes`
 *   (oversize entries are auto-skipped rather than thrashing the cache).
 * - **Pure-data invariant**: refuses to store `Response`, `Request`, Web Streams, or `Promise`s
 *   so a cache entry can never leak a cross-request I/O handle in Cloudflare Workers.
 * - **Coalescing off by default**: `coalesce: "none"` avoids sharing in-flight promises across
 *   Workers requests (which triggers `Cannot perform I/O on behalf of a different request`).
 *   Opt into `coalesce: "in-flight"` on Node/Bun servers where shared deduplication is safe.
 * - **Effect `Clock`-driven TTL & SWR**: deterministic with `TestClock` — zero `sleep` needed.
 * - **Module-scoped store + per-request Layer**: allocate `MemoryCache.make(...)` at module scope
 *   so data persists across warm isolate requests, and provide it via `MemoryCache.layer(store)`.
 */

import { Clock, Context, Deferred, Duration, Effect, Exit, Layer, Option } from "effect";
import { estimateJsonBytes } from "./codec.ts";

const utf8Encoder = new TextEncoder();

/** Common `sizeOf` estimators for byte-budgeted caches. */
export const SizeOf = {
  /** Exact byte length of a `Uint8Array`, `ArrayBuffer`, or `ArrayBufferView`. */
  bytes: (value: Uint8Array | ArrayBuffer | ArrayBufferView): number => value.byteLength,
  /** Exact UTF-8 encoded byte length of a string. */
  utf8: (value: string): number => utf8Encoder.encode(value).byteLength,
  /** Recursive in-memory byte estimate for JSON-like objects, arrays, and primitives. */
  jsonEstimate: (value: unknown): number => estimateJsonBytes(value),
  /** Fixed byte cost per entry (useful for fixed-size structs or deterministic tests). */
  constant:
    (bytes: number): ((value: unknown) => number) =>
    () =>
      bytes,
} as const;

/** Request coalescing mode for `getOrLoad`. */
export type CoalesceMode = "none" | "in-flight";

/** Configuration for a byte-budgeted SIEVE `MemoryCacheStore`. */
export interface MemoryCacheOptions<K = string, V = unknown> {
  /** Human-readable name reported in `stats()`. Defaults to `"default"`. */
  readonly name?: string;
  /** Maximum total bytes retained across all entries. Must be > 0. */
  readonly maxBytes: number;
  /** Optional cap on total number of retained entries. Must be > 0 when set. */
  readonly maxEntries?: number;
  /** Maximum bytes for a single entry; larger entries are skipped. Defaults to `maxBytes`. */
  readonly maxEntryBytes?: number;
  /** Byte-size estimator charged against `maxBytes` for each stored entry. */
  readonly sizeOf: (value: V, key: K) => number;
  /** Default time-to-live for fresh entries. Omit for no expiration. */
  readonly ttl?: Duration.Input;
  /** Optional stale-while-revalidate grace window after `ttl` expires. */
  readonly swr?: Duration.Input;
  /**
   * Optional shorter TTL applied automatically when `isNotFound(value)` holds
   * (by default `null`, `undefined`, or `Option.none()`).
   */
  readonly notFoundTtl?: Duration.Input;
  /** Custom predicate identifying negative ("not found") values for `notFoundTtl`. */
  readonly isNotFound?: (value: V) => boolean;
  /**
   * Optional callback invoked whenever an entry is evicted for room (`"capacity"`),
   * swept as expired (`"expired"`), or removed by `evictWhileSync` (`"predicate"`).
   * Not called on explicit `delete`, overwrite `set`, or `clear`.
   */
  readonly onEvict?: ((key: K, value: V, reason: "capacity" | "expired" | "predicate") => void) | undefined;
  /**
   * In-flight deduplication mode for `getOrLoad`:
   * - `"none"` (default): Cloudflare Workers-safe; never shares fibers/promises across requests.
   * - `"in-flight"`: coalesces concurrent loads for the same key (safe on Node/Bun servers).
   */
  readonly coalesce?: CoalesceMode;
}

/** Per-entry override options for `set` / `setSync`. */
export interface MemoryCacheSetOptions {
  /** Override TTL for this entry (defaults to cache `ttl`, or `notFoundTtl` for negative values). */
  readonly ttl?: Duration.Input;
  /** Override SWR grace window for this entry (defaults to cache `swr`). */
  readonly swr?: Duration.Input;
  /** Explicit precomputed byte weight for this entry (defaults to `sizeOf(value, key)`). */
  readonly bytes?: number;
}

/** Per-call options for `getOrLoad`. */
export interface MemoryCacheLoadOptions<V, E = never, R = never> {
  /** Override TTL for the loaded value. */
  readonly ttl?: Duration.Input;
  /** Override SWR grace window for the loaded value. */
  readonly swr?: Duration.Input;
  /** Override negative-cache TTL for this call. */
  readonly notFoundTtl?: Duration.Input;
  /** Return `false` to skip storing the loaded value in L1 (e.g. partial or error payloads). */
  readonly cacheWhen?: (value: V) => boolean;
  /**
   * Optional callback invoked when a stale (within `swr`) entry is hit.
   * When provided, `getOrLoad` immediately returns the stale value and hands the refresh
   * `Effect` to this callback (e.g. `(refresh) => ctx.waitUntil(Effect.runPromise(refresh))`).
   * When omitted, `getOrLoad` refreshes synchronously before returning.
   */
  readonly onStale?: (refresh: Effect.Effect<V, E, R>) => void;
}

/** Cache lookup result returned by `getWithMeta`. */
export interface MemoryCacheEntry<V> {
  readonly value: V;
  /** `true` while within `ttl` (or when no `ttl` is set); `false` during the `swr` grace window. */
  readonly fresh: boolean;
  /** Elapsed milliseconds since this entry was stored, according to Effect `Clock`. */
  readonly ageMs: number;
}

/** Live counters and occupancy snapshot for a `MemoryCache`. */
export interface MemoryCacheStats {
  readonly name: string;
  readonly hits: number;
  readonly misses: number;
  readonly staleHits: number;
  readonly evictions: number;
  readonly oversizeSkips: number;
  readonly bytes: number;
  readonly entries: number;
  readonly maxBytes: number;
  readonly hitRate: number;
}

/** Effectful L1 cache operations exposed by both `MemoryCacheStore` and `MemoryCache` services. */
export interface MemoryCacheService<K = string, V = unknown> {
  readonly name: string;
  /** Look up a key, returning `Option.some(value)` on fresh or SWR-stale hit. */
  readonly get: (key: K) => Effect.Effect<Option.Option<V>>;
  /** Look up a key with freshness and age metadata (uses Effect `Clock`). */
  readonly getWithMeta: (key: K) => Effect.Effect<Option.Option<MemoryCacheEntry<V>>>;
  /** Read a non-expired value without touching SIEVE `visited` state or hit/miss counters. */
  readonly peek: (key: K) => Effect.Effect<Option.Option<V>>;
  /** Check whether a non-expired entry exists without touching SIEVE `visited` state or stats. */
  readonly has: (key: K) => Effect.Effect<boolean>;
  /** Store a value; returns `false` if skipped for exceeding `maxEntryBytes`/`maxBytes`. */
  readonly set: (key: K, value: V, options?: MemoryCacheSetOptions) => Effect.Effect<boolean>;
  /** Remove a single key; returns `true` if it was present. */
  readonly delete: (key: K) => Effect.Effect<boolean>;
  /** Remove all entries from the cache. */
  readonly clear: () => Effect.Effect<void>;
  /** Look up or compute a value, storing pure results according to `ttl`, `notFoundTtl`, and `cacheWhen`. */
  readonly getOrLoad: <E, R>(
    key: K,
    load: Effect.Effect<V, E, R>,
    options?: MemoryCacheLoadOptions<V, E, R>,
  ) => Effect.Effect<V, E, R>;
  /** Dynamically rebalance `maxBytes`, immediately evicting via SIEVE if shrunk. */
  readonly setMaxBytes: (maxBytes: number) => Effect.Effect<void>;
  /** Snapshot current cache counters and memory usage. */
  readonly stats: () => Effect.Effect<MemoryCacheStats>;
}

/**
 * Pure isolate-scoped backing store allocated at module scope and shared across warm requests.
 * Implements `MemoryCacheService<K, V>` directly and can also be provided via `MemoryCache.layer(store)`.
 *
 * Also exposes zero-overhead synchronous `*Sync` methods for hot-path lookups (e.g. tight
 * Parquet/BCS loops) without Effect fiber allocation overhead, preserving all SIEVE, byte-budget,
 * TTL/SWR, and pure-data invariants.
 */
export interface MemoryCacheStore<K = string, V = unknown> extends MemoryCacheService<K, V> {
  /** Synchronous lookup (defaults to `Date.now()`); marks SIEVE `visited` and updates hit/miss stats. */
  readonly getSync: (key: K, now?: number) => V | undefined;
  /** Synchronous read without touching SIEVE `visited` state or hit/miss stats. */
  readonly peekSync: (key: K, now?: number) => V | undefined;
  /** Synchronous existence check without touching SIEVE `visited` state or stats. */
  readonly hasSync: (key: K, now?: number) => boolean;
  /** Non-expired keys currently held in the cache without touching SIEVE `visited` state or stats. */
  readonly keysSync: (now?: number) => Array<K>;
  /** Non-expired `[key, value]` entries currently held in the cache without touching SIEVE `visited` state or stats. */
  readonly entriesSync: (now?: number) => Array<readonly [K, V]>;
  /** Synchronous store (defaults to `Date.now()`); enforces pure-data invariant and byte budget. */
  readonly setSync: (key: K, value: V, options?: MemoryCacheSetOptions & { readonly now?: number }) => boolean;
  /** Synchronous delete; returns `true` if the key was present. */
  readonly deleteSync: (key: K) => boolean;
  /** Sweep all expired entries (`now >= staleUntil`), invoking `onEvict` for each; returns count removed. */
  readonly pruneExpiredSync: (now?: number) => number;
  /** Evict from the oldest-inserted end while `predicate(key, value)` holds, invoking `onEvict` for each. */
  readonly evictWhileSync: (predicate: (key: K, value: V) => boolean) => number;
  /** Synchronous clear of all entries. */
  readonly clearSync: () => void;
  /** Synchronously rebalance `maxBytes`, immediately evicting via SIEVE if shrunk. */
  readonly setMaxBytesSync: (maxBytes: number) => void;
  /** Synchronous stats snapshot (handy for `/healthz` or diagnostics outside Effect). */
  readonly statsSync: () => MemoryCacheStats;
}

/** Phantom nominal identifier for typed custom `MemoryCache.Tag` instances. */
export interface MemoryCacheTagId<Id extends string, K, V> {
  readonly _tag: "@miraicloud/effect-workers/MemoryCacheTag";
  readonly _id: Id;
  readonly _k?: K;
  readonly _v?: V;
}

/** A typed `Context.Service` tag for a named L1 cache, with `.layer(store)` and `.layerFresh(opts)`. */
export interface MemoryCacheTag<Id, K, V> extends Context.Service<Id, MemoryCacheService<K, V>> {
  readonly layer: (store: MemoryCacheStore<K, V>) => Layer.Layer<Id>;
  readonly layerFresh: (options: MemoryCacheOptions<K, V>) => Layer.Layer<Id>;
}

/** Options when allocating a named slice from a shared `MemoryCacheBudget`. */
export type BudgetCacheOptions<K, V> = Omit<MemoryCacheOptions<K, V>, "name" | "maxBytes"> &
  ({ readonly maxBytes: number; readonly share?: never } | { readonly share: number; readonly maxBytes?: never });

/** Aggregated stats across all caches sharing a `MemoryCacheBudget`. */
export interface MemoryCacheBudgetStats {
  readonly totalBytes: number;
  readonly allocatedBytes: number;
  readonly remainingBytes: number;
  readonly usedBytes: number;
  readonly totalEntries: number;
  readonly totalHits: number;
  readonly totalMisses: number;
  readonly totalStaleHits: number;
  readonly totalEvictions: number;
  readonly totalOversizeSkips: number;
  readonly hitRate: number;
  readonly caches: Readonly<Record<string, MemoryCacheStats>>;
}

/** Partitioned byte-budget allocator for an isolate's L1 caches. */
export interface MemoryCacheBudget {
  readonly totalBytes: number;
  readonly allocatedBytes: () => number;
  readonly remainingBytes: () => number;
  readonly create: <K = string, V = unknown>(
    name: string,
    options: BudgetCacheOptions<K, V>,
  ) => MemoryCacheStore<K, V>;
  readonly stats: () => MemoryCacheBudgetStats;
}

interface SieveNode<K, V> {
  readonly key: K;
  value: V;
  bytes: number;
  storedAt: number;
  freshUntil: number;
  staleUntil: number;
  visited: boolean;
  prev: SieveNode<K, V> | null;
  next: SieveNode<K, V> | null;
}

const toMillisOptional = (input: Duration.Input | undefined): number | undefined => {
  if (input === undefined) return undefined;
  const ms = Duration.toMillis(Duration.fromInputUnsafe(input));
  if (!Number.isFinite(ms)) return Number.POSITIVE_INFINITY;
  return Math.max(0, ms);
};

const defaultIsNotFound = (value: unknown): boolean =>
  value === null || value === undefined || (Option.isOption(value) && Option.isNone(value));

const impureKind = (value: unknown): string | undefined => {
  if (value === null || typeof value !== "object") return undefined;
  if (typeof Response !== "undefined" && value instanceof Response) return "Response";
  if (typeof Request !== "undefined" && value instanceof Request) return "Request";
  if (typeof ReadableStream !== "undefined" && value instanceof ReadableStream) return "ReadableStream";
  if (typeof WritableStream !== "undefined" && value instanceof WritableStream) return "WritableStream";
  if (typeof TransformStream !== "undefined" && value instanceof TransformStream) return "TransformStream";
  if (value instanceof Promise || typeof (value as { readonly then?: unknown }).then === "function") {
    return "Promise";
  }
  return undefined;
};

const assertPureData = (value: unknown, cacheName: string): void => {
  const kind = impureKind(value);
  if (kind !== undefined) {
    throw new TypeError(
      `MemoryCache("${cacheName}") refuses to store ${kind}: caching I/O handles or Promises violates Cloudflare Workers request isolation. Store pure data (e.g. Uint8Array, string, or plain objects) instead.`,
    );
  }
};

/**
 * Allocate a pure, isolate-scoped byte-budgeted SIEVE cache store.
 *
 * Safe to call at module top level so cached entries persist across warm Cloudflare Workers
 * requests. Provide it to Effect programs via `MemoryCache.layer(store)` or a custom
 * `MemoryCache.Tag(...)`.
 */
const makeStore = <K = string, V = unknown>(options: MemoryCacheOptions<K, V>): MemoryCacheStore<K, V> => {
  const name = options.name ?? "default";
  if (!Number.isFinite(options.maxBytes) || options.maxBytes <= 0) {
    throw new RangeError(`MemoryCache("${name}"): maxBytes must be a finite number > 0`);
  }
  if (options.maxEntries !== undefined && (!Number.isInteger(options.maxEntries) || options.maxEntries <= 0)) {
    throw new RangeError(`MemoryCache("${name}"): maxEntries must be an integer > 0`);
  }
  const explicitMaxEntryBytes = options.maxEntryBytes;
  if (explicitMaxEntryBytes !== undefined && (!Number.isFinite(explicitMaxEntryBytes) || explicitMaxEntryBytes <= 0)) {
    throw new RangeError(`MemoryCache("${name}"): maxEntryBytes must be a finite number > 0`);
  }

  let maxBytes = options.maxBytes;
  const maxEntries = options.maxEntries;
  const sizeOf = options.sizeOf;
  const defaultTtlMs = toMillisOptional(options.ttl);
  const defaultSwrMs = toMillisOptional(options.swr) ?? 0;
  const defaultNotFoundTtlMs = toMillisOptional(options.notFoundTtl);
  const isNotFound = options.isNotFound ?? (defaultIsNotFound as (v: V) => boolean);
  const onEvict = options.onEvict;
  const coalesce: CoalesceMode = options.coalesce ?? "none";

  const map = new Map<K, SieveNode<K, V>>();
  const inflight = new Map<K, Deferred.Deferred<V, unknown>>();

  let head: SieveNode<K, V> | null = null;
  let tail: SieveNode<K, V> | null = null;
  let hand: SieveNode<K, V> | null = null;

  let usedBytes = 0;
  let hits = 0;
  let misses = 0;
  let staleHits = 0;
  let evictions = 0;
  let oversizeSkips = 0;

  const unlink = (node: SieveNode<K, V>): void => {
    if (hand === node) {
      hand = node.prev;
    }
    if (node.prev !== null) {
      node.prev.next = node.next;
    } else {
      head = node.next;
    }
    if (node.next !== null) {
      node.next.prev = node.prev;
    } else {
      tail = node.prev;
    }
    node.prev = null;
    node.next = null;
  };

  const removeNode = (node: SieveNode<K, V>): void => {
    unlink(node);
    map.delete(node.key);
    usedBytes -= node.bytes;
  };

  const evictOne = (protect: SieveNode<K, V> | null): boolean => {
    if (tail === null) return false;
    let cur: SieveNode<K, V> | null = hand ?? tail;
    const limit = map.size * 2 + 2;
    let steps = 0;
    while (cur !== null && steps < limit) {
      steps++;
      if (cur === protect) {
        cur = cur.prev ?? tail;
        if (cur === protect) return false;
        continue;
      }
      if (!cur.visited) {
        hand = cur.prev;
        removeNode(cur);
        evictions++;
        onEvict?.(cur.key, cur.value, "capacity");
        return true;
      }
      cur.visited = false;
      cur = cur.prev ?? tail;
    }
    return false;
  };

  const resolveDeadlines = (
    value: V,
    now: number,
    ttlOverride?: Duration.Input,
    swrOverride?: Duration.Input,
    notFoundTtlOverride?: Duration.Input,
  ): { readonly freshUntil: number; readonly staleUntil: number } => {
    const negative = isNotFound(value);
    const nfTtl = toMillisOptional(notFoundTtlOverride) ?? defaultNotFoundTtlMs;
    if (negative && nfTtl !== undefined) {
      const deadline = now + nfTtl;
      return { freshUntil: deadline, staleUntil: deadline };
    }
    const ttlMs = toMillisOptional(ttlOverride) ?? defaultTtlMs;
    if (ttlMs === undefined || !Number.isFinite(ttlMs)) {
      return { freshUntil: Number.POSITIVE_INFINITY, staleUntil: Number.POSITIVE_INFINITY };
    }
    const swrMs = toMillisOptional(swrOverride) ?? defaultSwrMs;
    const freshUntil = now + ttlMs;
    const staleUntil = freshUntil + swrMs;
    return { freshUntil, staleUntil };
  };

  const setAt = (
    key: K,
    value: V,
    now: number,
    ttlOverride?: Duration.Input,
    swrOverride?: Duration.Input,
    notFoundTtlOverride?: Duration.Input,
    bytesOverride?: number,
  ): boolean => {
    assertPureData(value, name);

    const rawBytes = bytesOverride !== undefined ? bytesOverride : sizeOf(value, key);
    const itemBytes = Number.isFinite(rawBytes) ? Math.max(0, Math.ceil(rawBytes)) : Number.POSITIVE_INFINITY;
    const existing = map.get(key);
    const entryLimit = explicitMaxEntryBytes ?? maxBytes;

    if (itemBytes > entryLimit || itemBytes > maxBytes) {
      oversizeSkips++;
      if (existing !== undefined) {
        removeNode(existing);
      }
      return false;
    }

    const { freshUntil, staleUntil } = resolveDeadlines(
      value,
      now,
      ttlOverride,
      swrOverride,
      notFoundTtlOverride,
    );

    if (existing !== undefined) {
      usedBytes += itemBytes - existing.bytes;
      existing.value = value;
      existing.bytes = itemBytes;
      existing.storedAt = now;
      existing.freshUntil = freshUntil;
      existing.staleUntil = staleUntil;
      existing.visited = true;
      while (usedBytes > maxBytes && map.size > 1) {
        if (!evictOne(existing)) break;
      }
      return true;
    }

    while (
      map.size > 0 &&
      (usedBytes + itemBytes > maxBytes || (maxEntries !== undefined && map.size >= maxEntries))
    ) {
      if (!evictOne(null)) break;
    }

    const node: SieveNode<K, V> = {
      key,
      value,
      bytes: itemBytes,
      storedAt: now,
      freshUntil,
      staleUntil,
      visited: false,
      prev: null,
      next: head,
    };
    if (head !== null) {
      head.prev = node;
    } else {
      tail = node;
    }
    head = node;
    map.set(key, node);
    usedBytes += itemBytes;
    return true;
  };

  const getWithMetaAt = (key: K, now: number): Option.Option<MemoryCacheEntry<V>> => {
    const node = map.get(key);
    if (node === undefined) {
      misses++;
      return Option.none();
    }
    if (now >= node.staleUntil) {
      removeNode(node);
      onEvict?.(node.key, node.value, "expired");
      misses++;
      return Option.none();
    }
    node.visited = true;
    const ageMs = Math.max(0, now - node.storedAt);
    if (now < node.freshUntil) {
      hits++;
      return Option.some({ value: node.value, fresh: true, ageMs });
    }
    staleHits++;
    return Option.some({ value: node.value, fresh: false, ageMs });
  };

  const statsSync = (): MemoryCacheStats => {
    const totalHits = hits + staleHits;
    const lookups = totalHits + misses;
    return {
      name,
      hits,
      misses,
      staleHits,
      evictions,
      oversizeSkips,
      bytes: usedBytes,
      entries: map.size,
      maxBytes,
      hitRate: lookups > 0 ? totalHits / lookups : 0,
    };
  };

  const getWithMeta = (key: K): Effect.Effect<Option.Option<MemoryCacheEntry<V>>> =>
    Effect.map(Clock.currentTimeMillis, (now) => getWithMetaAt(key, now));

  const get = (key: K): Effect.Effect<Option.Option<V>> =>
    Effect.map(getWithMeta(key), Option.map((entry) => entry.value));

  const peek = (key: K): Effect.Effect<Option.Option<V>> =>
    Effect.map(Clock.currentTimeMillis, (now) => {
      const node = map.get(key);
      if (node === undefined || now >= node.staleUntil) return Option.none();
      return Option.some(node.value);
    });

  const has = (key: K): Effect.Effect<boolean> =>
    Effect.map(Clock.currentTimeMillis, (now) => {
      const node = map.get(key);
      return node !== undefined && now < node.staleUntil;
    });

  const set = (key: K, value: V, setOpts?: MemoryCacheSetOptions): Effect.Effect<boolean> =>
    Effect.flatMap(Clock.currentTimeMillis, (now) =>
      Effect.sync(() => setAt(key, value, now, setOpts?.ttl, setOpts?.swr, undefined, setOpts?.bytes)),
    );

  const deleteSync = (key: K): boolean => {
    const node = map.get(key);
    if (node === undefined) return false;
    removeNode(node);
    return true;
  };

  const pruneExpiredSync = (now = Date.now()): number => {
    let removed = 0;
    let cur = tail;
    while (cur !== null) {
      const prev = cur.prev;
      if (now >= cur.staleUntil) {
        removeNode(cur);
        onEvict?.(cur.key, cur.value, "expired");
        removed++;
      }
      cur = prev;
    }
    return removed;
  };

  const evictWhileSync = (predicate: (key: K, value: V) => boolean): number => {
    let removed = 0;
    let cur = tail;
    while (cur !== null) {
      const prev = cur.prev;
      if (!predicate(cur.key, cur.value)) break;
      removeNode(cur);
      onEvict?.(cur.key, cur.value, "predicate");
      removed++;
      cur = prev;
    }
    return removed;
  };

  const del = (key: K): Effect.Effect<boolean> => Effect.sync(() => deleteSync(key));

  const clearSync = (): void => {
    map.clear();
    head = null;
    tail = null;
    hand = null;
    usedBytes = 0;
  };

  const clear = (): Effect.Effect<void> => Effect.sync(clearSync);

  const setMaxBytesSync = (newMaxBytes: number): void => {
    if (!Number.isFinite(newMaxBytes) || newMaxBytes <= 0) {
      throw new RangeError(`MemoryCache("${name}"): maxBytes must be a finite number > 0`);
    }
    if (newMaxBytes === maxBytes) return;
    maxBytes = newMaxBytes;
    while (usedBytes > maxBytes && map.size > 0) {
      if (!evictOne(null)) break;
    }
  };

  const setMaxBytes = (newMaxBytes: number): Effect.Effect<void> => Effect.sync(() => setMaxBytesSync(newMaxBytes));

  const getSync = (key: K, now = Date.now()): V | undefined => {
    const entry = getWithMetaAt(key, now);
    return Option.isSome(entry) ? entry.value.value : undefined;
  };

  const peekSync = (key: K, now = Date.now()): V | undefined => {
    const node = map.get(key);
    if (node === undefined || now >= node.staleUntil) return undefined;
    return node.value;
  };

  const hasSync = (key: K, now = Date.now()): boolean => {
    const node = map.get(key);
    return node !== undefined && now < node.staleUntil;
  };

  const keysSync = (now = Date.now()): Array<K> => {
    const out: Array<K> = [];
    for (const [k, node] of map) {
      if (now < node.staleUntil) out.push(k);
    }
    return out;
  };

  const entriesSync = (now = Date.now()): Array<readonly [K, V]> => {
    const out: Array<readonly [K, V]> = [];
    for (const [k, node] of map) {
      if (now < node.staleUntil) out.push([k, node.value]);
    }
    return out;
  };

  const setSync = (key: K, value: V, setOpts?: MemoryCacheSetOptions & { readonly now?: number }): boolean =>
    setAt(key, value, setOpts?.now ?? Date.now(), setOpts?.ttl, setOpts?.swr, undefined, setOpts?.bytes);

  const loadAndStore = <E, R>(
    key: K,
    load: Effect.Effect<V, E, R>,
    loadOpts?: MemoryCacheLoadOptions<V, E, R>,
  ): Effect.Effect<V, E, R> =>
    Effect.gen(function* () {
      const value = yield* load;
      const shouldCache = loadOpts?.cacheWhen ? loadOpts.cacheWhen(value) : true;
      if (shouldCache) {
        const now = yield* Clock.currentTimeMillis;
        setAt(key, value, now, loadOpts?.ttl, loadOpts?.swr, loadOpts?.notFoundTtl);
      }
      return value;
    });

  const runCoalesced = <E, R>(
    key: K,
    load: Effect.Effect<V, E, R>,
    loadOpts?: MemoryCacheLoadOptions<V, E, R>,
  ): Effect.Effect<V, E, R> =>
    Effect.suspend(() => {
      const existing = inflight.get(key);
      if (existing !== undefined) {
        return Deferred.await(existing) as Effect.Effect<V, E>;
      }
      return Effect.gen(function* () {
        const deferred = yield* Deferred.make<V, unknown>();
        inflight.set(key, deferred);
        const exit = yield* Effect.exit(loadAndStore(key, load, loadOpts)).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              if (inflight.get(key) === deferred) {
                inflight.delete(key);
              }
            }),
          ),
        );
        yield* Deferred.done(deferred, exit);
        return yield* Exit.isSuccess(exit) ? Effect.succeed(exit.value) : Effect.failCause(exit.cause);
      });
    });

  const getOrLoad = <E, R>(
    key: K,
    load: Effect.Effect<V, E, R>,
    loadOpts?: MemoryCacheLoadOptions<V, E, R>,
  ): Effect.Effect<V, E, R> =>
    Effect.gen(function* () {
      const entry = yield* getWithMeta(key);
      if (Option.isSome(entry)) {
        if (entry.value.fresh) {
          return entry.value.value;
        }
        if (loadOpts?.onStale !== undefined) {
          const refresh =
            coalesce === "in-flight"
              ? runCoalesced(key, load, loadOpts)
              : loadAndStore(key, load, loadOpts);
          loadOpts.onStale(refresh);
          return entry.value.value;
        }
      }
      return coalesce === "in-flight"
        ? yield* runCoalesced(key, load, loadOpts)
        : yield* loadAndStore(key, load, loadOpts);
    });

  return {
    name,
    get,
    getWithMeta,
    peek,
    has,
    set,
    delete: del,
    clear,
    getOrLoad,
    setMaxBytes,
    stats: () => Effect.sync(statsSync),
    getSync,
    peekSync,
    hasSync,
    keysSync,
    entriesSync,
    setSync,
    deleteSync,
    pruneExpiredSync,
    evictWhileSync,
    clearSync,
    setMaxBytesSync,
    statsSync,
  };
};

/**
 * Allocate a Workers-safe module-scoped isolate cache store (`coalesce: "none"` enforced).
 */
const isolate = <K = string, V = unknown>(
  options: Omit<MemoryCacheOptions<K, V>, "coalesce">,
): MemoryCacheStore<K, V> => makeStore<K, V>({ ...options, coalesce: "none" });

/**
 * Partition a shared isolate byte budget across multiple named `MemoryCacheStore` instances
 * with aggregated stats and over-allocation protection.
 */
const createBudget = (totalBytes: number): MemoryCacheBudget => {
  if (!Number.isFinite(totalBytes) || totalBytes <= 0) {
    throw new RangeError("MemoryCache.budget: totalBytes must be a finite number > 0");
  }
  let allocated = 0;
  const stores = new Map<string, MemoryCacheStore<never, never>>();

  return {
    totalBytes,
    allocatedBytes: () => allocated,
    remainingBytes: () => totalBytes - allocated,
    create: <K = string, V = unknown>(
      name: string,
      options: BudgetCacheOptions<K, V>,
    ): MemoryCacheStore<K, V> => {
      if (stores.has(name)) {
        throw new RangeError(`MemoryCache.budget: cache "${name}" already exists`);
      }
      let sliceBytes: number;
      if ("share" in options && options.share !== undefined) {
        if (!Number.isFinite(options.share) || options.share <= 0 || options.share > 1) {
          throw new RangeError(`MemoryCache.budget("${name}"): share must be in (0, 1]`);
        }
        sliceBytes = Math.floor(totalBytes * options.share);
      } else {
        sliceBytes = options.maxBytes;
      }
      if (!Number.isFinite(sliceBytes) || sliceBytes <= 0) {
        throw new RangeError(`MemoryCache.budget("${name}"): slice maxBytes must be > 0`);
      }
      if (allocated + sliceBytes > totalBytes) {
        throw new RangeError(
          `MemoryCache.budget("${name}"): requested ${sliceBytes} bytes exceeds remaining budget (${totalBytes - allocated} of ${totalBytes} bytes)`,
        );
      }

      const { share: _share, maxBytes: _maxBytes, ...rest } = options as MemoryCacheOptions<K, V> & {
        readonly share?: number;
      };
      const store = makeStore<K, V>({ ...rest, name, maxBytes: sliceBytes });
      allocated += sliceBytes;
      stores.set(name, store as unknown as MemoryCacheStore<never, never>);
      return store;
    },
    stats: (): MemoryCacheBudgetStats => {
      const caches: Record<string, MemoryCacheStats> = {};
      let usedBytes = 0;
      let totalEntries = 0;
      let totalHits = 0;
      let totalMisses = 0;
      let totalStaleHits = 0;
      let totalEvictions = 0;
      let totalOversizeSkips = 0;

      for (const [name, store] of stores) {
        const s = store.statsSync();
        caches[name] = s;
        usedBytes += s.bytes;
        totalEntries += s.entries;
        totalHits += s.hits;
        totalMisses += s.misses;
        totalStaleHits += s.staleHits;
        totalEvictions += s.evictions;
        totalOversizeSkips += s.oversizeSkips;
      }

      const combinedHits = totalHits + totalStaleHits;
      const lookups = combinedHits + totalMisses;
      return {
        totalBytes,
        allocatedBytes: allocated,
        remainingBytes: totalBytes - allocated,
        usedBytes,
        totalEntries,
        totalHits,
        totalMisses,
        totalStaleHits,
        totalEvictions,
        totalOversizeSkips,
        hitRate: lookups > 0 ? combinedHits / lookups : 0,
        caches,
      };
    },
  };
};

/**
 * Create a typed `Context.Service` tag for a named L1 cache when a Worker maintains
 * multiple distinct isolate caches.
 *
 * ```ts
 * const BlockCache = MemoryCache.Tag<string, Uint8Array>("app/BlockCache");
 * // Pass an explicit literal third type arg for compile-time nominal separation
 * // between two tags sharing the same `<K, V>`:
 * const ReceiptCache = MemoryCache.Tag<string, Uint8Array, "app/ReceiptCache">("app/ReceiptCache");
 * ```
 */
function makeTag<K = string, V = unknown, const Id extends string = string>(
  id: Id,
): MemoryCacheTag<MemoryCacheTagId<Id, K, V>, K, V> {
  const Base = Context.Service<MemoryCacheTagId<Id, K, V>, MemoryCacheService<K, V>>(id);
  return Object.assign(Base, {
    layer: (store: MemoryCacheStore<K, V>): Layer.Layer<MemoryCacheTagId<Id, K, V>> =>
      Layer.succeed(Base, store),
    layerFresh: (options: MemoryCacheOptions<K, V>): Layer.Layer<MemoryCacheTagId<Id, K, V>> =>
      Layer.sync(Base, () => makeStore<K, V>(options)),
  });
}

/**
 * Default L1 `MemoryCache` Effect Service (`Context.Service`).
 *
 * Provide a module-scoped store via `MemoryCache.layer(store)`, or a fresh per-test store
 * via `MemoryCache.layerFresh(options)`. For multiple named L1 caches in the same Worker,
 * declare typed tags with `MemoryCache.Tag<K, V>("app/MyCache")`.
 */
export class MemoryCache extends Context.Service<MemoryCache, MemoryCacheService<string, unknown>>()(
  "@miraicloud/effect-workers/MemoryCache",
) {
  static readonly make = makeStore;
  static readonly isolate = isolate;
  static readonly budget = createBudget;
  static readonly Tag = makeTag;

  /** Provide a module-scoped `MemoryCacheStore` as the `MemoryCache` Effect service. */
  static readonly layer = <V>(store: MemoryCacheStore<string, V>): Layer.Layer<MemoryCache> =>
    Layer.succeed(MemoryCache, store as unknown as MemoryCacheService<string, unknown>);

  /** Provide a fresh `MemoryCacheStore` per Layer build (ideal for isolated unit tests). */
  static readonly layerFresh = <V>(options: MemoryCacheOptions<string, V>): Layer.Layer<MemoryCache> =>
    Layer.sync(MemoryCache, () => makeStore(options) as unknown as MemoryCacheService<string, unknown>);
}
