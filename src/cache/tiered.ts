// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * Composable L1 → L2 → Origin caching (`TieredCache`).
 *
 * Composes an optional isolate L1 (`MemoryCache`), an optional Cloudflare Tiered Workers Cache L2
 * (`WorkersCache`), and a typed `Codec<V>` into a single Effect service returning
 * `{ value, tier: "l1" | "l2" | "origin", ageMs }`.
 *
 * Supports L1-only, L2-only, or L1+L2 seamlessly via Effect `Layer` composition:
 *
 * ```ts
 * const CacheLive = TieredCache.layer({ codec: Codec.json(BlockSchema) }).pipe(
 *   Layer.provide(MemoryCache.layer(blockStore)),
 *   Layer.provide(WorkersCache.layer(env.CACHED)),
 * );
 * ```
 *
 * Corrupt or schema-drifted L2 payloads fail decode cleanly, evict stale L1 state, and
 * fall through to `origin` instead of crashing the caller.
 *
 * A non-`200` answer from the `Cached` entrypoint (e.g. `404` + `no-store` because the origin
 * found nothing) means the origin **already ran** there. By default `getOrLoad` then fails with
 * `TieredCacheOriginError` instead of running `origin` a second time in the caller
 * (`l2Failure: "fallthrough"` restores the old double-load behaviour). Only transport failures,
 * bypasses and passthrough L2s fall through to the local `origin`.
 */

import { Context, type Duration, Effect, Layer, Option, Schema } from "effect";
import type { Codec } from "./codec.ts";
import {
  MemoryCache,
  type MemoryCacheService,
  type MemoryCacheStore,
  type MemoryCacheTag,
  type MemoryCacheStats,
} from "./memory.ts";
import { WorkersCache, type WorkersCacheGetOptions, type WorkersCacheService } from "./workers.ts";

/**
 * The `Cached` entrypoint answered with a non-`200` status: its origin ran and did not produce a
 * cacheable value. Raised instead of re-running `origin` in the caller.
 */
export class TieredCacheOriginError extends Schema.TaggedError<TieredCacheOriginError>()(
  "@miraicloud/effect-workers/TieredCacheOriginError",
  {
    key: Schema.String,
    status: Schema.Number,
  },
) {}

/** What to do when L2 answers non-`200` (the origin already ran inside `Cached`). */
export type L2FailureMode = "fail" | "fallthrough";

/** Which cache layer satisfied a `TieredCache` read. */
export type CacheTier = "l1" | "l2" | "origin";

/** Value returned by `TieredCache.get` / `TieredCache.getOrLoad`, tagged with its source tier. */
export interface TieredResult<V> {
  readonly value: V;
  readonly tier: CacheTier;
  /** Age in milliseconds (`0` for fresh origin loads; derived from `Clock` on L1 and `Age` header on L2). */
  readonly ageMs: number;
}

/** Counters reported by `TieredCache.stats()`. */
export interface TieredCacheStats {
  readonly l1Hits: number;
  readonly l2Hits: number;
  readonly originLoads: number;
  readonly decodeRecoveries: number;
  readonly l2Errors: number;
  /** Non-`200` answers from `Cached` surfaced as `TieredCacheOriginError` (no second origin load). */
  readonly l2OriginErrors: number;
  readonly l1: MemoryCacheStats | undefined;
}

/** Per-call options for `TieredCache.get` / `TieredCache.getOrLoad`. */
export interface TieredLoadOptions<V> {
  /** Override L1 TTL for this key. */
  readonly l1Ttl?: Duration.Input;
  /** Override L1 SWR grace window for this key. */
  readonly l1Swr?: Duration.Input;
  /** Return `false` to skip promoting this value into L1. */
  readonly cacheWhen?: (value: V) => boolean;
  /** Optional L2 `WorkersCache.get` options (query params, headers, version override). */
  readonly l2Options?: WorkersCacheGetOptions;
}

/** Configuration for `TieredCache.make` / `TieredCache.layer`. */
export interface TieredCacheOptions<V, L1Id = never> {
  /** Typed serializer/validator for bytes crossing L2 (and sizing values in L1). */
  readonly codec: Codec<V>;
  /** Explicit L1 store (optional — `TieredCache.layer` also auto-discovers `MemoryCache` from context). */
  readonly l1?: MemoryCacheStore<string, V> | MemoryCacheService<string, V>;
  /** Optional custom `MemoryCache.Tag` to resolve from context instead of the default `MemoryCache` tag. */
  readonly l1Tag?: MemoryCacheTag<L1Id, string, V>;
  /** Explicit L2 service (optional — `TieredCache.layer` also auto-discovers `WorkersCache` from context). */
  readonly l2?: WorkersCacheService;
  /** Map a cache key into an L2 path (defaults to `key.startsWith("/") ? key : "/" + key`). */
  readonly keyToPath?: (key: string) => string;
  /** Default L1 TTL applied when promoting values from L2 or origin into L1. */
  readonly l1Ttl?: Duration.Input;
  /** Default L1 SWR grace window applied when promoting values into L1. */
  readonly l1Swr?: Duration.Input;
  /** Default predicate controlling whether loaded values are promoted into L1. */
  readonly cacheWhen?: (value: V) => boolean;
  /**
   * When `true` (default), transient L2 transport errors degrade gracefully to `origin`
   * instead of failing the caller.
   */
  readonly degradeOnL2Error?: boolean;
  /**
   * When L2 answers non-`200` (its origin ran and failed or found nothing):
   * - `"fail"` (default): `getOrLoad` fails with `TieredCacheOriginError`; `origin` is NOT re-run.
   * - `"fallthrough"`: run `origin` locally anyway (double load; only for idempotent, cheap origins).
   */
  readonly l2Failure?: L2FailureMode;
}

/** Effectful composable L1 → L2 → Origin cache service. */
export interface TieredCacheService<V> {
  /** Read from L1 → L2 without calling an origin loader; returns `Option.none()` on miss or decode failure. */
  readonly get: (key: string, options?: TieredLoadOptions<V>) => Effect.Effect<Option.Option<TieredResult<V>>>;
  /**
   * Read from L1 → L2 → `origin`, automatically promoting hits from L2/origin into L1 and
   * recovering cleanly from corrupt/schema-drifted L2 entries.
   */
  readonly getOrLoad: <E, R>(
    key: string,
    origin: Effect.Effect<V, E, R>,
    options?: TieredLoadOptions<V>,
  ) => Effect.Effect<TieredResult<V>, E | TieredCacheOriginError, R>;
  /** Explicitly promote a value into L1 (no-op if no L1 is configured). */
  readonly setL1: (key: string, value: V, options?: Pick<TieredLoadOptions<V>, "l1Ttl" | "l1Swr">) => Effect.Effect<boolean>;
  /** Evict a key from L1 (no-op if no L1 is configured). */
  readonly invalidate: (key: string) => Effect.Effect<boolean>;
  /** Snapshot tiered counters and underlying L1 stats. */
  readonly stats: () => Effect.Effect<TieredCacheStats>;
}

/** Phantom nominal identifier for typed `TieredCache.Tag` services. */
export interface TieredCacheTagId<Id extends string, V> {
  readonly _tag: "@miraicloud/effect-workers/TieredCacheTag";
  readonly _id: Id;
  readonly _v?: V;
}

/** A typed `Context.Service` tag for a named `TieredCache`, with `.layer(options)`. */
export interface TieredCacheTag<Id, V> extends Context.Service<Id, TieredCacheService<V>> {
  readonly layer: <L1Id = never>(options: TieredCacheOptions<V, L1Id>) => Layer.Layer<Id>;
}

const defaultKeyToPath = (key: string): string => (key.startsWith("/") ? key : `/${key}`);

const parseAgeMs = (response: Response): number => {
  const raw = response.headers.get("age");
  if (!raw) return 0;
  const seconds = Number(raw);
  return Number.isFinite(seconds) && seconds >= 0 ? Math.floor(seconds * 1000) : 0;
};

/** Construct a `TieredCacheService<V>` directly from explicit options. */
const makeTiered = <V, L1Id = never>(options: TieredCacheOptions<V, L1Id>): TieredCacheService<V> => {
  const codec = options.codec;
  const l1 = options.l1;
  const l2 = options.l2;
  const keyToPath = options.keyToPath ?? defaultKeyToPath;
  const defaultL1Ttl = options.l1Ttl;
  const defaultL1Swr = options.l1Swr;
  const defaultCacheWhen = options.cacheWhen;
  const degradeOnL2Error = options.degradeOnL2Error ?? true;
  const l2Failure: L2FailureMode = options.l2Failure ?? "fail";

  let l1Hits = 0;
  let l2Hits = 0;
  let originLoads = 0;
  let decodeRecoveries = 0;
  let l2Errors = 0;
  let l2OriginErrors = 0;

  const promoteToL1 = (
    key: string,
    value: V,
    callOpts?: TieredLoadOptions<V>,
  ): Effect.Effect<boolean> => {
    if (l1 === undefined) return Effect.succeed(false);
    const pred = callOpts?.cacheWhen ?? defaultCacheWhen;
    if (pred !== undefined && !pred(value)) return Effect.succeed(false);
    const ttl = callOpts?.l1Ttl ?? defaultL1Ttl;
    const swr = callOpts?.l1Swr ?? defaultL1Swr;
    return l1.set(key, value, {
      ...(ttl !== undefined ? { ttl } : {}),
      ...(swr !== undefined ? { swr } : {}),
    });
  };

  type L2Outcome =
    | { readonly _tag: "Hit"; readonly result: TieredResult<V> }
    | { readonly _tag: "Miss" }
    | { readonly _tag: "OriginError"; readonly status: number };
  const miss: L2Outcome = { _tag: "Miss" };

  const readL2 = (
    key: string,
    callOpts?: TieredLoadOptions<V>,
  ): Effect.Effect<L2Outcome> => {
    if (l2 === undefined || l2.isPassthrough) {
      return Effect.succeed(miss);
    }
    return Effect.gen(function* () {
      const path = keyToPath(key);
      const fetched = yield* l2.get(path, callOpts?.l2Options).pipe(
        Effect.map(Option.some),
        Effect.catch(() => {
          l2Errors++;
          if (!degradeOnL2Error) {
            return Effect.die(new Error(`TieredCache: L2 lookup failed for "${key}"`));
          }
          return Effect.succeed(Option.none());
        }),
      );

      if (Option.isNone(fetched)) {
        return miss;
      }

      const { response, status, bypassed } = fetched.value;
      if (bypassed) {
        return miss;
      }
      if (response.status !== 200) {
        // The Cached entrypoint ran the origin and it did not yield a value: never load twice.
        yield* Effect.promise(() => response.body?.cancel() ?? Promise.resolve()).pipe(Effect.ignore);
        return { _tag: "OriginError", status: response.status } as const;
      }

      const bytes = yield* Effect.tryPromise({
        try: () => response.arrayBuffer().then((buf) => new Uint8Array(buf)),
        catch: () => undefined,
      }).pipe(
        Effect.map(Option.some),
        Effect.catch(() => {
          l2Errors++;
          return Effect.succeed(Option.none());
        }),
      );

      if (Option.isNone(bytes)) {
        return miss;
      }

      const decoded = yield* codec.decode(bytes.value).pipe(
        Effect.map(Option.some),
        Effect.catch(() =>
          Effect.gen(function* () {
            decodeRecoveries++;
            if (l1 !== undefined) {
              yield* l1.delete(key);
            }
            return Option.none();
          }),
        ),
      );

      if (Option.isNone(decoded)) {
        return miss;
      }

      const value = decoded.value;
      yield* promoteToL1(key, value, callOpts);

      const tier: CacheTier = status === "HIT" ? "l2" : "origin";
      if (tier === "l2") {
        l2Hits++;
      } else {
        originLoads++;
      }

      return {
        _tag: "Hit",
        result: {
          value,
          tier,
          ageMs: parseAgeMs(response),
        },
      } as const;
    });
  };

  const lookup = (
    key: string,
    callOpts?: TieredLoadOptions<V>,
  ): Effect.Effect<L2Outcome> =>
    Effect.gen(function* () {
      if (l1 !== undefined) {
        const entry = yield* l1.getWithMeta(key);
        if (Option.isSome(entry) && entry.value.fresh) {
          l1Hits++;
          return {
            _tag: "Hit",
            result: {
              value: entry.value.value,
              tier: "l1" as const,
              ageMs: entry.value.ageMs,
            },
          } as const;
        }
      }
      return yield* readL2(key, callOpts);
    });

  const get = (
    key: string,
    callOpts?: TieredLoadOptions<V>,
  ): Effect.Effect<Option.Option<TieredResult<V>>> =>
    Effect.map(lookup(key, callOpts), (outcome) =>
      outcome._tag === "Hit" ? Option.some(outcome.result) : Option.none());

  const getOrLoad = <E, R>(
    key: string,
    origin: Effect.Effect<V, E, R>,
    callOpts?: TieredLoadOptions<V>,
  ): Effect.Effect<TieredResult<V>, E | TieredCacheOriginError, R> =>
    Effect.gen(function* () {
      const outcome = yield* lookup(key, callOpts);
      if (outcome._tag === "Hit") {
        return outcome.result;
      }
      if (outcome._tag === "OriginError") {
        l2OriginErrors++;
        if (l2Failure === "fail") {
          return yield* new TieredCacheOriginError({ key, status: outcome.status });
        }
      }
      const value = yield* origin;
      originLoads++;
      yield* promoteToL1(key, value, callOpts);
      return {
        value,
        tier: "origin" as const,
        ageMs: 0,
      };
    });

  const setL1 = (
    key: string,
    value: V,
    setOpts?: Pick<TieredLoadOptions<V>, "l1Ttl" | "l1Swr">,
  ): Effect.Effect<boolean> => {
    if (l1 === undefined) return Effect.succeed(false);
    const ttl = setOpts?.l1Ttl ?? defaultL1Ttl;
    const swr = setOpts?.l1Swr ?? defaultL1Swr;
    return l1.set(key, value, {
      ...(ttl !== undefined ? { ttl } : {}),
      ...(swr !== undefined ? { swr } : {}),
    });
  };

  const invalidate = (key: string): Effect.Effect<boolean> =>
    l1 === undefined ? Effect.succeed(false) : l1.delete(key);

  const stats = (): Effect.Effect<TieredCacheStats> =>
    Effect.gen(function* () {
      const l1Stats = l1 !== undefined ? yield* l1.stats() : undefined;
      return {
        l1Hits,
        l2Hits,
        originLoads,
        decodeRecoveries,
        l2Errors,
        l2OriginErrors,
        l1: l1Stats,
      };
    });

  return {
    get,
    getOrLoad,
    setL1,
    invalidate,
    stats,
  };
};

const resolveFromContext = <V, L1Id = never>(
  options: TieredCacheOptions<V, L1Id>,
): Effect.Effect<TieredCacheService<V>> =>
  Effect.gen(function* () {
    const ctx = yield* Effect.context<never>();

    let l1 = options.l1;
    if (l1 === undefined) {
      if (options.l1Tag !== undefined) {
        const found = Context.getOption(ctx, options.l1Tag);
        if (Option.isSome(found)) {
          l1 = found.value;
        }
      } else {
        const found = Context.getOption(ctx, MemoryCache);
        if (Option.isSome(found)) {
          l1 = found.value as unknown as MemoryCacheService<string, V>;
        }
      }
    }

    let l2 = options.l2;
    if (l2 === undefined) {
      const found = Context.getOption(ctx, WorkersCache);
      if (Option.isSome(found)) {
        l2 = found.value;
      }
    }

    return makeTiered({
      ...options,
      ...(l1 !== undefined ? { l1 } : {}),
      ...(l2 !== undefined ? { l2 } : {}),
    });
  });

/**
 * Create a typed `Context.Service` tag for a named `TieredCache<V>`.
 *
 * ```ts
 * const BlockTiered = TieredCache.Tag<Block>("app/BlockTiered");
 * const Live = BlockTiered.layer({ codec: Codec.json(BlockSchema) }).pipe(
 *   Layer.provide(MemoryCache.layer(blockStore)),
 *   Layer.provide(WorkersCache.layer(env.CACHED)),
 * );
 * ```
 */
function makeTieredTag<V, const Id extends string = string>(
  id: Id,
): TieredCacheTag<TieredCacheTagId<Id, V>, V> {
  const Base = Context.Service<TieredCacheTagId<Id, V>, TieredCacheService<V>>(id);
  return Object.assign(Base, {
    layer: <L1Id = never>(options: TieredCacheOptions<V, L1Id>): Layer.Layer<TieredCacheTagId<Id, V>> =>
      Layer.effect(Base, resolveFromContext(options)),
  });
}

/**
 * Default composable `TieredCache` Effect Service (`Context.Service`).
 *
 * `TieredCache.layer({ codec, ... })` automatically discovers optional `MemoryCache` (L1)
 * and `WorkersCache` (L2) services provided via `Layer.provide(...)`.
 */
export class TieredCache extends Context.Service<TieredCache, TieredCacheService<unknown>>()(
  "@miraicloud/effect-workers/TieredCache",
) {
  static readonly make = makeTiered;
  static readonly Tag = makeTieredTag;

  /**
   * Build a `TieredCache` Layer that composes cleanly with optional `MemoryCache.layer(store)`
   * and/or optional `WorkersCache.layer(env.CACHED)` via `Layer.provide(...)`.
   */
  static readonly layer = <V, L1Id = never>(options: TieredCacheOptions<V, L1Id>): Layer.Layer<TieredCache> =>
    Layer.effect(
      TieredCache,
      Effect.map(resolveFromContext(options), (svc) => svc as unknown as TieredCacheService<unknown>),
    );
}
