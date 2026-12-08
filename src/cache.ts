// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * `@miraicloud/effect-workers/cache`: two-tier caching for Workers.
 *
 * - `MemoryCache`: byte-budgeted SIEVE isolate L1 (pure data only, `coalesce: "none"` default).
 * - `WorkersCache`: Cloudflare Tiered Workers Cache L2 through the `Cached` entrypoint.
 * - `TieredCache`: composable look-aside L1 → L2 → origin.
 * - `Codec`: typed bytes for L2 (`bytes`, `text`, `json(schema)`).
 * - `Cache.resource`: the pull-through declaration tying it together (see below).
 */

import { Clock, Duration, Effect, Exit, Option, Schema } from "effect";
import { Codec, type CodecError } from "./cache/codec.ts";
import { MemoryCache, type MemoryCacheStats, type MemoryCacheStore } from "./cache/memory.ts";
import type { CacheTier } from "./cache/tiered.ts";
import { formatCacheControl, WorkersCache, type WorkersCacheService, type WorkersFetcher } from "./cache/workers.ts";
import { CurrentExecutionContext, RawEnv } from "./runtime/engine.ts";
import { CacheResourceId, type CacheResourceHooks, type CacheResourceLike } from "./runtime/protocol.ts";
import { type MemoryBudgetService, ServerTiming, WaitUntil } from "./runtime/services.ts";

export * from "./cache/codec.ts";
export * from "./cache/memory.ts";
export * from "./cache/tiered.ts";
export * from "./cache/workers.ts";

/** Header naming the declared error carried by a non-`200` `Cached` answer. */
export const ERROR_HEADER = "x-effect-workers-error";
/** Header marking that the answer was produced by a `Cache.resource` origin (`load` ran). */
export const ORIGIN_HEADER = "x-effect-workers-origin";

/**
 * The `Cached` entrypoint ran `load` and it failed with an undeclared error or a defect.
 * Raised instead of running `load` a second time in the caller.
 */
export class CacheOriginError extends Schema.TaggedError<CacheOriginError>()(
  "@miraicloud/effect-workers/CacheOriginError",
  {
    resource: Schema.String,
    key: Schema.String,
    status: Schema.Number,
  },
) {}

/** A declared domain error that `Cached` returns as a `no-store` status and the caller re-raises. */
export interface ErrorDeclaration {
  readonly schema: Schema.Codec<any, any, never, never>;
  /** Non-`200` status used on the wire (e.g. `404`). */
  readonly status: number;
}

/** L1 options for `Cache.resource`. */
export interface ResourceL1Options {
  /** Bytes reserved for this resource (from the isolate `MemoryBudget` under `Worker.make`). */
  readonly maxBytes: number;
  readonly maxEntries?: number;
  readonly ttl?: Duration.Input;
  /** Serve stale for this long after `ttl`, refreshing in `WaitUntil`. */
  readonly swr?: Duration.Input;
}

/** L2 (Tiered Workers Cache) options for `Cache.resource`. */
export interface ResourceL2Options {
  /** Shared cache TTL (`s-maxage`). */
  readonly ttl: Duration.Input;
  /** `stale-while-revalidate` window at the edge. */
  readonly swr?: Duration.Input;
}

/** Options for `Cache.resource`. */
export interface ResourceOptions<A, I, E, R> {
  /** Schema of the cached value (L2 bytes are JSON through `Codec.json(schema)`). */
  readonly schema: Schema.Codec<A, I, never, never>;
  /** Domain errors that round-trip through `Cached` as typed failures, keyed by `_tag`. */
  readonly errors?: Readonly<Record<string, ErrorDeclaration>>;
  /** Isolate L1. Omit or `false` to disable. */
  readonly l1?: ResourceL1Options | false;
  /** Tiered Workers Cache L2. Omit or `false` to disable (load runs locally on L1 miss). */
  readonly l2?: ResourceL2Options | false;
  /** Cache namespace version: bump to invalidate everything (`/c/<version>/<name>/<key>`). */
  readonly version?: string;
  /** The origin: runs inside `Cached` on an L2 miss, with the invocation's own `Env`. */
  readonly load: (key: string) => Effect.Effect<A, E, R>;
}

/** A value read through a `Cache.resource`. */
export interface ResourceResult<A> {
  readonly value: A;
  readonly tier: CacheTier;
  /** Milliseconds since the value was produced by the origin (best effort). */
  readonly ageMs: number;
  /** `true` when served from L1 within the `swr` window (a refresh was scheduled). */
  readonly stale: boolean;
}

/** Counters for one `Cache.resource`. */
export interface ResourceStats {
  readonly l1Hits: number;
  readonly l2Hits: number;
  readonly originLoads: number;
  readonly localLoads: number;
  readonly typedErrors: number;
  readonly originErrors: number;
  readonly l2TransportErrors: number;
  readonly l1: MemoryCacheStats | undefined;
}

/** A pull-through cached resource. Pass it to `Worker.make({ caches: [...] })`. */
export interface CacheResource<A, E, R> extends CacheResourceLike<R> {
  readonly name: string;
  readonly version: string;
  /** L1 → L2 (`Cached` runs `load` on miss) → local `load` only when no L2 is reachable. */
  readonly get: (key: string) => Effect.Effect<ResourceResult<A>, E | CacheOriginError, R>;
  /** Drop a key from this isolate's L1. */
  readonly invalidate: (key: string) => Effect.Effect<boolean>;
  /** Logical L2 path for a key (`/<name>/<key>`); the wire URL is `/c/<version>/<name>/<key>`. */
  readonly path: (key: string) => string;
  readonly stats: () => ResourceStats;
}

const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

const tagOf = (u: unknown): string | undefined =>
  typeof u === "object" && u !== null && typeof (u as { readonly _tag?: unknown })._tag === "string"
    ? (u as { readonly _tag: string })._tag
    : undefined;

const readBytes = (response: Response): Effect.Effect<Uint8Array, unknown> =>
  Effect.tryPromise(() => response.arrayBuffer().then((b) => new Uint8Array(b)));

const isFetcher = (u: unknown): u is WorkersFetcher =>
  (typeof u === "object" || typeof u === "function") && u !== null &&
  typeof (u as { readonly fetch?: unknown }).fetch === "function";

/**
 * Find the L2 for this invocation: an explicit `WorkersCache` service (tests, custom wiring),
 * else `ctx.exports.Cached({ props: {} })` (props normalised so caller props never fragment
 * cache keys), else `ctx.exports.Cached`, else the `env.CACHED` self-binding.
 */
const resolveL2 = (version: string): Effect.Effect<WorkersCacheService | undefined> =>
  Effect.gen(function* () {
    const explicit = yield* Effect.serviceOption(WorkersCache);
    if (Option.isSome(explicit)) return explicit.value;
    const ctx = yield* Effect.service(CurrentExecutionContext);
    const exportsCached = (ctx?.exports as { readonly Cached?: unknown } | undefined)?.Cached;
    let fetcher: WorkersFetcher | undefined;
    if (typeof exportsCached === "function") {
      const specialised = (exportsCached as (options: { props: object }) => unknown)({ props: {} });
      if (isFetcher(specialised)) fetcher = specialised;
    }
    if (fetcher === undefined && isFetcher(exportsCached)) fetcher = exportsCached;
    if (fetcher === undefined) {
      const raw = (yield* Effect.service(RawEnv)) as { readonly CACHED?: unknown };
      if (isFetcher(raw.CACHED)) fetcher = raw.CACHED;
    }
    return fetcher === undefined ? undefined : WorkersCache.make(fetcher, { version });
  });

/**
 * Declare a pull-through cached resource once: its L1 store, its L2 route
 * (`/c/<version>/<name>/:key` on `app.Cached`), its typed domain errors and its `load`.
 *
 * ```ts
 * const Products = Cache.resource("products", {
 *   schema: Product,
 *   errors: { NotFound: { schema: NotFound, status: 404 } },
 *   l1: { maxBytes: 8 * 1024 * 1024, ttl: "30 seconds", swr: "5 minutes" },
 *   l2: { ttl: "5 minutes" },
 *   load: (id) => findProduct(id), // Effect<Product, NotFound, Env>
 * })
 * const app = Worker.make({ env: Env, caches: [Products], fetch })
 * export const Cached = app.Cached
 * ```
 *
 * A declared error (e.g. `NotFound`) crosses `Cached` as `404` + `no-store` and is re-raised,
 * typed, in the caller, without running `load` again. An undeclared failure surfaces as
 * `CacheOriginError`; only an unreachable L2 makes the caller run `load` itself.
 */
export const resource = <A, I, E, R>(name: string, options: ResourceOptions<A, I, E, R>): CacheResource<A, E, R> => {
  if (!NAME.test(name)) throw new RangeError(`Cache.resource: invalid name "${name}"`);
  const version = options.version ?? "v1";
  const codec = Codec.json(options.schema);
  const errors = options.errors ?? {};
  for (const [tag, decl] of Object.entries(errors)) {
    if (decl.status < 300 || decl.status > 599) {
      throw new RangeError(`Cache.resource("${name}"): error "${tag}" needs a 3xx-5xx status`);
    }
  }
  const errorCodecs = new Map(Object.entries(errors).map(([tag, decl]) => [tag, Codec.json(decl.schema)]));
  const l1Options = options.l1 === false ? undefined : options.l1;
  const l2Options = options.l2 === false ? undefined : options.l2;
  const cacheControl = l2Options === undefined
    ? "no-store"
    : formatCacheControl({
      sMaxAge: l2Options.ttl,
      ...(l2Options.swr !== undefined ? { staleWhileRevalidate: l2Options.swr } : {}),
    });

  let store: MemoryCacheStore<string, A> | undefined;
  const storeOptions = l1Options === undefined ? undefined : {
    sizeOf: codec.sizeOf,
    ...(l1Options.maxEntries !== undefined ? { maxEntries: l1Options.maxEntries } : {}),
    ...(l1Options.ttl !== undefined ? { ttl: l1Options.ttl } : {}),
    ...(l1Options.swr !== undefined ? { swr: l1Options.swr } : {}),
  };
  const l1 = (): MemoryCacheStore<string, A> | undefined => {
    if (store === undefined && l1Options !== undefined && storeOptions !== undefined) {
      store = MemoryCache.make<string, A>({ ...storeOptions, name: `${name}@${version}`, maxBytes: l1Options.maxBytes });
    }
    return store;
  };

  const counters = {
    l1Hits: 0,
    l2Hits: 0,
    originLoads: 0,
    localLoads: 0,
    typedErrors: 0,
    originErrors: 0,
    l2TransportErrors: 0,
  };

  const path = (key: string): string => `/${name}/${encodeURIComponent(key)}`;

  const promote = (key: string, value: A): Effect.Effect<void> => {
    const s = l1();
    return s === undefined ? Effect.void : Effect.asVoid(s.set(key, value));
  };

  const loadLocally = (key: string): Effect.Effect<ResourceResult<A>, E, R> =>
    Effect.gen(function* () {
      const value = yield* options.load(key);
      counters.localLoads++;
      yield* promote(key, value);
      return { value, tier: "origin", ageMs: 0, stale: false } satisfies ResourceResult<A>;
    });

  /** Below L1: L2 (`Cached` runs `load`), or a local `load` when no L2 is reachable. */
  const fetchBelowL1 = (key: string): Effect.Effect<ResourceResult<A>, E | CacheOriginError, R> =>
    Effect.gen(function* () {
      const l2 = l2Options === undefined ? undefined : yield* resolveL2(version);
      if (l2 === undefined) return yield* loadLocally(key);
      const fetched = yield* Effect.exit(l2.get(path(key), { version }));
      if (Exit.isFailure(fetched)) {
        // Transport failure: `load` never ran, so running it here is the first and only load.
        counters.l2TransportErrors++;
        return yield* loadLocally(key);
      }
      const { response, status } = fetched.value;
      if (response.status === 200) {
        const decoded = yield* Effect.exit(Effect.flatMap(readBytes(response), codec.decode));
        if (Exit.isFailure(decoded)) {
          // Unreadable or schema-drifted entry (bump `version` to avoid this): recover locally.
          return yield* loadLocally(key);
        }
        const value = decoded.value;
        yield* promote(key, value);
        const tier: CacheTier = status === "HIT" ? "l2" : "origin";
        if (tier === "l2") counters.l2Hits++;
        else counters.originLoads++;
        const age = Number(response.headers.get("age") ?? "0");
        return { value, tier, ageMs: Number.isFinite(age) ? age * 1000 : 0, stale: false } satisfies ResourceResult<A>;
      }
      const tag = response.headers.get(ERROR_HEADER);
      const errorCodec = tag === null ? undefined : errorCodecs.get(tag);
      if (errorCodec !== undefined && tag !== null && errors[tag]?.status === response.status) {
        const error = yield* Effect.exit(Effect.flatMap(readBytes(response), errorCodec.decode));
        if (Exit.isSuccess(error)) {
          counters.typedErrors++;
          return yield* Effect.fail(error.value as E);
        }
      } else {
        yield* Effect.promise(() => response.body?.cancel() ?? Promise.resolve()).pipe(Effect.ignore);
      }
      counters.originErrors++;
      return yield* new CacheOriginError({ resource: name, key, status: response.status });
    });

  const get = (key: string): Effect.Effect<ResourceResult<A>, E | CacheOriginError, R> =>
    Effect.gen(function* () {
      const start = yield* Clock.currentTimeMillis;
      const s = l1();
      let result: ResourceResult<A> | undefined;
      if (s !== undefined) {
        const entry = yield* s.getWithMeta(key);
        if (Option.isSome(entry)) {
          counters.l1Hits++;
          if (!entry.value.fresh) {
            const waitUntil = yield* Effect.serviceOption(WaitUntil);
            if (Option.isSome(waitUntil)) {
              yield* waitUntil.value.fork(fetchBelowL1(key));
            }
          }
          result = { value: entry.value.value, tier: "l1", ageMs: entry.value.ageMs, stale: !entry.value.fresh };
        }
      }
      if (result === undefined) result = yield* fetchBelowL1(key);
      const end = yield* Clock.currentTimeMillis;
      yield* ServerTiming.record("cache", end - start, `${name} ${result.tier}${result.stale ? " stale" : ""}`);
      return result;
    });

  const serve = (key: string, _request: Request): Effect.Effect<Response, never, R> =>
    Effect.gen(function* () {
      const exit = yield* Effect.exit(options.load(key));
      const headers: Record<string, string> = { [ORIGIN_HEADER]: "1" };
      if (Exit.isSuccess(exit)) {
        const bytes = yield* Effect.exit(codec.encode(exit.value));
        if (Exit.isSuccess(bytes)) {
          return new Response(bytes.value.slice(), {
            status: 200,
            headers: { ...headers, "content-type": codec.contentType, "cache-control": cacheControl },
          });
        }
        yield* Effect.logError(`Cache.resource("${name}"): value failed to encode`, bytes.cause);
      } else {
        const failure = exit.cause.reasons.find((r) => r._tag === "Fail");
        const error = failure?._tag === "Fail" ? failure.error : undefined;
        const tag = tagOf(error);
        const decl = tag === undefined ? undefined : errors[tag];
        const errorCodec = tag === undefined ? undefined : errorCodecs.get(tag);
        if (decl !== undefined && errorCodec !== undefined && tag !== undefined) {
          const encoded = yield* Effect.exit(errorCodec.encode(error));
          if (Exit.isSuccess(encoded)) {
            return new Response(encoded.value.slice(), {
              status: decl.status,
              headers: {
                ...headers,
                [ERROR_HEADER]: tag,
                "content-type": "application/json; charset=utf-8",
                "cache-control": "no-store",
              },
            });
          }
        }
        yield* Effect.logError(`Cache.resource("${name}"): load failed`, exit.cause);
      }
      return new Response("Origin failed", {
        status: 500,
        headers: { ...headers, "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" },
      });
    });

  const hooks: CacheResourceHooks<R> = {
    name,
    version,
    register: (budget: MemoryBudgetService) => {
      if (l1Options === undefined || storeOptions === undefined || store !== undefined) return;
      store = budget.caches.create<string, A>(`${name}@${version}`, { ...storeOptions, maxBytes: l1Options.maxBytes });
    },
    serve,
  };

  return {
    [CacheResourceId]: hooks,
    name,
    version,
    get,
    path,
    invalidate: (key) => {
      const s = l1();
      return s === undefined ? Effect.succeed(false) : s.delete(key);
    },
    stats: () => ({ ...counters, l1: store?.statsSync() }),
  };
};

/** Type of the value a resource yields. */
export type ResourceValue<T> = T extends CacheResource<infer A, any, any> ? A : never;

/** Pull-through cache declarations. */
export const Cache = {
  resource,
} as const;

export type { CodecError };
