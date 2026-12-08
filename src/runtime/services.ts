// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * Per-invocation and per-isolate services provided by `Worker.make`.
 */

import {
  Cause,
  Clock,
  Context,
  Duration,
  Effect,
  Logger,
  Option,
  References,
  type Scope,
} from "effect";
import { MemoryCache, type MemoryCacheBudget } from "../cache/memory.ts";
import { BudgetExceeded, CachePurgeError } from "./errors.ts";
import { Invocation } from "./invocation.ts";
import { scheduler } from "./scheduler.ts";

/** Options accepted by Cloudflare Workers Caching `ctx.cache.purge(...)` and `ctx.cache.invalidate(...)`. */
export interface CachePurgeOptions {
  /** Purge or invalidate cached entries matching any of these `Cache-Tag` values. */
  readonly tags?: ReadonlyArray<string> | undefined;
  /** Purge or invalidate cached entries whose URL pathname starts with any of these prefixes (paths only). */
  readonly pathPrefixes?: ReadonlyArray<string> | undefined;
  /** Purge or invalidate all entries scoped to the calling Worker entrypoint (mutually exclusive with `tags` / `pathPrefixes`). */
  readonly purgeEverything?: boolean | undefined;
}

/** Minimal `ctx.cache` (`WorkersCache` purge/invalidate API) shape on `ExecutionContext`. */
export interface CacheContextLike {
  purge(options: CachePurgeOptions): Promise<unknown>;
  invalidate(options: CachePurgeOptions): Promise<unknown>;
}

/** Minimal `ExecutionContext` shape (no `@cloudflare/workers-types` dependency). */
export interface ExecutionContextLike {
  waitUntil(promise: Promise<unknown>): void;
  passThroughOnException?(): void;
  readonly props?: unknown;
  readonly exports?: unknown;
  readonly cache?: CacheContextLike | undefined;
}

// -----------------------------------------------------------------------------
// CacheContext (`ctx.cache`)
// -----------------------------------------------------------------------------

/** Per-invocation Cloudflare Workers Caching (`ctx.cache`) purge/invalidate service. */
export interface CacheContextService {
  /** `true` when `ctx.cache` is available in this invocation. */
  readonly available: boolean;
  /** Hard-delete matching cached responses via `ctx.cache.purge(options)`. */
  readonly purge: (options: CachePurgeOptions) => Effect.Effect<void, CachePurgeError>;
  /** Soft-invalidate matching cached responses (mark stale for revalidation) via `ctx.cache.invalidate(options)`. */
  readonly invalidate: (options: CachePurgeOptions) => Effect.Effect<void, CachePurgeError>;
}

/** `ctx.cache` (`purge` / `invalidate`) as a first-class Effect invocation service. */
export class CacheContext extends Context.Service<CacheContext, CacheContextService>()(
  "@miraicloud/effect-workers/CacheContext",
) {
  /** Hard-purge cached entries via the current invocation's `ctx.cache`. */
  static readonly purge = (options: CachePurgeOptions): Effect.Effect<void, CachePurgeError, CacheContext> =>
    Effect.flatMap(Effect.service(CacheContext), (c) => c.purge(options));

  /** Soft-invalidate cached entries via the current invocation's `ctx.cache`. */
  static readonly invalidate = (options: CachePurgeOptions): Effect.Effect<void, CachePurgeError, CacheContext> =>
    Effect.flatMap(Effect.service(CacheContext), (c) => c.invalidate(options));

  /** `true` when `ctx.cache` is available in the current invocation. */
  static readonly available: Effect.Effect<boolean, never, CacheContext> =
    Effect.map(Effect.service(CacheContext), (c) => c.available);
}

/** Build the `CacheContext` service for one invocation from `ctx?.cache`. */
export const makeCacheContext = (ctx: ExecutionContextLike | undefined): CacheContextService => {
  const cache = ctx?.cache;
  const run = (
    operation: "purge" | "invalidate",
    options: CachePurgeOptions,
  ): Effect.Effect<void, CachePurgeError> =>
    Effect.suspend(() => {
      const fn = cache?.[operation];
      if (cache === undefined || typeof fn !== "function") {
        return Effect.fail(
          new CachePurgeError({
            operation,
            reason: "Unavailable",
            message: `ctx.cache.${operation}() is not available in this invocation`,
          }),
        );
      }
      if (
        options.purgeEverything === true &&
        ((options.tags !== undefined && options.tags.length > 0) ||
          (options.pathPrefixes !== undefined && options.pathPrefixes.length > 0))
      ) {
        return Effect.fail(
          new CachePurgeError({
            operation,
            reason: "InvalidOptions",
            message: "purgeEverything cannot be combined with tags or pathPrefixes",
          }),
        );
      }
      return Effect.tryPromise({
        try: () => Promise.resolve(fn.call(cache, options)).then(() => undefined),
        catch: (err) =>
          new CachePurgeError({
            operation,
            reason: "RuntimeError",
            message: err instanceof Error ? err.message : String(err),
          }),
      });
    });

  return {
    available: cache !== undefined && typeof cache.purge === "function" && typeof cache.invalidate === "function",
    purge: (options) => run("purge", options),
    invalidate: (options) => run("invalidate", options),
  };
};

// -----------------------------------------------------------------------------
// WaitUntil
// -----------------------------------------------------------------------------

/** Background work that must finish after the response, bounded by a timeout. */
export interface WaitUntilService {
  /**
   * Fork `effect` into `ctx.waitUntil`. It gets its own scope, is interrupted after the
   * configured timeout, and its failures/defects are logged instead of crashing anything.
   */
  readonly fork: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<void, never, Exclude<R, Scope.Scope>>;
  /** Number of forked tasks still running. */
  readonly pending: () => number;
}

/** `ctx.waitUntil` as an Effect service. */
export class WaitUntil extends Context.Service<WaitUntil, WaitUntilService>()("@miraicloud/effect-workers/WaitUntil") {
  /** Fork `effect` into `ctx.waitUntil` of the current invocation. */
  static readonly fork = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<void, never, Exclude<R, Scope.Scope> | WaitUntil> =>
    Effect.flatMap(Effect.service(WaitUntil), (w) => w.fork(effect));

  /**
   * Bridge `WaitUntil` into a synchronous `(promise: Promise<unknown>) => void` callback bound to
   * the current invocation context (useful when calling Promise-based helpers from Effect).
   */
  static readonly toCallback: Effect.Effect<(promise: Promise<unknown>) => void, never, WaitUntil> =
    Effect.flatMap(Effect.service(WaitUntil), (waitUntil) =>
      Effect.withFiber((fiber) =>
        Effect.succeed((promise: Promise<unknown>) => {
          Effect.runSyncWith(fiber.context)(waitUntil.fork(Effect.promise(() => promise)));
        }),
      ),
    );
}

/** Build the `WaitUntil` service for one invocation (allocates nothing until first `fork`). */
export const makeWaitUntil = (
  ctx: ExecutionContextLike | undefined,
  timeout: Duration.Duration,
): WaitUntilService => {
  let pending = 0;
  return {
    pending: () => pending,
    fork: <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.withFiber<void, never, any>((parent) => {
        const task = Effect.scoped(effect).pipe(
          Effect.timeout(timeout),
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.void
              : Effect.logError("waitUntil task failed", cause)
          ),
        );
        pending++;
        const fiber = Effect.runForkWith(parent.context)(task as Effect.Effect<unknown>, { scheduler });
        const done = new Promise<void>((resolve) => {
          fiber.addObserver(() => {
            pending--;
            resolve();
          });
        });
        if (typeof ctx?.waitUntil === "function") {
          ctx.waitUntil(done);
        }
        return Effect.void;
      }),
  };
};

// -----------------------------------------------------------------------------
// Budget
// -----------------------------------------------------------------------------

/** Wall-clock deadline and subrequest counter for one invocation. */
export interface BudgetService {
  /** Epoch milliseconds after which new work should not start. */
  readonly deadline: Option.Option<number>;
  /** Maximum subrequests this invocation may issue. */
  readonly maxSubrequests: number;
  /** Subrequests used so far. */
  readonly used: () => number;
  /** Reserve `count` subrequests (default 1), failing once the limit is crossed. */
  readonly subrequest: (count?: number) => Effect.Effect<void, BudgetExceeded>;
  /** Milliseconds left before the deadline (`none` when there is no deadline). */
  readonly remainingMillis: Effect.Effect<Option.Option<number>>;
  /** Fail with `BudgetExceeded` if the deadline has passed. */
  readonly checkDeadline: Effect.Effect<void, BudgetExceeded>;
}

/** Per-invocation wall-clock and subrequest budget. */
export class Budget extends Context.Service<Budget, BudgetService>()("@miraicloud/effect-workers/Budget") {}

/** Build the `Budget` service for one invocation. */
export const makeBudget = (deadline: Option.Option<number>, maxSubrequests: number, wallClockMs: number): BudgetService => {
  let used = 0;
  const remainingMillis = Effect.map(
    Clock.currentTimeMillis,
    (now) => Option.map(deadline, (d) => Math.max(0, d - now)),
  );
  return {
    deadline,
    maxSubrequests,
    used: () => used,
    subrequest: (count = 1) =>
      Effect.suspend(() => {
        if (used + count > maxSubrequests) {
          return Effect.fail(new BudgetExceeded({ resource: "subrequests", limit: maxSubrequests }));
        }
        used += count;
        return Effect.void;
      }),
    remainingMillis,
    checkDeadline: Effect.flatMap(remainingMillis, (left) =>
      Option.isSome(left) && left.value <= 0
        ? Effect.fail(new BudgetExceeded({ resource: "wall-clock", limit: wallClockMs }))
        : Effect.void),
  };
};

// -----------------------------------------------------------------------------
// MemoryBudget
// -----------------------------------------------------------------------------

/** Snapshot of the isolate memory budget. */
export interface MemoryBudgetStats {
  readonly totalBytes: number;
  /** Bytes reserved by L1 caches (`Cache.resource`, `MemoryBudget.caches.create`). */
  readonly cacheBytes: number;
  /** Bytes currently admitted to in-flight work. */
  readonly inFlightBytes: number;
  readonly admitted: number;
  readonly rejected: number;
  /** Holds released by the time-boxed backstop because their scope never closed. */
  readonly backstopReleases: number;
}

/** Isolate-wide byte budget shared by in-flight work and L1 caches. */
export interface MemoryBudgetService {
  readonly totalBytes: number;
  /**
   * Admit `bytes` of in-flight work if they fit right now; never queues. The hold is released
   * when the current scope closes, or by the backstop after `maxHold` if it never does.
   */
  readonly tryAdmit: (bytes: number) => Effect.Effect<boolean, never, Scope.Scope>;
  /** L1 cache allocator; its reservations shrink what `tryAdmit` can hand out. */
  readonly caches: MemoryCacheBudget;
  readonly stats: () => MemoryBudgetStats;
}

/** Options for `MemoryBudget.make`. */
export interface MemoryBudgetOptions {
  /** Total isolate bytes to manage. Default 64 MiB (half the 128 MiB isolate limit). */
  readonly totalBytes?: number;
  /** Backstop: a hold older than this is released even if its scope never closed. Default 60 s. */
  readonly maxHold?: Duration.Input;
}

interface Hold {
  readonly bytes: number;
  readonly at: number;
  released: boolean;
}

const makeMemoryBudget = (options: MemoryBudgetOptions = {}): MemoryBudgetService => {
  const totalBytes = options.totalBytes ?? 64 * 1024 * 1024;
  const maxHoldMs = Duration.toMillis(Duration.fromInputUnsafe(options.maxHold ?? "60 seconds"));
  const caches = MemoryCache.budget(totalBytes);
  const holds = new Set<Hold>();
  let inFlight = 0;
  let admitted = 0;
  let rejected = 0;
  let backstopReleases = 0;

  const release = (hold: Hold): void => {
    if (hold.released) return;
    hold.released = true;
    holds.delete(hold);
    inFlight -= hold.bytes;
  };

  return {
    totalBytes,
    caches,
    stats: () => ({
      totalBytes,
      cacheBytes: caches.allocatedBytes(),
      inFlightBytes: inFlight,
      admitted,
      rejected,
      backstopReleases,
    }),
    tryAdmit: (bytes) =>
      Effect.flatMap(Clock.currentTimeMillis, (now) => {
        for (const hold of holds) {
          if (now - hold.at >= maxHoldMs) {
            release(hold);
            backstopReleases++;
          }
        }
        if (bytes <= 0) return Effect.succeed(true);
        if (inFlight + bytes > totalBytes - caches.allocatedBytes()) {
          rejected++;
          return Effect.succeed(false);
        }
        const hold: Hold = { bytes, at: now, released: false };
        holds.add(hold);
        inFlight += bytes;
        admitted++;
        return Effect.as(Effect.addFinalizer(() => Effect.sync(() => release(hold))), true);
      }),
  };
};

/** Isolate-wide, strictly non-queuing memory admission (`tryAdmit`) plus L1 cache budget. */
export class MemoryBudget extends Context.Service<MemoryBudget, MemoryBudgetService>()(
  "@miraicloud/effect-workers/MemoryBudget",
) {
  static readonly make = makeMemoryBudget;
  /** Admit `bytes` against the isolate budget for the current scope. */
  static readonly tryAdmit = (bytes: number): Effect.Effect<boolean, never, MemoryBudget | Scope.Scope> =>
    Effect.flatMap(Effect.service(MemoryBudget), (m) => m.tryAdmit(bytes));
}

// -----------------------------------------------------------------------------
// Colo
// -----------------------------------------------------------------------------

/** The Cloudflare colo (`request.cf.colo`) serving this invocation, when known. */
export class Colo extends Context.Service<Colo, Option.Option<string>>()("@miraicloud/effect-workers/Colo") {}

/** Read the colo of a request without any subrequest. */
export const coloOf = (request: Request | undefined): Option.Option<string> =>
  Option.fromNullishOr((request as { readonly cf?: { readonly colo?: string } } | undefined)?.cf?.colo);

// -----------------------------------------------------------------------------
// ServerTiming
// -----------------------------------------------------------------------------

/** One `Server-Timing` metric. */
export interface ServerTimingEntry {
  readonly name: string;
  readonly dur?: number | undefined;
  readonly desc?: string | undefined;
}

/** Per-invocation `Server-Timing` collector. */
export interface ServerTimingService {
  readonly record: (entry: ServerTimingEntry) => void;
  readonly entries: () => ReadonlyArray<ServerTimingEntry>;
  /** Formatted header value, or `undefined` when nothing was recorded. */
  readonly header: () => string | undefined;
}

const tokenize = (name: string): string => name.replace(/[^!#$%&'*+\-.^_`|~0-9A-Za-z]/g, "_") || "_";

const formatEntry = (e: ServerTimingEntry): string => {
  let out = tokenize(e.name);
  if (e.dur !== undefined) out += `;dur=${Math.round(e.dur * 100) / 100}`;
  if (e.desc !== undefined) out += `;desc="${e.desc.replace(/["\\]/g, "")}"`;
  return out;
};

/** Build a `ServerTiming` collector for one invocation. */
export const makeServerTiming = (): ServerTimingService => {
  const list: ServerTimingEntry[] = [];
  return {
    record: (entry) => {
      list.push(entry);
    },
    entries: () => list,
    header: () => (list.length === 0 ? undefined : list.map(formatEntry).join(", ")),
  };
};

/** `Server-Timing` metrics for the current invocation (no-ops outside one). */
export class ServerTiming extends Context.Service<ServerTiming, ServerTimingService>()(
  "@miraicloud/effect-workers/ServerTiming",
) {
  /** Format an array of `ServerTimingEntry` items into an RFC 7230 `Server-Timing` header value. */
  static readonly format = (entries: ReadonlyArray<ServerTimingEntry>): string =>
    entries.map(formatEntry).join(", ");

  /** Parse an upstream RFC 7230 `Server-Timing` header value (`name;dur=1.2;desc="x"`) into entries. */
  static readonly parse = (value: string | null | undefined): Array<ServerTimingEntry> => {
    if (value === null || value === undefined || value.trim().length === 0) return [];
    const out: Array<ServerTimingEntry> = [];
    for (const raw of value.split(/,(?=(?:[^"]*"[^"]*")*[^"]*$)/)) {
      const part = raw.trim();
      if (part.length === 0) continue;
      const [rawName, ...params] = part.split(";").map((s) => s.trim());
      if (!rawName) continue;
      let dur: number | undefined;
      let desc: string | undefined;
      for (const param of params) {
        if (param.startsWith("dur=")) {
          const parsed = Number(param.slice(4));
          if (!Number.isNaN(parsed)) dur = parsed;
        } else if (param.startsWith("desc=")) {
          desc = param.slice(5).replace(/^"|"$/g, "");
        }
      }
      out.push({
        name: rawName,
        ...(dur !== undefined ? { dur } : {}),
        ...(desc !== undefined ? { desc } : {}),
      });
    }
    return out;
  };

  /** Merge multiple `Server-Timing` header values (e.g. upstream + local), ignoring empty/nullish entries. */
  static readonly merge = (...headers: ReadonlyArray<string | null | undefined>): string | undefined => {
    const parts: string[] = [];
    for (const h of headers) {
      if (typeof h === "string") {
        const trimmed = h.trim();
        if (trimmed.length > 0) parts.push(trimmed);
      }
    }
    return parts.length === 0 ? undefined : parts.join(", ");
  };

  /** Append `entries` onto a `Headers` instance's `server-timing` header (preserving any existing upstream value). */
  static readonly append = (headers: Headers, entries: ReadonlyArray<ServerTimingEntry>): Headers => {
    if (entries.length === 0) return headers;
    const merged = ServerTiming.merge(headers.get("server-timing"), ServerTiming.format(entries));
    if (merged !== undefined) headers.set("server-timing", merged);
    return headers;
  };

  /** Clone `response` headers with `entries` appended to `server-timing` (no-op when `entries` is empty). */
  static readonly withResponse = (response: Response, entries: ReadonlyArray<ServerTimingEntry>): Response => {
    if (entries.length === 0) return response;
    const headers = ServerTiming.append(new Headers(response.headers), entries);
    return new Response(response.body, {
      status: response.status,
      statusText: response.statusText,
      headers,
    });
  };

  /** Record a metric. Does nothing when no collector is installed. */
  static readonly record = (name: string, dur?: number, desc?: string): Effect.Effect<void> =>
    Effect.map(Effect.serviceOption(ServerTiming), (st) => {
      if (Option.isSome(st)) {
        st.value.record({ name, ...(dur !== undefined ? { dur } : {}), ...(desc !== undefined ? { desc } : {}) });
      }
    });

  /** Run `effect` and return `[value, elapsedMs]` using Effect `Clock`. */
  static readonly timed = <A, E, R>(
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<readonly [A, number], E, R> =>
    Effect.map(Effect.timed(effect), ([d, a]) => [a, Duration.toMillis(d)] as const);

  /** Time `effect` (with `Clock`) and record it under `name`. */
  static readonly measure =
    (name: string, desc?: string) => <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
      Effect.flatMap(Clock.currentTimeMillis, (start) =>
        Effect.onExit(effect, () =>
          Effect.flatMap(Clock.currentTimeMillis, (end) => ServerTiming.record(name, end - start, desc))));
}

// -----------------------------------------------------------------------------
// WorkersLogger
// -----------------------------------------------------------------------------

/** A structured log record as emitted by `WorkersLogger`. */
export interface WorkersLogRecord {
  readonly level: string;
  readonly message: unknown;
  readonly timestamp: string;
  readonly invocation?: { readonly id: number; readonly kind: string };
  readonly ray?: string;
  readonly colo?: string;
  readonly annotations?: Record<string, unknown>;
  readonly cause?: string;
}

/** Turn one Effect log call into a `WorkersLogRecord`. */
export const toLogRecord = (options: Logger.Options<unknown>): WorkersLogRecord => {
  const ctx = options.fiber.context;
  const inv = Context.getOption(ctx, Invocation);
  const colo = Context.getOption(ctx, Colo);
  const annotations = options.fiber.getRef(References.CurrentLogAnnotations);
  const messages = Array.isArray(options.message) ? options.message : [options.message];
  return {
    level: options.logLevel.toUpperCase(),
    message: messages.length === 1 ? messages[0] : messages,
    timestamp: options.date.toISOString(),
    ...(Option.isSome(inv)
      ? {
        invocation: { id: inv.value.id, kind: inv.value.kind },
        ...(inv.value.ray !== undefined ? { ray: inv.value.ray } : {}),
      }
      : {}),
    ...(Option.isSome(colo) && Option.isSome(colo.value) ? { colo: colo.value.value } : {}),
    ...(annotations !== undefined && Object.keys(annotations).length > 0 ? { annotations } : {}),
    ...(options.cause.reasons.length > 0 ? { cause: Cause.pretty(options.cause) } : {}),
  };
};

/**
 * Logger emitting one JSON object per line (Workers Logs indexes the fields) with the
 * invocation id, kind, `cf-ray` and colo attached.
 */
export const WorkersLogger: Logger.Logger<unknown, void> = Logger.make((options) => {
  console.log(toLogRecord(options));
});
