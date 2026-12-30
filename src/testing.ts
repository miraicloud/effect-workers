// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * `@miraicloud/effect-workers/testing`: drive a `Worker.make` app in Bun/Node tests.
 *
 * - `TestExecutionContext`: records `waitUntil` promises (`drainWaitUntil()`), `passThroughOnException`,
 *   `props` and `exports`.
 * - `WorkerTest.make(app, { env, bindings })`: every invocation runs on one `TestClock`
 *   (`adjust("5 minutes")`, no sleeping), and `ctx.exports.Cached` is an in-memory Tiered Workers
 *   Cache in front of `app.Cached` that honours `s-maxage`, `stale-while-revalidate` and
 *   `no-store`, stamps `cf-cache-status`/`age`, and keys entries by props + URL like Cloudflare.
 *
 * Bring your own fakes for R2/D1/KV (or use Miniflare); this module only simulates the runtime.
 */

import { Clock, Context, type Duration, Effect, Scope } from "effect";
import { TestClock } from "effect/testing";
import type { RateLimiterLike } from "./rate-limit.ts";
import type {
  DurableObjectStateLike,
  DurableObjectStorageLike,
  SqlCursorLike,
  SqlStorageLike,
  WebSocketLike,
} from "./durable-object.ts";
import { ExtraContext } from "./runtime/engine.ts";
import type { CacheContextLike, CachePurgeOptions, ExecutionContextLike } from "./runtime/services.ts";
import type { ScheduledControllerLike, WorkerApp } from "./runtime/worker.ts";

/** An `ExecutionContext` for tests. */
export class TestExecutionContext implements ExecutionContextLike {
  readonly props: unknown;
  readonly exports: unknown;
  readonly cache: CacheContextLike | undefined;
  readonly [ExtraContext]: Context.Context<never> | undefined;
  readonly #pending: Array<Promise<unknown>>;
  #passThrough = false;

  constructor(
    options: {
      readonly props?: unknown;
      readonly exports?: unknown;
      readonly cache?: CacheContextLike | undefined;
      readonly services?: Context.Context<never>;
      /** Shared sink for `waitUntil` promises (defaults to this context's own list). */
      readonly pending?: Array<Promise<unknown>>;
    } = {},
  ) {
    this.props = options.props ?? {};
    this.exports = options.exports ?? {};
    this.cache = options.cache;
    this[ExtraContext] = options.services;
    this.#pending = options.pending ?? [];
  }

  waitUntil(promise: Promise<unknown>): void {
    this.#pending.push(promise.catch(() => undefined));
  }

  passThroughOnException(): void {
    this.#passThrough = true;
  }

  /** `true` once `passThroughOnException()` was called. */
  get passedThroughOnException(): boolean {
    return this.#passThrough;
  }

  /** Await every `waitUntil` promise, including ones registered while draining. */
  async drainWaitUntil(): Promise<void> {
    while (this.#pending.length > 0) {
      const batch = this.#pending.splice(0);
      await Promise.all(batch);
    }
  }
}

/** Counters of the simulated `ctx.exports.Cached` Tiered Workers Cache. */
export interface CachedSimulatorStats {
  /** Requests that reached `app.Cached` (cache misses and revalidations). */
  readonly originCalls: number;
  readonly hits: number;
  readonly misses: number;
  /** Distinct cache keys currently stored. */
  readonly entries: number;
  /** `ctx.props` seen by `app.Cached` per origin call. */
  readonly props: ReadonlyArray<unknown>;
  /** Number of `ctx.cache.purge(...)` calls handled by the simulator. */
  readonly purges: number;
  /** Number of `ctx.cache.invalidate(...)` calls handled by the simulator. */
  readonly invalidations: number;
  /** Total cache entries deleted by `ctx.cache.purge(...)`. */
  readonly purgedEntries: number;
  /** Total cache entries marked stale by `ctx.cache.invalidate(...)`. */
  readonly invalidatedEntries: number;
}

/** Options for `WorkerTest.make`. */
export interface WorkerTestOptions {
  /** Vars and secrets (merged with `bindings` into `env`). */
  readonly env?: Readonly<Record<string, unknown>>;
  /** Binding fakes (`DB`, `MEDIA`, queues, ...). */
  readonly bindings?: Readonly<Record<string, unknown>>;
  /** Simulate `ctx.exports.Cached` in front of `app.Cached`. Default `true`. */
  readonly cached?: boolean;
  /** Custom `ctx.cache` implementation, or `false` to disable `ctx.cache` (defaults to simulator when `cached !== false`). */
  readonly cache?: CacheContextLike | false | undefined;
  /** Initial `TestClock` time (epoch ms). Default `0`. */
  readonly now?: number;
}

/** Per-call options for `WorkerTest.fetch`. */
export interface TestFetchInit extends RequestInit {
  /** `ctx.props` of this invocation (e.g. when simulating an entrypoint caller). */
  readonly props?: unknown;
  /** `request.cf` (e.g. `{ colo: "NRT" }`). */
  readonly cf?: Readonly<Record<string, unknown>>;
}

/** A Worker under test. */
export interface WorkerTest {
  readonly env: Record<string, unknown>;
  readonly clock: TestClock.TestClock;
  readonly fetch: (input: string | URL | Request, init?: TestFetchInit) => Promise<Response>;
  readonly queue: (batch: unknown) => Promise<void>;
  readonly scheduled: (controller?: Partial<ScheduledControllerLike>) => Promise<void>;
  readonly email: (message: unknown) => Promise<void>;
  readonly tail: (events: ReadonlyArray<unknown>) => Promise<void>;
  /** Advance the shared `TestClock`. */
  readonly adjust: (duration: Duration.Input) => Promise<void>;
  /** Await every `waitUntil` promise registered so far (and those they register). */
  readonly drainWaitUntil: () => Promise<void>;
  /** A fresh `TestExecutionContext` wired to this harness (clock, `exports`, `waitUntil` sink). */
  readonly context: (options?: { readonly props?: unknown }) => TestExecutionContext;
  /** Stats of the simulated Tiered Workers Cache. */
  readonly cached: () => CachedSimulatorStats;
}

interface CacheEntry {
  readonly body: Uint8Array;
  readonly status: number;
  readonly headers: ReadonlyArray<readonly [string, string]>;
  readonly pathname: string;
  readonly tags: ReadonlySet<string>;
  readonly etag: string | undefined;
  readonly lastModified: string | undefined;
  readonly ttlSeconds: number;
  readonly swrSeconds: number;
  storedAt: number;
  freshUntil: number;
  staleUntil: number;
  invalidated: boolean;
}

const parseCacheTags = (header: string | null): ReadonlySet<string> => {
  const tags = new Set<string>();
  if (header === null) return tags;
  for (const raw of header.split(",")) {
    const tag = raw.trim();
    if (tag.length > 0) tags.add(tag);
  }
  return tags;
};

const normalizePathPrefix = (prefix: string): string => {
  if (prefix.includes("://")) {
    throw new TypeError(`WorkerTest ctx.cache: pathPrefixes entries must be paths only, got "${prefix}"`);
  }
  return prefix.startsWith("/") ? prefix : `/${prefix}`;
};

const matchesPurge = (entry: CacheEntry, options: CachePurgeOptions): boolean => {
  if (options.purgeEverything === true) return true;
  if (options.tags !== undefined) {
    for (const tag of options.tags) {
      if (entry.tags.has(tag)) return true;
    }
  }
  if (options.pathPrefixes !== undefined) {
    for (const rawPrefix of options.pathPrefixes) {
      const prefix = normalizePathPrefix(rawPrefix);
      if (entry.pathname.startsWith(prefix)) return true;
    }
  }
  return false;
};

const stableJson = (value: unknown): string => {
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? "undefined";
  if (Array.isArray(value)) return `[${value.map(stableJson).join(",")}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${stableJson((value as Record<string, unknown>)[k])}`).join(",")}}`;
};

const directive = (cacheControl: string | null, name: string): number | undefined => {
  if (cacheControl === null) return undefined;
  for (const part of cacheControl.toLowerCase().split(",")) {
    const [k, v] = part.trim().split("=");
    if (k === name && v !== undefined) {
      const n = Number(v);
      if (Number.isFinite(n) && n >= 0) return n;
    }
  }
  return undefined;
};

const stamp = (
  entry: Pick<CacheEntry, "body" | "status" | "headers">,
  status: string,
  age?: number,
): Response => {
  const headers = new Headers(entry.headers as Array<[string, string]>);
  headers.set("cf-cache-status", status);
  if (age !== undefined) headers.set("age", String(age));
  return new Response(entry.body.slice(), { status: entry.status, headers });
};

/** Build a harness around a `Worker.make` app. */
const make = <I>(app: WorkerApp<I>, options: WorkerTestOptions = {}): WorkerTest => {
  const env: Record<string, unknown> = { ...options.env, ...options.bindings };
  const scope = Scope.makeUnsafe();
  const clock = Effect.runSync(Effect.provideService(TestClock.make(), Scope.Scope, scope));
  const ready = options.now === undefined ? Promise.resolve() : Effect.runPromise(clock.setTime(options.now));
  const services = Context.make(Clock.Clock, clock as Clock.Clock) as Context.Context<never>;
  const pending: Array<Promise<unknown>> = [];

  const store = new Map<string, CacheEntry>();
  const seenProps: unknown[] = [];
  let originCalls = 0;
  let hits = 0;
  let misses = 0;
  let purges = 0;
  let invalidations = 0;
  let purgedEntries = 0;
  let invalidatedEntries = 0;

  const validatePurgeOptions = (opts: CachePurgeOptions): void => {
    if (
      opts.purgeEverything === true &&
      ((opts.tags !== undefined && opts.tags.length > 0) ||
        (opts.pathPrefixes !== undefined && opts.pathPrefixes.length > 0))
    ) {
      throw new TypeError("WorkerTest ctx.cache: purgeEverything cannot be combined with tags or pathPrefixes");
    }
    if (opts.pathPrefixes !== undefined) {
      for (const prefix of opts.pathPrefixes) normalizePathPrefix(prefix);
    }
  };

  const simulatedCacheContext: CacheContextLike = {
    purge: async (opts: CachePurgeOptions): Promise<void> => {
      validatePurgeOptions(opts);
      purges++;
      for (const [key, entry] of [...store.entries()]) {
        if (matchesPurge(entry, opts)) {
          store.delete(key);
          purgedEntries++;
        }
      }
    },
    invalidate: async (opts: CachePurgeOptions): Promise<void> => {
      validatePurgeOptions(opts);
      invalidations++;
      const now = clock.currentTimeMillisUnsafe();
      for (const entry of store.values()) {
        if (matchesPurge(entry, opts)) {
          entry.invalidated = true;
          entry.freshUntil = Math.min(entry.freshUntil, now);
          invalidatedEntries++;
        }
      }
    },
  };

  const resolvedCacheContext: CacheContextLike | undefined =
    options.cache === false || (options.cache === undefined && options.cached === false)
      ? undefined
      : (options.cache ?? simulatedCacheContext);

  const cachedFetcher = (props: unknown) => ({
    fetch: async (input: Request | URL | string, init?: RequestInit): Promise<Response> => {
      const request = input instanceof Request ? (init === undefined ? input : new Request(input, init)) : new Request(String(input), init);
      const now = clock.currentTimeMillisUnsafe();
      const key = `${stableJson(props)} ${request.url}`;
      const cacheable = request.method === "GET";
      const cached = cacheable ? store.get(key) : undefined;
      if (cached !== undefined && !cached.invalidated) {
        const age = Math.floor((now - cached.storedAt) / 1000);
        if (now < cached.freshUntil) {
          hits++;
          return stamp(cached, "HIT", age);
        }
        if (now < cached.staleUntil) {
          hits++;
          return stamp(cached, "STALE", age);
        }
        store.delete(key);
      }

      // Revalidation path for soft-invalidated entries with ETag / Last-Modified.
      let originRequest = request;
      const revalidating = cached !== undefined && cached.invalidated;
      if (revalidating && (cached.etag !== undefined || cached.lastModified !== undefined)) {
        const headers = new Headers(request.headers);
        if (cached.etag !== undefined && !headers.has("if-none-match")) {
          headers.set("if-none-match", cached.etag);
        }
        if (cached.lastModified !== undefined && !headers.has("if-modified-since")) {
          headers.set("if-modified-since", cached.lastModified);
        }
        originRequest = new Request(request, { headers });
      }

      originCalls++;
      seenProps.push(props);
      const instance = new app.Cached(context({ props }), env);
      const response = await instance.fetch(originRequest);

      if (revalidating && response.status === 304) {
        await response.body?.cancel().catch(() => undefined);
        const cc304 = response.headers.get("cloudflare-cdn-cache-control") ?? response.headers.get("cache-control");
        const ttl = directive(cc304, "s-maxage") ?? directive(cc304, "max-age") ?? cached.ttlSeconds;
        const swr = directive(cc304, "stale-while-revalidate") ?? cached.swrSeconds;
        cached.storedAt = now;
        cached.freshUntil = now + ttl * 1000;
        cached.staleUntil = now + (ttl + swr) * 1000;
        cached.invalidated = false;
        hits++;
        return stamp(cached, "REVALIDATED", 0);
      }

      if (revalidating) {
        store.delete(key);
      }

      misses++;
      const body = new Uint8Array(await response.arrayBuffer());
      const headers = [...response.headers.entries()] as Array<readonly [string, string]>;
      const cc = response.headers.get("cloudflare-cdn-cache-control") ?? response.headers.get("cache-control");
      const lower = cc?.toLowerCase() ?? "";
      const ttl = directive(cc, "s-maxage") ?? directive(cc, "max-age") ?? 0;
      const swr = directive(cc, "stale-while-revalidate") ?? 0;
      const entry = { body, status: response.status, headers };
      if (cacheable && response.status === 200 && ttl > 0 && !lower.includes("no-store") && !lower.includes("private")) {
        store.set(key, {
          ...entry,
          pathname: new URL(request.url).pathname,
          tags: parseCacheTags(response.headers.get("cache-tag")),
          etag: response.headers.get("etag") ?? undefined,
          lastModified: response.headers.get("last-modified") ?? undefined,
          ttlSeconds: ttl,
          swrSeconds: swr,
          storedAt: now,
          freshUntil: now + ttl * 1000,
          staleUntil: now + (ttl + swr) * 1000,
          invalidated: false,
        });
      }
      return stamp(entry, "MISS", 0);
    },
  });

  function context(ctxOptions: { readonly props?: unknown } = {}): TestExecutionContext {
    const props = ctxOptions.props ?? {};
    const exportsObject = options.cached === false
      ? {}
      : { Cached: Object.assign((o?: { readonly props?: unknown }) => cachedFetcher(o?.props ?? {}), cachedFetcher(props)) };
    return new TestExecutionContext({
      props,
      exports: exportsObject,
      cache: resolvedCacheContext,
      services,
      pending,
    });
  }

  const drainWaitUntil = async (): Promise<void> => {
    while (pending.length > 0) {
      const batch = pending.splice(0);
      await Promise.all(batch);
    }
  };

  return {
    env,
    clock,
    fetch: async (input, init) => {
      await ready;
      const { props, cf, ...rest } = init ?? {};
      const request = input instanceof Request ? new Request(input, rest) : new Request(String(input), rest);
      if (cf !== undefined) Object.defineProperty(request, "cf", { value: cf });
      return app.fetch(request, env, context({ props }));
    },
    queue: async (batch) => {
      await ready;
      if (app.queue === undefined) throw new Error("WorkerTest: the app has no queue handler");
      return app.queue(batch, env, context());
    },
    scheduled: async (controller) => {
      await ready;
      if (app.scheduled === undefined) throw new Error("WorkerTest: the app has no scheduled handler");
      return app.scheduled(
        { cron: "* * * * *", scheduledTime: clock.currentTimeMillisUnsafe(), noRetry: () => undefined, ...controller },
        env,
        context(),
      );
    },
    email: async (message) => {
      await ready;
      if (app.email === undefined) throw new Error("WorkerTest: the app has no email handler");
      return app.email(message, env, context());
    },
    tail: async (events) => {
      await ready;
      if (app.tail === undefined) throw new Error("WorkerTest: the app has no tail handler");
      return app.tail(events, env, context());
    },
    adjust: async (duration) => {
      await ready;
      await Effect.runPromise(clock.adjust(duration));
    },
    drainWaitUntil,
    context,
    cached: () => ({
      originCalls,
      hits,
      misses,
      entries: store.size,
      props: seenProps,
      purges,
      invalidations,
      purgedEntries,
      invalidatedEntries,
    }),
  };
};

/** Test harness for `Worker.make` apps. */
export const WorkerTest = {
  make,
} as const;

// -----------------------------------------------------------------------------
// DurableObjectTest (in-memory SQLite + KV + Alarms + WebSockets + TestClock)
// -----------------------------------------------------------------------------

/** Full structural `SqlStorageCursor` returned by `TestSqlStorage.exec`. */
export interface TestSqlCursor extends SqlCursorLike, Iterable<Record<string, unknown>> {
  readonly columnNames: Array<string>;
  readonly rowsRead: number;
  readonly rowsWritten: number;
  toArray(): Array<Record<string, unknown>>;
  one(): Record<string, unknown>;
  raw(): IterableIterator<Array<unknown>>;
  next(): IteratorResult<Record<string, unknown>, undefined>;
  [Symbol.iterator](): IterableIterator<Record<string, unknown>>;
}

/** In-memory SQLite `SqlStorage` adapter for `DurableObjectTest`. */
export interface TestSqlStorage extends SqlStorageLike {
  exec(query: string, ...bindings: Array<unknown>): TestSqlCursor;
  /** Close the underlying in-memory SQLite database. */
  close(): void;
}

/** Close details recorded by `TestWebSocket.close`. */
export interface TestWebSocketClose {
  readonly code: number | undefined;
  readonly reason: string | undefined;
}

/** Options for `new TestWebSocket(...)`. */
export interface TestWebSocketOptions {
  /** Optional initial attachment stored via `serializeAttachment`. */
  readonly attachment?: unknown;
}

/** Frame payload accepted by `TestWebSocket` and `DurableObjectTest` WebSocket helpers. */
export type TestWebSocketFrame = string | ArrayBuffer | ArrayBufferView;

/** Lightweight in-memory `WebSocketLike` for unit-testing Hibernation Durable Objects. */
export class TestWebSocket implements WebSocketLike {
  readonly #sent: Array<TestWebSocketFrame> = [];
  #closed: TestWebSocketClose | undefined = undefined;
  #attachment: unknown = undefined;

  constructor(options?: TestWebSocketOptions) {
    if (options?.attachment !== undefined) {
      this.serializeAttachment(options.attachment);
    }
  }

  /** Every frame sent by the Durable Object on this socket (`ws.send(...)`). */
  get sent(): ReadonlyArray<TestWebSocketFrame> {
    return this.#sent;
  }

  /** Close details if `ws.close(...)` was called, otherwise `undefined`. */
  get closed(): TestWebSocketClose | undefined {
    return this.#closed;
  }

  /** Standard WebSocket readyState (`1` OPEN, `3` CLOSED). */
  get readyState(): number {
    return this.#closed === undefined ? 1 : 3;
  }

  send(message: TestWebSocketFrame): void {
    this.#sent.push(message);
  }

  close(code?: number, reason?: string): void {
    if (this.#closed === undefined) {
      this.#closed = { code, reason };
    }
  }

  serializeAttachment(value: unknown): void {
    this.#attachment = cloneValue(value);
  }

  deserializeAttachment(): unknown {
    return this.#attachment === undefined ? null : cloneValue(this.#attachment);
  }

  /** Clear recorded `sent` frames between test assertions. */
  clearSent(): void {
    this.#sent.length = 0;
  }
}

/** Options for `DurableObjectTest.connectWebSocket`. */
export interface ConnectWebSocketOptions {
  /** Optional hibernation tags passed to `state.acceptWebSocket(ws, tags)`. */
  readonly tags?: ReadonlyArray<string> | undefined;
  /** Optional initial attachment stored via `ws.serializeAttachment(attachment)`. */
  readonly attachment?: unknown;
  /** Existing `TestWebSocket` instance to connect instead of creating a new one. */
  readonly ws?: TestWebSocket | undefined;
}

/** Handle returned by `DurableObjectTest.connectWebSocket`. */
export interface TestWebSocketConnection {
  /** Underlying `TestWebSocket` accepted by the Durable Object state. */
  readonly ws: TestWebSocket;
  /** Every frame sent by the Durable Object to this socket (`ws.sent`). */
  readonly sent: ReadonlyArray<TestWebSocketFrame>;
  /** Close details once closed, otherwise `undefined` (`ws.closed`). */
  readonly closed: TestWebSocketClose | undefined;
  /** Deliver a text or binary frame (`Uint8Array` / `ArrayBufferView` sliced to `ArrayBuffer` automatically). */
  readonly send: (data: TestWebSocketFrame) => Promise<void>;
  /** JSON-stringify `value` and deliver it as a text frame. */
  readonly sendJson: (value: unknown) => Promise<void>;
  /** Close the socket and invoke `instance.webSocketClose(ws, code, reason, wasClean)`. */
  readonly close: (code?: number, reason?: string, wasClean?: boolean) => Promise<void>;
  /** Invoke `instance.webSocketError(ws, error)`. */
  readonly error: (error: unknown) => Promise<void>;
  /** Clear recorded `sent` frames on `ws`. */
  readonly clearSent: () => void;
}

/** In-memory `DurableObjectStorage` (SQLite + KV + Alarms). */
export interface TestDurableObjectStorage extends DurableObjectStorageLike {
  readonly sql: TestSqlStorage;
  /** Execute `closure` synchronously inside an atomic SQLite transaction (rolls back on throw). */
  transactionSync<T>(closure: () => T): T;
  get<T = unknown>(key: string): Promise<T | undefined>;
  get<T = unknown>(keys: ReadonlyArray<string>): Promise<Map<string, T>>;
  put<T>(key: string, value: T): Promise<void>;
  put<T>(entries: Record<string, T>): Promise<void>;
  delete(key: string): Promise<boolean>;
  delete(keys: ReadonlyArray<string>): Promise<number>;
  list<T = unknown>(options?: {
    readonly start?: string;
    readonly startAfter?: string;
    readonly end?: string;
    readonly prefix?: string;
    readonly reverse?: boolean;
    readonly limit?: number;
  }): Promise<Map<string, T>>;
  getAlarm(): Promise<number | null>;
  setAlarm(scheduledTime: number | Date): Promise<void>;
  deleteAlarm(): Promise<void>;
  deleteAll(): Promise<void>;
}

/** Full in-memory `DurableObjectState` wired to `TestClock`, SQLite, KV, alarms, and WebSockets. */
export interface TestDurableObjectState extends DurableObjectStateLike {
  readonly storage: TestDurableObjectStorage;
  readonly aborted: boolean;
  readonly abortReason: string | undefined;
  acceptWebSocket(ws: WebSocketLike, tags?: Array<string>): void;
  getWebSockets(tag?: string): Array<WebSocketLike>;
  getTags(ws: WebSocketLike): Array<string>;
  setWebSocketAutoResponse(pair?: unknown): void;
  getWebSocketAutoResponse(): unknown;
  drainWaitUntil(): Promise<void>;
}

/** Options for `DurableObjectTest.make`. */
export interface DurableObjectTestOptions {
  /** Vars and secrets (merged with `bindings` into `env`). */
  readonly env?: Readonly<Record<string, unknown>> | undefined;
  /** Binding fakes (`DB`, `MEDIA`, queues, ...). */
  readonly bindings?: Readonly<Record<string, unknown>> | undefined;
  /** Durable Object id string or `{ toString, name? }`. Default `"test-do-id"`. */
  readonly id?: string | { readonly toString: () => string; readonly name?: string | undefined } | undefined;
  /**
   * SQLite backing for `ctx.storage.sql`:
   * - `true` (default): in-memory SQLite (`bun:sqlite` in Bun, `node:sqlite` in Node >=22.5).
   * - `false`: disabled (calling `storage.sql.exec` throws).
   * - custom `SqlStorageLike`: wrapped directly.
   */
  readonly sql?: boolean | SqlStorageLike | undefined;
  /** Optional initial KV entries preloaded into `ctx.storage`. */
  readonly storage?: Readonly<Record<string, unknown>> | undefined;
  /** Initial `TestClock` time (epoch ms). Default `0`. */
  readonly now?: number | undefined;
}

/** Options for `DurableObjectTest.triggerAlarm`. */
export interface TriggerAlarmOptions {
  /** When `true`, only fire if the scheduled alarm is already `<= TestClock` time (do not auto-advance clock). */
  readonly onlyIfDue?: boolean | undefined;
}

/** A Durable Object instance under test. */
export interface DurableObjectTest<T extends object = any> {
  /** The constructed Durable Object instance (call RPC methods directly or wrap with `DurableObject.stub`). */
  readonly instance: T;
  /** In-memory `DurableObjectState` passed as `ctx`. */
  readonly state: TestDurableObjectState;
  /** Shortcut to `state.storage` (KV + SQLite + alarms). */
  readonly storage: TestDurableObjectStorage;
  /** Shortcut to `state.storage.sql`. */
  readonly sql: TestSqlStorage;
  /** Merged `env` + `bindings`. */
  readonly env: Record<string, unknown>;
  /** Shared `TestClock` driving `Clock`, `Alarms`, and `objectTimeout`. */
  readonly clock: TestClock.TestClock;
  /** Send an HTTP `Request` to `instance.fetch(request)`. */
  readonly fetch: (input: string | URL | Request, init?: RequestInit) => Promise<Response>;
  /**
   * Create and accept a `TestWebSocket` with optional `tags` and `attachment`, returning a handle
   * to drive `webSocketMessage` (`send` / `sendJson`), `webSocketClose` (`close`), and
   * `webSocketError` (`error`) while inspecting recorded `sent` frames and `closed` state.
   */
  readonly connectWebSocket: (options?: ConnectWebSocketOptions) => TestWebSocketConnection;
  /**
   * Deliver a WebSocket frame to `instance.webSocketMessage(ws, payload)` (automatically slicing
   * `Uint8Array` / `ArrayBufferView` into an `ArrayBuffer` and honoring `autoResponse`).
   */
  readonly sendWebSocketMessage: (ws: WebSocketLike, data: TestWebSocketFrame) => Promise<void>;
  /**
   * Fire the scheduled storage alarm if one is armed. Returns `true` if `instance.alarm()` ran,
   * `false` if no alarm was scheduled (or not due when `onlyIfDue: true`). By default, advances
   * `TestClock` to the alarm's scheduled timestamp when it is still in the future.
   */
  readonly triggerAlarm: (options?: TriggerAlarmOptions) => Promise<boolean>;
  /** Advance the shared `TestClock`. */
  readonly adjust: (duration: Duration.Input) => Promise<void>;
  /** Await every `waitUntil` promise registered so far (and those they register). */
  readonly drainWaitUntil: () => Promise<void>;
  /** Close the underlying in-memory SQLite database. */
  readonly dispose: () => void;
}

const makeCursor = (
  rows: ReadonlyArray<Record<string, unknown>>,
  columnNames: Array<string>,
  rowsRead: number,
  rowsWritten: number,
): TestSqlCursor => {
  let idx = 0;
  const normalized = rows.map((row) => Object.assign({}, row));
  const cursor: TestSqlCursor = {
    columnNames,
    rowsRead,
    rowsWritten,
    toArray: () => normalized.slice(idx),
    one: () => {
      const remaining = normalized.slice(idx);
      if (remaining.length !== 1) {
        throw new Error(`SqlStorageCursor.one(): expected exactly 1 row, got ${remaining.length}`);
      }
      idx = normalized.length;
      return remaining[0]!;
    },
    *raw(): IterableIterator<Array<unknown>> {
      const cols = columnNames.length > 0 ? columnNames : (normalized[0] !== undefined ? Object.keys(normalized[0]) : []);
      while (idx < normalized.length) {
        const row = normalized[idx++]!;
        yield cols.map((c) => row[c]);
      }
    },
    next: (): IteratorResult<Record<string, unknown>, undefined> => {
      if (idx < normalized.length) {
        return { done: false, value: normalized[idx++]! };
      }
      return { done: true, value: undefined };
    },
    [Symbol.iterator](): IterableIterator<Record<string, unknown>> {
      return cursor as IterableIterator<Record<string, unknown>>;
    },
  };
  return cursor;
};

const hasMultipleStatements = (sql: string): boolean => {
  const stripped = sql
    .replace(/--[^\n]*/g, "")
    .replace(/\/\*[\s\S]*?\*\//g, "")
    .replace(/'(?:''|[^'])*'/g, "")
    .replace(/"(?:""|[^"])*"/g, "")
    .trim()
    .replace(/;+\s*$/, "");
  return stripped.includes(";");
};

const normalizeBinding = (value: unknown): unknown => {
  if (value === undefined) return null;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  return value;
};

interface BunSqliteStatement {
  readonly columnNames: Array<string>;
  all(...params: Array<unknown>): Array<Record<string, unknown>>;
  run(...params: Array<unknown>): { readonly changes?: number };
}

interface BunSqliteDatabase {
  exec(sql: string): void;
  query(sql: string): BunSqliteStatement;
  close(): void;
}

interface NodeSqliteStatement {
  columns(): Array<{ readonly name: string }>;
  all(...params: Array<unknown>): Array<Record<string, unknown>>;
  run(...params: Array<unknown>): { readonly changes?: number | bigint };
}

interface NodeSqliteDatabase {
  exec(sql: string): void;
  prepare(sql: string): NodeSqliteStatement;
  close(): void;
}

const getBuiltin = (specifier: string): Record<string, unknown> | undefined => {
  const proc = (globalThis as { readonly process?: { readonly getBuiltinModule?: (id: string) => unknown } }).process;
  if (typeof proc?.getBuiltinModule === "function") {
    try {
      const mod = proc.getBuiltinModule(specifier);
      if (mod !== undefined && mod !== null) return mod as Record<string, unknown>;
    } catch {
      // fall through
    }
  }
  const meta = import.meta as unknown as { readonly require?: (id: string) => unknown };
  if (typeof meta.require === "function") {
    try {
      const mod = meta.require(specifier);
      if (mod !== undefined && mod !== null) return mod as Record<string, unknown>;
    } catch {
      // fall through
    }
  }
  return undefined;
};

const SqliteTransactionSync = Symbol("@miraicloud/effect-workers/SqliteTransactionSync");

type SqliteBackend = TestSqlStorage & {
  readonly [SqliteTransactionSync]?: <T>(closure: () => T) => T;
};

const isThenable = (value: unknown): boolean =>
  value instanceof Promise ||
  ((typeof value === "object" || typeof value === "function") &&
    value !== null &&
    typeof (value as { readonly then?: unknown }).then === "function");

const makeTransactionRunner = (execRaw: (sql: string) => void): (<T>(closure: () => T) => T) => {
  let depth = 0;
  let seq = 0;
  return <T>(closure: () => T): T => {
    const isOuter = depth === 0;
    const savepoint = isOuter ? undefined : `_ew_sp_${++seq}`;
    if (isOuter) {
      execRaw("BEGIN IMMEDIATE");
    } else {
      execRaw(`SAVEPOINT ${savepoint}`);
    }
    depth++;
    try {
      const result = closure();
      if (isThenable(result)) {
        Promise.resolve(result).catch(() => undefined);
        throw new TypeError(
          "DurableObjectStorage.transactionSync: closure must be synchronous and cannot return a Promise",
        );
      }
      if (isOuter) {
        execRaw("COMMIT");
      } else {
        execRaw(`RELEASE SAVEPOINT ${savepoint}`);
      }
      return result;
    } catch (error) {
      try {
        if (isOuter) {
          execRaw("ROLLBACK");
        } else {
          execRaw(`ROLLBACK TO SAVEPOINT ${savepoint}`);
          execRaw(`RELEASE SAVEPOINT ${savepoint}`);
        }
      } catch {
        // SQLite may have already rolled back on fatal error.
      }
      throw error;
    } finally {
      depth--;
    }
  };
};

const toArrayBuffer = (data: ArrayBuffer | ArrayBufferView): ArrayBuffer => {
  if (data instanceof ArrayBuffer) return data;
  const bytes = new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  const copy = new ArrayBuffer(bytes.byteLength);
  new Uint8Array(copy).set(bytes);
  return copy;
};

/** Create an in-memory SQLite `TestSqlStorage` using `bun:sqlite` (Bun) or `node:sqlite` (Node >=22.5). */
const createSqliteStorage = (): TestSqlStorage => {
  const bunSqlite = getBuiltin("bun:sqlite") as { readonly Database?: new (path: string) => BunSqliteDatabase } | undefined;
  if (typeof bunSqlite?.Database === "function") {
    const db = new bunSqlite.Database(":memory:");
    let closed = false;
    const backend: SqliteBackend = {
      exec(query: string, ...bindings: Array<unknown>): TestSqlCursor {
        const params = bindings.map(normalizeBinding);
        if (params.length === 0 && hasMultipleStatements(query)) {
          db.exec(query);
          return makeCursor([], [], 0, 0);
        }
        const stmt = db.query(query);
        const cols = Array.isArray(stmt.columnNames) ? [...stmt.columnNames] : [];
        if (cols.length > 0) {
          const rows = stmt.all(...params);
          return makeCursor(rows, cols, rows.length, 0);
        }
        const info = stmt.run(...params);
        return makeCursor([], [], 0, Number(info?.changes ?? 0));
      },
      close(): void {
        if (!closed) {
          closed = true;
          db.close();
        }
      },
      [SqliteTransactionSync]: makeTransactionRunner((s) => db.exec(s)),
    };
    return backend;
  }

  const nodeSqlite = getBuiltin("node:sqlite") as
    | { readonly DatabaseSync?: new (path: string) => NodeSqliteDatabase }
    | undefined;
  if (typeof nodeSqlite?.DatabaseSync === "function") {
    const db = new nodeSqlite.DatabaseSync(":memory:");
    let closed = false;
    const backend: SqliteBackend = {
      exec(query: string, ...bindings: Array<unknown>): TestSqlCursor {
        const params = bindings.map(normalizeBinding);
        if (params.length === 0 && hasMultipleStatements(query)) {
          db.exec(query);
          return makeCursor([], [], 0, 0);
        }
        const stmt = db.prepare(query);
        const cols = stmt.columns().map((c) => c.name);
        if (cols.length > 0) {
          const rows = stmt.all(...params);
          return makeCursor(rows, cols, rows.length, 0);
        }
        const info = stmt.run(...params);
        return makeCursor([], [], 0, Number(info?.changes ?? 0));
      },
      close(): void {
        if (!closed) {
          closed = true;
          db.close();
        }
      },
      [SqliteTransactionSync]: makeTransactionRunner((s) => db.exec(s)),
    };
    return backend;
  }

  throw new Error(
    "DurableObjectTest: no in-memory SQLite runtime available (requires Bun bun:sqlite or Node >=22.5 node:sqlite)",
  );
};

const wrapCustomSql = (custom: SqlStorageLike): TestSqlStorage => {
  const tx = (custom as SqliteBackend)[SqliteTransactionSync];
  const backend: SqliteBackend = {
    exec(query: string, ...bindings: Array<unknown>): TestSqlCursor {
      const cursor = custom.exec(query, ...bindings);
      const rows = cursor.toArray();
      const cols = rows[0] !== undefined ? Object.keys(rows[0]) : [];
      return makeCursor(rows, cols, rows.length, 0);
    },
    close(): void {},
    ...(tx !== undefined ? { [SqliteTransactionSync]: tx } : {}),
  };
  return backend;
};

const disabledSql = (): TestSqlStorage => {
  const backend: SqliteBackend = {
    exec(): TestSqlCursor {
      throw new Error("DurableObjectTest: SQLite storage is disabled (sql: false)");
    },
    close(): void {},
    [SqliteTransactionSync](): never {
      throw new Error("DurableObjectTest: SQLite storage is disabled (sql: false)");
    },
  };
  return backend;
};

const cloneValue = <T>(value: T): T =>
  typeof structuredClone === "function" ? structuredClone(value) : value;

/** Build a deterministic `TestClock`-driven harness around a `DurableObject.make` class (or subclass). */
const makeDurableObject = <T extends object>(
  DOClass: new (ctx: any, env: any) => T,
  options: DurableObjectTestOptions = {},
): DurableObjectTest<T> => {
  const env: Record<string, unknown> = { ...options.env, ...options.bindings };
  const scope = Scope.makeUnsafe();
  const clock = Effect.runSync(Effect.provideService(TestClock.make(), Scope.Scope, scope));
  const ready = options.now === undefined ? Promise.resolve() : Effect.runPromise(clock.setTime(options.now));
  const services = Context.make(Clock.Clock, clock as Clock.Clock) as Context.Context<never>;

  const sql: TestSqlStorage = options.sql === false
    ? disabledSql()
    : options.sql === undefined || options.sql === true
    ? createSqliteStorage()
    : wrapCustomSql(options.sql);

  const kv = new Map<string, unknown>();
  if (options.storage !== undefined) {
    for (const [k, v] of Object.entries(options.storage)) {
      kv.set(k, cloneValue(v));
    }
  }

  let scheduledAlarm: number | null = null;
  const pending: Array<Promise<unknown>> = [];
  let concurrencyChain: Promise<unknown> = ready;
  let aborted = false;
  let abortReason: string | undefined;
  let autoResponse: unknown = undefined;
  const sockets: Array<{ readonly ws: WebSocketLike; readonly tags: Array<string> }> = [];

  const storage: TestDurableObjectStorage = {
    sql,
    transactionSync: <R>(closure: () => R): R => {
      const runner = (sql as SqliteBackend)[SqliteTransactionSync];
      if (runner !== undefined) return runner(closure);
      const result = closure();
      if (isThenable(result)) {
        Promise.resolve(result).catch(() => undefined);
        throw new TypeError(
          "DurableObjectStorage.transactionSync: closure must be synchronous and cannot return a Promise",
        );
      }
      return result;
    },
    get: (async (keyOrKeys: string | ReadonlyArray<string>) => {
      if (Array.isArray(keyOrKeys)) {
        const out = new Map<string, unknown>();
        for (const k of keyOrKeys) {
          if (kv.has(k)) out.set(k, cloneValue(kv.get(k)));
        }
        return out;
      }
      const key = keyOrKeys as string;
      return kv.has(key) ? cloneValue(kv.get(key)) : undefined;
    }) as TestDurableObjectStorage["get"],
    put: (async (keyOrEntries: string | Record<string, unknown>, value?: unknown) => {
      if (typeof keyOrEntries === "string") {
        kv.set(keyOrEntries, cloneValue(value));
      } else {
        for (const [k, v] of Object.entries(keyOrEntries)) {
          kv.set(k, cloneValue(v));
        }
      }
    }) as TestDurableObjectStorage["put"],
    delete: (async (keyOrKeys: string | ReadonlyArray<string>) => {
      if (Array.isArray(keyOrKeys)) {
        let deleted = 0;
        for (const k of keyOrKeys) {
          if (kv.delete(k)) deleted++;
        }
        return deleted;
      }
      return kv.delete(keyOrKeys as string);
    }) as TestDurableObjectStorage["delete"],
    list: async <V = unknown>(listOptions?: {
      readonly start?: string;
      readonly startAfter?: string;
      readonly end?: string;
      readonly prefix?: string;
      readonly reverse?: boolean;
      readonly limit?: number;
    }): Promise<Map<string, V>> => {
      let keys = [...kv.keys()].sort();
      if (listOptions?.prefix !== undefined) {
        keys = keys.filter((k) => k.startsWith(listOptions.prefix!));
      }
      if (listOptions?.start !== undefined) {
        keys = keys.filter((k) => k >= listOptions.start!);
      }
      if (listOptions?.startAfter !== undefined) {
        keys = keys.filter((k) => k > listOptions.startAfter!);
      }
      if (listOptions?.end !== undefined) {
        keys = keys.filter((k) => k < listOptions.end!);
      }
      if (listOptions?.reverse) {
        keys.reverse();
      }
      if (listOptions?.limit !== undefined) {
        keys = keys.slice(0, Math.max(0, listOptions.limit));
      }
      const out = new Map<string, V>();
      for (const k of keys) {
        out.set(k, cloneValue(kv.get(k)) as V);
      }
      return out;
    },
    getAlarm: async () => scheduledAlarm,
    setAlarm: async (scheduledTime: number | Date) => {
      scheduledAlarm = typeof scheduledTime === "number" ? scheduledTime : scheduledTime.getTime();
    },
    deleteAlarm: async () => {
      scheduledAlarm = null;
    },
    deleteAll: async () => {
      kv.clear();
      scheduledAlarm = null;
    },
  };

  const idObj = typeof options.id === "string"
    ? { toString: () => options.id as string, name: options.id }
    : options.id ?? { toString: () => "test-do-id", name: "test-do-id" };

  const drainWaitUntil = async (): Promise<void> => {
    while (pending.length > 0) {
      const batch = pending.splice(0);
      await Promise.all(batch);
    }
  };

  const state: TestDurableObjectState = {
    id: idObj,
    storage,
    [ExtraContext]: services,
    get aborted() {
      return aborted;
    },
    get abortReason() {
      return abortReason;
    },
    waitUntil(promise: Promise<unknown>): void {
      pending.push(promise.catch(() => undefined));
    },
    blockConcurrencyWhile<R>(callback: () => Promise<R>): Promise<R> {
      const next = concurrencyChain.then(() => callback());
      concurrencyChain = next.catch(() => undefined);
      return next;
    },
    abort(reason?: string): void {
      aborted = true;
      abortReason = reason;
    },
    acceptWebSocket(ws: WebSocketLike, tags?: Array<string>): void {
      sockets.push({ ws, tags: tags ? [...tags] : [] });
    },
    getWebSockets(tag?: string): Array<WebSocketLike> {
      const active = sockets.filter((s) => !(s.ws instanceof TestWebSocket && s.ws.closed !== undefined));
      if (tag === undefined) return active.map((s) => s.ws);
      return active.filter((s) => s.tags.includes(tag)).map((s) => s.ws);
    },
    getTags(ws: WebSocketLike): Array<string> {
      const entry = sockets.find((s) => s.ws === ws);
      return entry ? [...entry.tags] : [];
    },
    setWebSocketAutoResponse(pair?: unknown): void {
      autoResponse = pair;
    },
    getWebSocketAutoResponse(): unknown {
      return autoResponse;
    },
    drainWaitUntil,
  } as TestDurableObjectState;

  const instance = new DOClass(state, env);

  const sendWebSocketMessage = async (ws: WebSocketLike, data: TestWebSocketFrame): Promise<void> => {
    await ready;
    if (
      typeof data === "string" &&
      autoResponse !== null &&
      typeof autoResponse === "object" &&
      typeof (autoResponse as { readonly request?: unknown }).request === "string" &&
      typeof (autoResponse as { readonly response?: unknown }).response === "string" &&
      data === (autoResponse as { readonly request: string }).request
    ) {
      ws.send((autoResponse as { readonly response: string }).response);
      return;
    }
    const fn = (instance as { webSocketMessage?: (ws: WebSocketLike, msg: string | ArrayBuffer) => Promise<void> })
      .webSocketMessage;
    if (typeof fn !== "function") {
      throw new Error("DurableObjectTest: instance has no webSocketMessage() method");
    }
    const payload: string | ArrayBuffer = typeof data === "string" ? data : toArrayBuffer(data);
    await fn.call(instance, ws, payload);
  };

  const connectWebSocket = (connectOptions?: ConnectWebSocketOptions): TestWebSocketConnection => {
    const ws = connectOptions?.ws ?? new TestWebSocket();
    if (connectOptions?.attachment !== undefined) {
      ws.serializeAttachment(connectOptions.attachment);
    }
    state.acceptWebSocket(ws, connectOptions?.tags !== undefined ? [...connectOptions.tags] : undefined);
    return {
      ws,
      get sent() {
        return ws.sent;
      },
      get closed() {
        return ws.closed;
      },
      send: (data: TestWebSocketFrame) => sendWebSocketMessage(ws, data),
      sendJson: (value: unknown) => sendWebSocketMessage(ws, JSON.stringify(value)),
      close: async (code = 1000, reason = "", wasClean = true): Promise<void> => {
        await ready;
        ws.close(code, reason);
        const fn = (instance as {
          webSocketClose?: (ws: WebSocketLike, code: number, reason: string, wasClean: boolean) => Promise<void>;
        }).webSocketClose;
        if (typeof fn !== "function") {
          throw new Error("DurableObjectTest: instance has no webSocketClose() method");
        }
        await fn.call(instance, ws, code, reason, wasClean);
      },
      error: async (err: unknown): Promise<void> => {
        await ready;
        const fn = (instance as { webSocketError?: (ws: WebSocketLike, error: unknown) => Promise<void> })
          .webSocketError;
        if (typeof fn !== "function") {
          throw new Error("DurableObjectTest: instance has no webSocketError() method");
        }
        await fn.call(instance, ws, err);
      },
      clearSent: () => ws.clearSent(),
    };
  };

  return {
    instance,
    state,
    storage,
    sql,
    env,
    clock,
    fetch: async (input, init) => {
      await ready;
      const request = input instanceof Request
        ? (init === undefined ? input : new Request(input, init))
        : new Request(String(input), init);
      const fn = (instance as { fetch?: (req: Request) => Promise<Response> }).fetch;
      if (typeof fn !== "function") {
        throw new Error("DurableObjectTest: instance has no fetch() method");
      }
      return fn.call(instance, request);
    },
    connectWebSocket,
    sendWebSocketMessage,
    triggerAlarm: async (triggerOptions?: TriggerAlarmOptions): Promise<boolean> => {
      await ready;
      if (scheduledAlarm === null) return false;
      const now = clock.currentTimeMillisUnsafe();
      if (scheduledAlarm > now) {
        if (triggerOptions?.onlyIfDue === true) return false;
        await Effect.runPromise(clock.setTime(scheduledAlarm));
      }
      scheduledAlarm = null;
      const fn = (instance as { alarm?: () => Promise<void> }).alarm;
      if (typeof fn !== "function") {
        throw new Error("DurableObjectTest: instance has no alarm() method");
      }
      await fn.call(instance);
      return true;
    },
    adjust: async (duration) => {
      await ready;
      await Effect.runPromise(clock.adjust(duration));
    },
    drainWaitUntil,
    dispose: () => {
      sql.close();
    },
  };
};

/** Test harness for `DurableObject.make` classes (in-memory SQLite, KV, alarms, WebSockets, `TestClock`). */
export const DurableObjectTest = {
  make: makeDurableObject,
  sqlite: createSqliteStorage,
  webSocket: (options?: TestWebSocketOptions) => new TestWebSocket(options),
} as const;

// -----------------------------------------------------------------------------
// Rate limiting
// -----------------------------------------------------------------------------

/** Options for `new TestRateLimiter(...)`. */
export interface TestRateLimiterOptions {
  /** The binding's `simple.limit`: how much one key may use in a period. */
  readonly limit: number;
}

/**
 * In-memory `RateLimiterLike` that counts exactly. As the platform does, it decides on the count before
 * the call, and a refused call adds nothing. No clock: `nextPeriod()` starts every count again.
 */
export class TestRateLimiter implements RateLimiterLike {
  readonly #limit: number;
  readonly #counts = new Map<string, number>();
  readonly #keys: Array<string> = [];

  constructor(options: TestRateLimiterOptions) {
    this.#limit = options.limit;
  }

  /** The key of every call, in order. */
  get keys(): ReadonlyArray<string> {
    return this.#keys;
  }

  async limit(options: { readonly key: string; readonly delta?: number }): Promise<{ readonly success: boolean }> {
    const delta = options.delta ?? 1;
    if (!Number.isInteger(delta) || delta < 1) throw new TypeError("delta must be a positive integer");
    this.#keys.push(options.key);
    const used = this.#counts.get(options.key) ?? 0;
    if (used >= this.#limit) return { success: false };
    this.#counts.set(options.key, used + delta);
    return { success: true };
  }

  /** Start the next period: every key has its whole allowance again. */
  nextPeriod(): void {
    this.#counts.clear();
  }
}
