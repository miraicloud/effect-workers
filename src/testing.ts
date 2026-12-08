// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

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
import { ExtraContext } from "./runtime/engine.ts";
import type { ExecutionContextLike } from "./runtime/services.ts";
import type { ScheduledControllerLike, WorkerApp } from "./runtime/worker.ts";

/** An `ExecutionContext` for tests. */
export class TestExecutionContext implements ExecutionContextLike {
  readonly props: unknown;
  readonly exports: unknown;
  readonly [ExtraContext]: Context.Context<never> | undefined;
  readonly #pending: Array<Promise<unknown>>;
  #passThrough = false;

  constructor(
    options: {
      readonly props?: unknown;
      readonly exports?: unknown;
      readonly services?: Context.Context<never>;
      /** Shared sink for `waitUntil` promises (defaults to this context's own list). */
      readonly pending?: Array<Promise<unknown>>;
    } = {},
  ) {
    this.props = options.props ?? {};
    this.exports = options.exports ?? {};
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
  /** Requests that reached `app.Cached` (cache misses). */
  readonly originCalls: number;
  readonly hits: number;
  readonly misses: number;
  /** Distinct cache keys currently stored. */
  readonly entries: number;
  /** `ctx.props` seen by `app.Cached` per origin call. */
  readonly props: ReadonlyArray<unknown>;
}

/** Options for `WorkerTest.make`. */
export interface WorkerTestOptions {
  /** Vars and secrets (merged with `bindings` into `env`). */
  readonly env?: Readonly<Record<string, unknown>>;
  /** Binding fakes (`DB`, `MEDIA`, queues, ...). */
  readonly bindings?: Readonly<Record<string, unknown>>;
  /** Simulate `ctx.exports.Cached` in front of `app.Cached`. Default `true`. */
  readonly cached?: boolean;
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
  readonly storedAt: number;
  readonly freshUntil: number;
  readonly staleUntil: number;
}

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

const stamp = (entry: Omit<CacheEntry, "storedAt" | "freshUntil" | "staleUntil">, status: string, age?: number): Response => {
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

  const cachedFetcher = (props: unknown) => ({
    fetch: async (input: Request | URL | string, init?: RequestInit): Promise<Response> => {
      const request = input instanceof Request ? (init === undefined ? input : new Request(input, init)) : new Request(String(input), init);
      const now = clock.currentTimeMillisUnsafe();
      const key = `${stableJson(props)} ${request.url}`;
      const cacheable = request.method === "GET";
      const cached = cacheable ? store.get(key) : undefined;
      if (cached !== undefined) {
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
      misses++;
      originCalls++;
      seenProps.push(props);
      const instance = new app.Cached(context({ props }), env);
      const response = await instance.fetch(request);
      const body = new Uint8Array(await response.arrayBuffer());
      const headers = [...response.headers.entries()] as Array<readonly [string, string]>;
      const cc = response.headers.get("cache-control");
      const lower = cc?.toLowerCase() ?? "";
      const ttl = directive(cc, "s-maxage") ?? directive(cc, "max-age") ?? 0;
      const swr = directive(cc, "stale-while-revalidate") ?? 0;
      const entry = { body, status: response.status, headers };
      if (cacheable && response.status === 200 && ttl > 0 && !lower.includes("no-store") && !lower.includes("private")) {
        store.set(key, { ...entry, storedAt: now, freshUntil: now + ttl * 1000, staleUntil: now + (ttl + swr) * 1000 });
      }
      return stamp(entry, "MISS", 0);
    },
  });

  function context(ctxOptions: { readonly props?: unknown } = {}): TestExecutionContext {
    const props = ctxOptions.props ?? {};
    const exportsObject = options.cached === false
      ? {}
      : { Cached: Object.assign((o?: { readonly props?: unknown }) => cachedFetcher(o?.props ?? {}), cachedFetcher(props)) };
    return new TestExecutionContext({ props, exports: exportsObject, services, pending });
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
    cached: () => ({ originCalls, hits, misses, entries: store.size, props: seenProps }),
  };
};

/** Test harness for `Worker.make` apps. */
export const WorkerTest = {
  make,
} as const;
