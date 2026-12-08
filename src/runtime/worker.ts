// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * `Worker.make`: one declaration producing the Worker's `ExportedHandler` (`fetch`, `queue`,
 * `scheduled`, `email`, `tail`) and its `Cached` entrypoint, all sharing one isolate scope,
 * one `env` declaration and one observability setup.
 */

import { Cause, type Effect, Exit, type Layer } from "effect";
import { WorkerEntrypoint } from "#cloudflare-workers";
import {
  buildIsolate,
  type InvocationServices,
  type IsolateRuntime,
  runInvocation,
  runInvocationOrThrow,
  type RuntimeOptions,
} from "./engine.ts";
import { envSpecOf, type WorkerEnv } from "./env.ts";
import {
  CacheResourceId,
  type CacheResourceHooks,
  type CacheResourceLike,
  type FetchFunction,
  type FetchHandler,
  FetchCompileId,
  isCompilableFetch,
  isPassThrough,
} from "./protocol.ts";
import type { ExecutionContextLike } from "./services.ts";

/** Services every handler may require on top of the isolate layer's output. */
export type WorkerServices = InvocationServices;

/** Minimal `ScheduledController` shape. */
export interface ScheduledControllerLike {
  readonly cron: string;
  readonly scheduledTime: number;
  noRetry?(): void;
}

/** Base options shared by `Worker.make` with or without an `isolate` layer. */
export interface WorkerBaseOptions<I = never> extends RuntimeOptions {
  /** `Worker.env<Env>(vars?)` declaration: validates vars once per isolate. */
  readonly env?: WorkerEnv<any> | undefined;
  /** `Cache.resource` declarations served by `app.Cached`. */
  readonly caches?: ReadonlyArray<CacheResourceLike<I | WorkerServices>> | undefined;
  /** Custom `Cached` entrypoint handler (e.g. binary R2 block cache via `WorkersCache.makeHandler`) invoked when no `Cache.resource` matches. */
  readonly cached?: FetchHandler<I | WorkerServices> | undefined;
  /** HTTP handler: `Http.serve(...)`, `Http.handler(...)` or `(request) => Effect<Response>`. */
  readonly fetch?: FetchHandler<I | WorkerServices> | undefined;
  /** Queue consumer: `Queue.consumer(...)` / `Queue.batchConsumer(...)` or a plain function. */
  readonly queue?: ((batch: any) => Effect.Effect<void, unknown, I | WorkerServices>) | undefined;
  /** Cron Trigger handler. */
  readonly scheduled?: ((controller: ScheduledControllerLike) => Effect.Effect<void, unknown, I | WorkerServices>) | undefined;
  /** Email Worker handler. */
  readonly email?: ((message: any) => Effect.Effect<void, unknown, I | WorkerServices>) | undefined;
  /** Tail Worker handler. */
  readonly tail?: ((events: ReadonlyArray<any>) => Effect.Effect<void, unknown, I | WorkerServices>) | undefined;
  /** Response for a `fetch` that died or failed unhandled. Default: plain `500`. */
  readonly onDefect?: ((cause: Cause.Cause<unknown>, request: Request) => Response) | undefined;
  /** Call `ctx.passThroughOnException()` and rethrow instead of answering `500`. */
  readonly passThroughOnException?: boolean | undefined;
}

/** Options for `Worker.make` with an isolate layer (`RIn` must be `never`). */
export interface WorkerOptionsWithIsolate<I, IE = never> extends WorkerBaseOptions<I> {
  /** Isolate-scoped services, built synchronously at module load. Must not require anything. */
  readonly isolate: Layer.Layer<I, IE, never>;
}

/** Options for `Worker.make` (with or without an isolate layer). */
export type WorkerOptions<I = never, IE = never> =
  | WorkerOptionsWithIsolate<I, IE>
  | (WorkerBaseOptions<never> & { readonly isolate?: undefined });

/** Constructor of the `Cached` entrypoint (`export const Cached = app.Cached`). */
export interface CachedEntrypointClass {
  new (ctx: any, env: any): { readonly __WORKER_ENTRYPOINT_BRAND: never; fetch(request: Request): Promise<Response> };
}

/** Instance shape of `app.Entrypoint` (a subclassable `WorkerEntrypoint` delegating to `app` + `runRpc`). */
export interface WorkerEntrypointInstance<I = never> {
  /** Cloudflare `Rpc.WorkerEntrypointBranded` structural brand so `Service<MyEntrypoint>` typechecks without `cloudflare:workers`. */
  readonly __WORKER_ENTRYPOINT_BRAND: never;
  readonly ctx: ExecutionContextLike;
  readonly env: any;
  fetch(request: Request): Promise<Response>;
  queue?(batch: any): Promise<void>;
  scheduled?(controller: ScheduledControllerLike): Promise<void>;
  email?(message: any): Promise<void>;
  tail?(events: ReadonlyArray<any>): Promise<void>;
  /** Execute an Effect as a fresh `"rpc"` invocation with stamped `Env` and isolate services. */
  runRpc<A, E>(effect: Effect.Effect<A, E, I | WorkerServices>): Promise<A>;
  /** Execute an Effect as a fresh `"fetch"` invocation with stamped `Env`, `Colo`, `cf-ray`, and isolate services. */
  runFetch<E = never>(request: Request, effect: Effect.Effect<Response, E, I | WorkerServices>): Promise<Response>;
}

/** Subclassable `WorkerEntrypoint` base class exposed as `app.Entrypoint`. */
export interface WorkerEntrypointClass<I = never> {
  new (ctx: any, env: any): WorkerEntrypointInstance<I>;
}

/** What `Worker.make` returns: an `ExportedHandler` plus `Cached` and subclassable `Entrypoint`. */
export interface WorkerApp<I = never> {
  readonly fetch: (request: Request, env: unknown, ctx?: ExecutionContextLike) => Promise<Response>;
  readonly queue?: (batch: any, env: unknown, ctx?: ExecutionContextLike) => Promise<void>;
  readonly scheduled?: (controller: ScheduledControllerLike, env: unknown, ctx?: ExecutionContextLike) => Promise<void>;
  readonly email?: (message: any, env: unknown, ctx?: ExecutionContextLike) => Promise<void>;
  readonly tail?: (events: ReadonlyArray<any>, env: unknown, ctx?: ExecutionContextLike) => Promise<void>;
  /** `WorkerEntrypoint` serving every declared `Cache.resource` at `/c/<version>/<name>/<key>`. */
  readonly Cached: CachedEntrypointClass;
  /** Subclassable `WorkerEntrypoint` delegating `fetch`/`scheduled`/`queue`/`email`/`tail` + `this.runRpc(effect)`. */
  readonly Entrypoint: WorkerEntrypointClass<I>;
  /** The built isolate (non-enumerable). */
  readonly runtime: IsolateRuntime<I>;
}

const noStore = (status: number, body: string): Response =>
  new Response(body, {
    status,
    headers: { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" },
  });

const logUnhandled = (cause: Cause.Cause<unknown>, kind: string): void => {
  console.error({ level: "ERROR", message: `Unhandled ${kind} failure`, cause: Cause.pretty(cause) });
};

/** Build the Worker. Call once at module scope. */
export function make<I, IE = never>(options: WorkerOptionsWithIsolate<I, IE>): WorkerApp<I>;
export function make(options: WorkerBaseOptions<never> & { readonly isolate?: undefined }): WorkerApp<never>;
export function make<I = never, IE = never>(options: WorkerOptions<I, IE>): WorkerApp<I> {
  const envSpec = options.env === undefined ? undefined : envSpecOf(options.env);
  const runtime = buildIsolate(options.isolate as Layer.Layer<any, any, never> | undefined, { ...options, envSpec });

  const resources = new Map<string, CacheResourceHooks<any>>();
  for (const resource of options.caches ?? []) {
    const hooks = resource[CacheResourceId];
    const id = `${hooks.version}/${hooks.name}`;
    if (resources.has(id)) throw new RangeError(`Worker.make: duplicate cache resource "${id}"`);
    hooks.register(runtime.memoryBudget);
    resources.set(id, hooks);
  }

  const fetchFn: FetchFunction<any> | undefined = options.fetch === undefined
    ? undefined
    : isCompilableFetch(options.fetch)
    ? options.fetch[FetchCompileId](runtime.context)
    : options.fetch;

  const cachedFn: FetchFunction<any> | undefined = options.cached === undefined
    ? undefined
    : isCompilableFetch(options.cached)
    ? options.cached[FetchCompileId](runtime.context)
    : options.cached;

  const fetch = async (request: Request, env: unknown, ctx?: ExecutionContextLike): Promise<Response> => {
    if (fetchFn === undefined) return noStore(404, "Not Found");
    const exit = await runInvocation(runtime, { kind: "fetch", env, ctx, request }, fetchFn(request));
    if (Exit.isSuccess(exit)) return exit.value;
    const squashed = Cause.squash(exit.cause);
    if (isPassThrough(squashed)) throw squashed.cause;
    if (options.passThroughOnException) {
      ctx?.passThroughOnException?.();
      throw squashed;
    }
    if (Cause.hasInterruptsOnly(exit.cause) || request.signal?.aborted) return new Response(null, { status: 499 });
    if (options.onDefect !== undefined) return options.onDefect(exit.cause, request);
    logUnhandled(exit.cause, "fetch");
    return noStore(500, "Internal Server Error");
  };

  const serveCached = async (env: unknown, ctx: ExecutionContextLike, request: Request): Promise<Response> => {
    const segments = new URL(request.url).pathname.split("/");
    // ["", "c", version, name, ...key]
    if (segments.length >= 5 && segments[1] === "c") {
      const hooks = resources.get(`${segments[2]}/${segments[3]}`);
      if (hooks !== undefined) {
        if (request.method !== "GET") return noStore(405, "Method Not Allowed");
        let key: string;
        try {
          key = decodeURIComponent(segments.slice(4).join("/"));
        } catch {
          return noStore(400, "Bad Request");
        }
        const exit = await runInvocation(runtime, { kind: "cache", env, ctx, request }, hooks.serve(key, request));
        if (Exit.isSuccess(exit)) return exit.value;
        logUnhandled(exit.cause, "cache");
        return noStore(500, "Internal Server Error");
      }
    }
    if (cachedFn !== undefined) {
      const exit = await runInvocation(runtime, { kind: "cache", env, ctx, request }, cachedFn(request));
      if (Exit.isSuccess(exit)) return exit.value;
      if (Cause.hasInterruptsOnly(exit.cause) || request.signal?.aborted) return new Response(null, { status: 499 });
      logUnhandled(exit.cause, "cache");
      return noStore(500, "Internal Server Error");
    }
    if (request.method !== "GET") return noStore(405, "Method Not Allowed");
    return noStore(404, "Not Found");
  };

  class Cached extends WorkerEntrypoint {
    fetch(request: Request): Promise<Response> {
      return serveCached(this.env, this.ctx, request);
    }
  }

  class Entrypoint extends WorkerEntrypoint {
    fetch(request: Request): Promise<Response> {
      return fetch(request, this.env, this.ctx);
    }

    runRpc<A, E>(effect: Effect.Effect<A, E, I | WorkerServices>): Promise<A> {
      return runInvocationOrThrow(runtime, { kind: "rpc", env: this.env, ctx: this.ctx }, effect);
    }

    runFetch<E = never>(request: Request, effect: Effect.Effect<Response, E, I | WorkerServices>): Promise<Response> {
      return runInvocationOrThrow(runtime, { kind: "fetch", env: this.env, ctx: this.ctx, request }, effect);
    }
  }

  const app: Record<string, unknown> = { fetch };
  const { queue, scheduled, email, tail } = options;
  if (queue !== undefined) {
    const queueHandler = (batch: any, env: unknown, ctx?: ExecutionContextLike) =>
      runInvocationOrThrow(runtime, { kind: "queue", env, ctx }, queue(batch));
    app.queue = queueHandler;
    (Entrypoint.prototype as unknown as Record<string, unknown>).queue = function (this: Entrypoint, batch: any) {
      return queueHandler(batch, this.env, this.ctx);
    };
  }
  if (scheduled !== undefined) {
    const scheduledHandler = (controller: ScheduledControllerLike, env: unknown, ctx?: ExecutionContextLike) =>
      runInvocationOrThrow(runtime, { kind: "cron", env, ctx }, scheduled(controller));
    app.scheduled = scheduledHandler;
    (Entrypoint.prototype as unknown as Record<string, unknown>).scheduled = function (
      this: Entrypoint,
      controller: ScheduledControllerLike,
    ) {
      return scheduledHandler(controller, this.env, this.ctx);
    };
  }
  if (email !== undefined) {
    const emailHandler = (message: any, env: unknown, ctx?: ExecutionContextLike) =>
      runInvocationOrThrow(runtime, { kind: "email", env, ctx }, email(message));
    app.email = emailHandler;
    (Entrypoint.prototype as unknown as Record<string, unknown>).email = function (this: Entrypoint, message: any) {
      return emailHandler(message, this.env, this.ctx);
    };
  }
  if (tail !== undefined) {
    const tailHandler = (events: ReadonlyArray<any>, env: unknown, ctx?: ExecutionContextLike) =>
      runInvocationOrThrow(runtime, { kind: "tail", env, ctx }, tail(events));
    app.tail = tailHandler;
    (Entrypoint.prototype as unknown as Record<string, unknown>).tail = function (
      this: Entrypoint,
      events: ReadonlyArray<any>,
    ) {
      return tailHandler(events, this.env, this.ctx);
    };
  }
  // Non-enumerable: workerd only looks up handler names on the default export.
  Object.defineProperty(app, "Cached", { value: Cached, enumerable: false });
  Object.defineProperty(app, "Entrypoint", { value: Entrypoint, enumerable: false });
  Object.defineProperty(app, "runtime", { value: runtime, enumerable: false });
  return app as unknown as WorkerApp<I>;
}
