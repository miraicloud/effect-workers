// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * `@miraicloud/effect-workers/http`: Effect HTTP (`effect/http`) on `workerd`.
 *
 * `Http.serve(Routes)` differs from `HttpRouter.toWebHandler` in the ways that matter on Workers:
 *
 * - **Synchronous compilation**: the router is built at module load with `Effect.runSync`-style
 *   draining on the shared `MixedScheduler("sync")`; a route layer that suspends throws
 *   `IsolateLayerAsyncError` instead of racing the first request.
 * - **Per-request context for streamed bodies**: `Stream` bodies run with the invocation's context
 *   (its `Env`, `Invocation`, request), not the isolate context (`effect@4.1.5` passes the latter).
 * - **Two-phase scope**: the handler scope closes as soon as the response head is ready, so a
 *   10-minute SSE stream never pins handler resources; work that must outlive the body registers
 *   with `Http.onBodyEnd`, which fires when a `Stream` body *or* a raw `ReadableStream`
 *   pass-through (`Http.r2Response`) has been fully drained or cancelled.
 * - `request.signal` aborts interrupt the handler fiber.
 * - Typed errors map to statuses through an `errors` table, rendered as `application/problem+json`;
 *   defects become a problem `500` (or `ctx.passThroughOnException()`).
 */

import { Cause, Clock, Context, Duration, Effect, Exit, Layer, Option, Redacted, Schema, Scope, Stream } from "effect";
import {
  HttpBody,
  HttpEffect,
  HttpRouter,
  HttpServerRequest,
  HttpServerResponse,
} from "effect/http";
import { CurrentExecutionContext } from "./runtime/engine.ts";
import { IsolateLayerAsyncError } from "./runtime/errors.ts";
import { type CompilableFetch, FetchCompileId, type FetchFunction, isPassThrough, PassThroughId } from "./runtime/protocol.ts";
import { runSyncDraining, scheduler } from "./runtime/scheduler.ts";
import { ServerTiming } from "./runtime/services.ts";

// -----------------------------------------------------------------------------
// Body scope
// -----------------------------------------------------------------------------

/** Scope closed when the response body has been fully sent (or cancelled). */
export class BodyScope extends Context.Service<BodyScope, Scope.Closeable>()("@miraicloud/effect-workers/http/BodyScope") {}

/**
 * Run `finalizer` once the response body has been fully drained or cancelled. For bodies that are
 * not streamed it runs as soon as the response is handed to the runtime.
 */
export const onBodyEnd = <R>(
  finalizer: (exit: Exit.Exit<unknown, unknown>) => Effect.Effect<unknown, never, R>,
): Effect.Effect<void, never, BodyScope | R> =>
  Effect.flatMap(
    Effect.context<R>(),
    (context) =>
      Effect.flatMap(
        Effect.service(BodyScope),
        (scope) => Scope.addFinalizerExit(scope, (exit) => Effect.provideContext(finalizer(exit), context)),
      ),
  );

// -----------------------------------------------------------------------------
// Errors
// -----------------------------------------------------------------------------

/** How one tagged error maps onto an HTTP problem response. */
export type ErrorMapping =
  | number
  | {
    readonly status: number;
    /** Problem `title`; defaults to the error's `_tag`. */
    readonly title?: string;
    /** Optional public `detail`; never derived from the error automatically. */
    readonly detail?: (error: any) => string;
  };

/** Defect handling for `Http.serve` / `Http.handler`. */
export type DefectMode =
  | "problem"
  | "passThrough"
  | ((cause: Cause.Cause<unknown>) => HttpServerResponse.HttpServerResponse);

declare const ProvidesId: unique symbol;

/** Whole-app middleware providing services `P` to the routes (e.g. `D1Session.middleware()`). */
export interface Middleware<P> {
  <E, R>(
    app: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
  ): Effect.Effect<HttpServerResponse.HttpServerResponse, E, Exclude<R, P> | HttpServerRequest.HttpServerRequest>;
  readonly [ProvidesId]?: P;
}

/** Options for `Http.serve` and `Http.handler`. */
export interface ServeOptions<P = never> {
  /** Map typed errors (by `_tag`) to statuses, rendered as `application/problem+json`. */
  readonly errors?: Readonly<Record<string, ErrorMapping>> | undefined;
  /**
   * Defects: `"problem"` (default) answers a problem `500`; `"passThrough"` calls
   * `ctx.passThroughOnException()` and rethrows so the request falls through to the origin.
   */
  readonly onDefect?: DefectMode | undefined;
  /** Emit the invocation's `ServerTiming` metrics as a `Server-Timing` header. Default `false`. */
  readonly serverTiming?: boolean | undefined;
  /** Wraps the whole app, e.g. `D1Session.middleware()`. Header changes are kept. */
  readonly middleware?: Middleware<P> | undefined;
}

const problem = (status: number, title: string, detail?: string): HttpServerResponse.HttpServerResponse =>
  HttpServerResponse.jsonUnsafe(
    { type: "about:blank", title, status, ...(detail !== undefined ? { detail } : {}) },
    { status, contentType: "application/problem+json" },
  );

const tagOf = (u: unknown): string | undefined =>
  typeof u === "object" && u !== null && typeof (u as { readonly _tag?: unknown })._tag === "string"
    ? (u as { readonly _tag: string })._tag
    : undefined;

const withErrorHandling = <E, R>(
  app: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
  options: ServeOptions<any>,
): Effect.Effect<HttpServerResponse.HttpServerResponse, E, R> => {
  const table = options.errors ?? {};
  const mode = options.onDefect ?? "problem";
  return Effect.catchCause(app, (cause) => {
    const failure = Cause.findErrorOption(cause);
    if (Option.isSome(failure)) {
      const tag = tagOf(failure.value);
      const mapping = tag === undefined ? undefined : table[tag];
      if (mapping !== undefined && tag !== undefined) {
        const status = typeof mapping === "number" ? mapping : mapping.status;
        const title = typeof mapping === "number" ? tag : mapping.title ?? tag;
        const detail = typeof mapping === "number" ? undefined : mapping.detail?.(failure.value);
        return Effect.succeed(problem(status, title, detail));
      }
      return Effect.failCause(cause);
    }
    if (!Cause.hasDies(cause) || Cause.hasInterrupts(cause)) return Effect.failCause(cause);
    const defect = Cause.squash(cause);
    if (HttpServerResponse.isHttpServerResponse(defect)) return Effect.failCause(cause);
    if (mode === "passThrough") {
      return Effect.flatMap(Effect.service(CurrentExecutionContext), (ctx) => {
        ctx?.passThroughOnException?.();
        return Effect.die({ [PassThroughId]: true, cause: Cause.squash(cause) });
      });
    }
    if (typeof mode === "function") return Effect.succeed(mode(cause));
    return Effect.as(Effect.logError("Unhandled defect", cause), problem(500, "Internal Server Error"));
  });
};

// -----------------------------------------------------------------------------
// Response conversion with body-end hooks
// -----------------------------------------------------------------------------

const closeScopeLater = (context: Context.Context<never>, scope: Scope.Closeable, exit: Exit.Exit<unknown, unknown>): void => {
  Effect.runForkWith(context)(Scope.close(scope, exit), { scheduler });
};

const isReadableStream = (u: unknown): u is ReadableStream<Uint8Array> =>
  typeof ReadableStream !== "undefined" && u instanceof ReadableStream;

interface NativeStreams {
  readonly FixedLengthStream?: new (length: number) => TransformStream<Uint8Array, Uint8Array>;
  readonly IdentityTransformStream?: new () => TransformStream<Uint8Array, Uint8Array>;
}

/**
 * Wrap a raw body so `onEnd` fires once it has been fully read or cancelled. On `workerd` it pipes
 * through `FixedLengthStream` (keeping `Content-Length`) or `IdentityTransformStream`, whose
 * writes settle only when the reader consumes them; elsewhere it uses a demand-driven
 * `ReadableStream` (`highWaterMark: 0`).
 */
export const withStreamEnd = (
  body: ReadableStream<Uint8Array>,
  onEnd: (exit: Exit.Exit<unknown, unknown>) => void,
  contentLength?: number,
): ReadableStream<Uint8Array> => {
  let ended = false;
  const end = (exit: Exit.Exit<unknown, unknown>): void => {
    if (ended) return;
    ended = true;
    onEnd(exit);
  };
  const native = globalThis as NativeStreams;
  const Native = contentLength !== undefined && native.FixedLengthStream !== undefined
    ? () => new native.FixedLengthStream!(contentLength)
    : native.IdentityTransformStream !== undefined
    ? () => new native.IdentityTransformStream!()
    : undefined;
  if (Native !== undefined) {
    const transform = Native();
    body.pipeTo(transform.writable).then(
      () => end(Exit.void),
      (error) => end(Exit.die(error)),
    );
    return transform.readable;
  }
  const reader = body.getReader();
  return new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        try {
          const chunk = await reader.read();
          if (chunk.done) {
            controller.close();
            end(Exit.void);
          } else {
            controller.enqueue(chunk.value);
          }
        } catch (error) {
          controller.error(error);
          end(Exit.die(error));
        }
      },
      async cancel(reason) {
        end(Exit.interrupt());
        await reader.cancel(reason);
      },
    },
    { highWaterMark: 0 },
  );
};

const toWebResponse = (
  response: HttpServerResponse.HttpServerResponse,
  context: Context.Context<never>,
  request: HttpServerRequest.HttpServerRequest,
  serverTiming: boolean,
): Response => {
  const bodyScope = Context.get(context as Context.Context<BodyScope>, BodyScope);
  const bodyContext = Context.add(context, Scope.Scope, bodyScope) as Context.Context<never>;
  const source = request.source as Request;
  const withoutBody = request.method === "HEAD";
  const closeBody = (exit: Exit.Exit<unknown, unknown>) => closeScopeLater(bodyContext, bodyScope, exit);

  if (serverTiming) {
    const header = Context.getOption(context as Context.Context<ServerTiming>, ServerTiming).pipe(
      Option.flatMap((st) => Option.fromNullishOr(st.header())),
    );
    if (Option.isSome(header)) response = HttpServerResponse.setHeader(response, "server-timing", header.value);
  }

  const body = response.body;
  if (!HttpServerResponse.omitsBody(response, withoutBody)) {
    if (body._tag === "Stream") {
      response = HttpServerResponse.setBody(
        response,
        HttpBody.stream(
          Stream.onExit(body.stream, (exit) => Scope.close(bodyScope, exit)),
          body.contentType,
          body.contentLength,
        ),
      );
      return HttpServerResponse.toWeb(response, { context: bodyContext, signal: source.signal });
    }
    if (body._tag === "Raw" && isReadableStream(body.body)) {
      const lengthHeader = response.headers["content-length"];
      const length = body.contentLength ?? (lengthHeader !== undefined ? Number(lengthHeader) : undefined);
      response = HttpServerResponse.setBody(
        response,
        HttpBody.raw(withStreamEnd(body.body, closeBody, Number.isFinite(length) ? length : undefined), {
          contentType: body.contentType,
          contentLength: body.contentLength,
        }),
      );
      return HttpServerResponse.toWeb(response, { context: bodyContext, signal: source.signal });
    }
  }
  const web = HttpServerResponse.toWeb(response, { withoutBody, context: bodyContext, signal: source.signal });
  closeBody(Exit.void);
  return web;
};

const ResolveId = Symbol.for("@miraicloud/effect-workers/http/resolve");

const makeFetch = (
  app: Effect.Effect<HttpServerResponse.HttpServerResponse, unknown, any>,
  options: ServeOptions<any>,
): FetchFunction<any> => {
  const wrapped = withErrorHandling(options.middleware ? options.middleware(app) : app, options);
  const serverTiming = options.serverTiming === true;
  const handled = HttpEffect.toHandled(wrapped, (request, response) =>
    Effect.withFiber((fiber) => {
      const resolve = (request as unknown as { readonly [ResolveId]: (r: Response) => void })[ResolveId];
      resolve(toWebResponse(response, fiber.context, request, serverTiming));
      return Effect.void;
    }));
  return (request: Request) =>
    Effect.suspend(() => {
      let out: Response | undefined;
      const serverRequest = HttpServerRequest.fromWeb(request);
      (serverRequest as unknown as Record<symbol, unknown>)[ResolveId] = (r: Response) => {
        out = r;
      };
      return handled.pipe(
        Effect.provideService(HttpServerRequest.HttpServerRequest, serverRequest),
        Effect.provideService(BodyScope, Scope.makeUnsafe()),
        Effect.exit,
        Effect.flatMap((exit) => {
          // `toHandled` reports the cause after answering; the answer is what we return,
          // except for pass-through defects, which must reach `Worker.make` to be rethrown.
          if (Exit.isFailure(exit) && isPassThrough(Cause.squash(exit.cause))) return Effect.failCause(exit.cause);
          if (out !== undefined) return Effect.succeed(out);
          return Exit.isFailure(exit) ? Effect.failCause(exit.cause) : Effect.die(new Error("Http: no response"));
        }),
      );
    });
};

// -----------------------------------------------------------------------------
// serve / handler
// -----------------------------------------------------------------------------

type Handled = HttpRouter.Provided | HttpRouter.HttpRouter | BodyScope;

/** Services a router layer needs from the isolate or invocation scope (`P`: provided by middleware). */
export type ServeRequirements<R, P = never> = Exclude<
  | HttpRouter.Request.Only<"Requires", R>
  | HttpRouter.Request.Only<"GlobalRequires", R>
  | HttpRouter.Request.Without<R>,
  Handled | P
>;

/**
 * Serve an `HttpRouter` app (e.g. `HttpRouter.addAll([...])`) from `Worker.make({ fetch })`.
 * The router is compiled synchronously when `Worker.make` runs.
 */
export const serve = <E, R, P = never>(
  routes: Layer.Layer<never, E, R>,
  options: ServeOptions<P> = {},
): CompilableFetch<ServeRequirements<R, P>> => ({
  [FetchCompileId]: (isolate) => {
    const scope = Scope.makeUnsafe();
    const run = runSyncDraining(
      Effect.provideService(HttpRouter.toHttpEffect(routes as Layer.Layer<never, E, any>), Scope.Scope, scope),
      isolate,
    );
    if (run.exit === undefined) {
      run.fiber.interruptUnsafe();
      throw new IsolateLayerAsyncError({ layer: "Http.serve", operation: run.suspendedIn ?? "router compilation" });
    }
    if (Exit.isFailure(run.exit)) throw Cause.squash(run.exit.cause);
    return makeFetch(run.exit.value as Effect.Effect<HttpServerResponse.HttpServerResponse, unknown, any>, options);
  },
});

/**
 * Compile an `HttpRouter` app lazily on first request (synchronously via `runSyncDraining`,
 * cached once per isolate) and return a callable `FetchFunction`.
 *
 * Ideal when a Worker bundles a large `HttpApi`/`HttpRouter` alongside fast-path endpoints
 * (`/healthz`, `OPTIONS`, `/openapi.json`) or a Durable Object whose wakes should not pay router
 * compilation cost, or when composing a router inside a custom `fetch` Effect wrapper.
 */
export const lazy = <E, R, P = never>(
  routes: Layer.Layer<never, E, R>,
  options: ServeOptions<P> = {},
): FetchFunction<ServeRequirements<R, P>> => {
  let compiled: FetchFunction<any> | undefined;
  return (request: Request) =>
    Effect.withFiber((fiber) => {
      if (compiled === undefined) {
        const scope = Scope.makeUnsafe();
        const run = runSyncDraining(
          Effect.provideService(HttpRouter.toHttpEffect(routes as Layer.Layer<never, E, any>), Scope.Scope, scope),
          fiber.context as Context.Context<any>,
        );
        if (run.exit === undefined) {
          run.fiber.interruptUnsafe();
          return Effect.die(
            new IsolateLayerAsyncError({ layer: "Http.lazy", operation: run.suspendedIn ?? "router compilation" }),
          );
        }
        if (Exit.isFailure(run.exit)) return Effect.failCause(run.exit.cause);
        compiled = makeFetch(run.exit.value as Effect.Effect<HttpServerResponse.HttpServerResponse, unknown, any>, options);
      }
      return compiled(request);
    });
};

/**
 * Lightweight tier: a single Effect producing an `HttpServerResponse` (or a Web `Response`) for
 * every request, with the same scope, streaming and error semantics as `Http.serve`.
 */
export const handler = <E, R, P = never>(
  effect: Effect.Effect<HttpServerResponse.HttpServerResponse | Response, E, R>,
  options: ServeOptions<P> = {},
): FetchFunction<Exclude<R, HttpServerRequest.HttpServerRequest | Scope.Scope | BodyScope | P>> =>
  makeFetch(
    Effect.map(effect, (r) => (HttpServerResponse.isHttpServerResponse(r) ? r : HttpServerResponse.raw(r))),
    options,
  );

/**
 * A streamed response whose body may use services (`Env`, `Invocation`, ...). They are read from
 * the invocation's context while the body streams, after the handler scope has closed.
 */
export const stream = <E, R>(
  body: Stream.Stream<Uint8Array, E, R>,
  options?: HttpServerResponse.Options,
): Effect.Effect<HttpServerResponse.HttpServerResponse, never, R> =>
  Effect.succeed(HttpServerResponse.stream(body as Stream.Stream<Uint8Array, E>, options));

// -----------------------------------------------------------------------------
// R2 pass-through
// -----------------------------------------------------------------------------

/** Structural `R2ObjectBody` (or bodiless `R2Object`). */
export interface R2ObjectLike {
  readonly size: number;
  readonly etag?: string;
  readonly httpEtag?: string;
  readonly uploaded?: Date;
  readonly httpMetadata?: {
    readonly contentType?: string;
    readonly contentLanguage?: string;
    readonly contentDisposition?: string;
    readonly contentEncoding?: string;
    readonly cacheControl?: string;
  };
  readonly range?: { readonly offset?: number; readonly length?: number; readonly suffix?: number };
  readonly body?: ReadableStream<Uint8Array>;
}

/** Options for `Http.r2Response`. */
export interface R2ResponseOptions {
  /** Extra headers (e.g. `cache-control`). */
  readonly headers?: Readonly<Record<string, string>>;
  /** Status when the object has no body (e.g. a failed `onlyIf` precondition). Default `304`. */
  readonly bodilessStatus?: number;
}

const resolveRange = (obj: R2ObjectLike): { readonly start: number; readonly end: number } | undefined => {
  const range = obj.range;
  if (range === undefined) return undefined;
  if (range.suffix !== undefined) {
    const length = Math.min(range.suffix, obj.size);
    return { start: obj.size - length, end: obj.size - 1 };
  }
  const start = range.offset ?? 0;
  const length = range.length ?? obj.size - start;
  if (start === 0 && length >= obj.size) return undefined;
  return { start, end: Math.min(obj.size, start + length) - 1 };
};

/**
 * Stream an R2 object straight through: `Content-Length`, `ETag`, `Content-Type` and
 * `206 Partial Content` / `Content-Range` preserved, with a body-end hook (`Http.onBodyEnd`).
 */
export const r2Response = (obj: R2ObjectLike, options: R2ResponseOptions = {}): HttpServerResponse.HttpServerResponse => {
  const headers: Record<string, string> = { "accept-ranges": "bytes" };
  const meta = obj.httpMetadata;
  if (meta?.contentType !== undefined) headers["content-type"] = meta.contentType;
  if (meta?.contentLanguage !== undefined) headers["content-language"] = meta.contentLanguage;
  if (meta?.contentDisposition !== undefined) headers["content-disposition"] = meta.contentDisposition;
  if (meta?.contentEncoding !== undefined) headers["content-encoding"] = meta.contentEncoding;
  if (meta?.cacheControl !== undefined) headers["cache-control"] = meta.cacheControl;
  const etag = obj.httpEtag ?? (obj.etag !== undefined ? `"${obj.etag}"` : undefined);
  if (etag !== undefined) headers.etag = etag;
  if (obj.uploaded !== undefined) headers["last-modified"] = obj.uploaded.toUTCString();
  Object.assign(headers, options.headers);
  if (obj.body === undefined) {
    return HttpServerResponse.empty({ status: options.bodilessStatus ?? 304, headers });
  }
  const range = resolveRange(obj);
  const length = range === undefined ? obj.size : range.end - range.start + 1;
  headers["content-length"] = String(length);
  if (range !== undefined) headers["content-range"] = `bytes ${range.start}-${range.end}/${obj.size}`;
  return HttpServerResponse.raw(obj.body, {
    status: range === undefined ? 200 : 206,
    headers,
    contentLength: length,
    ...(meta?.contentType !== undefined ? { contentType: meta.contentType } : {}),
  });
};

// -----------------------------------------------------------------------------
// D1 Sessions bookmark adapter
// -----------------------------------------------------------------------------

/** Anything with a D1 Sessions bookmark (`D1DatabaseSession`). */
export interface D1SessionLike {
  getBookmark(): string | null;
}

/** The request's D1 Sessions bookmark (`x-d1-bookmark` in, latest bookmark out). */
export interface D1SessionService {
  /** Inbound bookmark, or the fallback constraint (`"first-unconstrained"`). */
  readonly bookmark: string;
  /** Track a session; its latest bookmark is sent back on the response. */
  readonly use: <S extends D1SessionLike>(session: S) => S;
}

const BOOKMARK = /^[\w.:-]{1,512}$/;

/** D1 Sessions bookmark round-trip for read-your-writes across requests. */
export class D1Session extends Context.Service<D1Session, D1SessionService>()("@miraicloud/effect-workers/http/D1Session") {
  /**
   * Middleware reading the inbound bookmark header and emitting the tracked session's
   * `getBookmark()` on the response: `Http.serve(Routes, { middleware: D1Session.middleware() })`.
   */
  static readonly middleware = (header = "x-d1-bookmark", fallback = "first-unconstrained"): Middleware<D1Session> =>
  <E, R>(
    app: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
  ): Effect.Effect<HttpServerResponse.HttpServerResponse, E, Exclude<R, D1Session> | HttpServerRequest.HttpServerRequest> =>
    Effect.flatMap(Effect.service(HttpServerRequest.HttpServerRequest), (request) => {
      const inbound = request.headers[header.toLowerCase()];
      let tracked: D1SessionLike | undefined;
      const service: D1SessionService = {
        bookmark: inbound !== undefined && BOOKMARK.test(inbound) ? inbound : fallback,
        use: (session) => {
          tracked = session;
          return session;
        },
      };
      return Effect.map(Effect.provideService(app, D1Session, service), (response) => {
        const bookmark = tracked?.getBookmark();
        return bookmark ? HttpServerResponse.setHeader(response, header, bookmark) : response;
      });
    });

  /** Open `db.withSession(bookmark)` for this request and track it. */
  static readonly session = <S extends D1SessionLike>(
    db: { withSession(constraintOrBookmark?: string): S },
  ): Effect.Effect<S, never, D1Session> =>
    Effect.map(Effect.service(D1Session), (s) => s.use(db.withSession(s.bookmark)));
}

// -----------------------------------------------------------------------------
// Opinionated Web Response & CORS helpers
// -----------------------------------------------------------------------------

/** Standard header input accepted by Web `Response` helpers (zero DOM lib dependency). */
export type HttpHeadersInput = Headers | ReadonlyArray<readonly [string, string]> | Readonly<Record<string, string>>;

/** Allowlist of permitted request origins for dynamic CORS reflection. */
export type AllowedOrigins = ReadonlyArray<string> | ReadonlySet<string> | ((origin: string) => boolean);

/** Options for CORS headers & preflight responses. */
export interface CorsOptions {
  /** Static `Access-Control-Allow-Origin`. Default `"*"` (ignored when `allowedOrigins` is set). */
  readonly origin?: string | undefined;
  /**
   * Dynamic allowlist of permitted `Origin` values (array, `Set`, or predicate).
   * Used by `corsForRequest`, `preflightForRequest`, and `withCorsForRequest`.
   */
  readonly allowedOrigins?: AllowedOrigins | undefined;
  /** `Access-Control-Allow-Methods`. Default `"GET, HEAD, POST, OPTIONS"`. */
  readonly methods?: string | undefined;
  /** `Access-Control-Allow-Headers`. Default `"authorization, x-api-key, content-type"`. */
  readonly headers?: string | undefined;
  /** `Access-Control-Expose-Headers`. Default `"*"`. */
  readonly exposeHeaders?: string | undefined;
  /** Optional `Access-Control-Max-Age` in seconds (preflight defaults to `86400`). */
  readonly maxAge?: number | undefined;
  /** Emit `Access-Control-Allow-Credentials: true` when `true` (never combined with `*`). */
  readonly credentials?: boolean | undefined;
}

/** Default permissive public API CORS headers. */
export const DEFAULT_CORS_HEADERS: Readonly<Record<string, string>> = {
  "access-control-allow-origin": "*",
  "access-control-allow-methods": "GET, HEAD, POST, OPTIONS",
  "access-control-allow-headers": "authorization, x-api-key, content-type",
  "access-control-expose-headers": "*",
};

const isOriginAllowed = (origin: string, allowedOrigins: AllowedOrigins): boolean => {
  if (typeof allowedOrigins === "function") return allowedOrigins(origin) === true;
  if (Array.isArray(allowedOrigins)) return allowedOrigins.includes(origin);
  return (allowedOrigins as ReadonlySet<string>).has(origin);
};

const mergeVaryHeader = (existing: string | null | undefined, values: ReadonlyArray<string>): string => {
  const out: string[] = [];
  const seen = new Set<string>();
  const add = (raw: string): void => {
    const token = raw.trim();
    if (token.length === 0) return;
    const key = token.toLowerCase();
    if (seen.has(key)) return;
    seen.add(key);
    out.push(token);
  };
  if (existing !== null && existing !== undefined) {
    for (const part of existing.split(",")) add(part);
  }
  for (const v of values) {
    for (const part of v.split(",")) add(part);
  }
  return out.join(", ");
};

/** Build a CORS header record from defaults + optional overrides. */
export const corsHeaders = (options?: CorsOptions): Record<string, string> => {
  const credentials = options?.credentials === true;
  const rawOrigin = options?.origin ?? DEFAULT_CORS_HEADERS["access-control-allow-origin"]!;
  const allowOrigin = credentials && rawOrigin === "*" ? undefined : rawOrigin;
  return {
    ...(allowOrigin !== undefined ? { "access-control-allow-origin": allowOrigin } : {}),
    "access-control-allow-methods": options?.methods ?? DEFAULT_CORS_HEADERS["access-control-allow-methods"]!,
    "access-control-allow-headers": options?.headers ?? DEFAULT_CORS_HEADERS["access-control-allow-headers"]!,
    "access-control-expose-headers": options?.exposeHeaders ?? DEFAULT_CORS_HEADERS["access-control-expose-headers"]!,
    ...(options?.maxAge !== undefined ? { "access-control-max-age": String(options.maxAge) } : {}),
    ...(credentials && allowOrigin !== undefined ? { "access-control-allow-credentials": "true" } : {}),
  };
};

/**
 * Build request-aware CORS headers with dynamic `Origin` allowlist matching and `Vary: Origin`.
 *
 * Security invariants:
 * - Never emits `Access-Control-Allow-Origin: *` when `credentials: true`.
 * - Reflects the request `Origin` only when matched by `allowedOrigins` (omits
 *   `Access-Control-Allow-Origin` and `Access-Control-Allow-Credentials` when unmatched).
 * - Always emits `Vary: Origin` so caches do not poison responses across origins.
 */
export const corsForRequest = (request: Request, options?: CorsOptions): Record<string, string> => {
  const credentials = options?.credentials === true;
  const reqOrigin = request.headers.get("origin")?.trim();
  let allowOrigin: string | undefined;

  if (options?.allowedOrigins !== undefined) {
    if (reqOrigin && reqOrigin !== "*" && isOriginAllowed(reqOrigin, options.allowedOrigins)) {
      allowOrigin = reqOrigin;
    }
  } else {
    const candidate = options?.origin ?? DEFAULT_CORS_HEADERS["access-control-allow-origin"]!;
    if (!(credentials && candidate === "*")) {
      allowOrigin = candidate;
    }
  }

  return {
    ...(allowOrigin !== undefined ? { "access-control-allow-origin": allowOrigin } : {}),
    "access-control-allow-methods": options?.methods ?? DEFAULT_CORS_HEADERS["access-control-allow-methods"]!,
    "access-control-allow-headers": options?.headers ?? DEFAULT_CORS_HEADERS["access-control-allow-headers"]!,
    "access-control-expose-headers": options?.exposeHeaders ?? DEFAULT_CORS_HEADERS["access-control-expose-headers"]!,
    ...(options?.maxAge !== undefined ? { "access-control-max-age": String(options.maxAge) } : {}),
    ...(credentials && allowOrigin !== undefined ? { "access-control-allow-credentials": "true" } : {}),
    vary: "Origin",
  };
};

/** Answer an `OPTIONS` CORS preflight with `204 No Content`. */
export const preflight = (options?: CorsOptions): Response =>
  new Response(null, {
    status: 204,
    headers: corsHeaders({ maxAge: 86400, ...options }),
  });

/** Answer an `OPTIONS` CORS preflight for a specific `Request` (reflecting allowed `Origin` + `Vary: Origin`). */
export const preflightForRequest = (request: Request, options?: CorsOptions): Response =>
  new Response(null, {
    status: 204,
    headers: corsForRequest(request, { maxAge: 86400, ...options }),
  });

const applyHeaders = (target: Headers, extra: HttpHeadersInput | undefined): void => {
  if (extra === undefined) return;
  if (extra instanceof Headers) {
    extra.forEach((value, key) => {
      target.set(key, value);
    });
  } else if (Array.isArray(extra)) {
    for (const [key, value] of extra) {
      target.set(key, value);
    }
  } else {
    for (const [key, value] of Object.entries(extra)) {
      target.set(key, value);
    }
  }
};

const resolveCors = (cors: boolean | CorsOptions | undefined): Record<string, string> | undefined => {
  if (cors === undefined || cors === false) return undefined;
  return cors === true ? corsHeaders() : corsHeaders(cors);
};

/** Attach CORS headers to any Web `Response` without mutating the original response object. */
export const withCors = (response: Response, options?: CorsOptions): Response => {
  const headers = new Headers(response.headers);
  applyHeaders(headers, corsHeaders(options));
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
};

/**
 * Attach request-aware CORS headers to any Web `Response` without mutating the original response,
 * preserving and merging any existing `Vary` header values (e.g. `Accept` → `Accept, Origin`).
 */
export const withCorsForRequest = (request: Request, response: Response, options?: CorsOptions): Response => {
  const headers = new Headers(response.headers);
  const existingVary = headers.get("vary");
  const cors = corsForRequest(request, options);
  const { vary: _vary, ...rest } = cors;
  applyHeaders(headers, rest);
  headers.set("vary", mergeVaryHeader(existingVary, ["Origin"]));
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
};

/** Options for `Http.json`. */
export interface JsonResponseOptions {
  readonly status?: number;
  readonly headers?: HttpHeadersInput;
  readonly cacheControl?: string;
  readonly cors?: boolean | CorsOptions;
}

/** Build a UTF-8 JSON `Response` with optional CORS and `Cache-Control` headers. */
export const json = (body: unknown, options: JsonResponseOptions = {}): Response => {
  const headers = new Headers({ "content-type": "application/json; charset=utf-8" });
  applyHeaders(headers, resolveCors(options.cors));
  if (options.cacheControl !== undefined) headers.set("cache-control", options.cacheControl);
  applyHeaders(headers, options.headers);
  return new Response(JSON.stringify(body), {
    status: options.status ?? 200,
    headers,
  });
};

/** Options for `Http.text`. */
export interface TextResponseOptions {
  readonly status?: number;
  readonly headers?: HttpHeadersInput;
  /** Defaults to `"no-store"`. */
  readonly cacheControl?: string;
  readonly cors?: boolean | CorsOptions;
}

/** Build a UTF-8 plain-text `Response` (defaults to `Cache-Control: no-store`). */
export const text = (body: string, options: TextResponseOptions = {}): Response => {
  const headers = new Headers({
    "content-type": "text/plain; charset=utf-8",
    "cache-control": options.cacheControl ?? "no-store",
  });
  applyHeaders(headers, resolveCors(options.cors));
  applyHeaders(headers, options.headers);
  return new Response(body, {
    status: options.status ?? 200,
    headers,
  });
};

/** Options for `Http.errorJson`. */
export interface ErrorJsonOptions {
  readonly details?: Record<string, unknown>;
  readonly headers?: HttpHeadersInput;
  readonly cors?: boolean | CorsOptions;
}

/** Build a standardized `{ _tag, error, message, details? }` JSON error `Response` (`cache-control: no-store`). */
export const errorJson = (
  status: number,
  tag: string,
  message: string,
  options: ErrorJsonOptions = {},
): Response =>
  json(
    {
      _tag: tag,
      error: tag,
      message,
      ...(options.details !== undefined ? { details: options.details } : {}),
    },
    {
      status,
      cacheControl: "no-store",
      ...(options.cors !== undefined ? { cors: options.cors } : {}),
      ...(options.headers !== undefined ? { headers: options.headers } : {}),
    },
  );

/** Build a standardized `405 MethodNotAllowed` JSON response with an `Allow` header. */
export const methodNotAllowed = (
  allow: string,
  options: Omit<ErrorJsonOptions, "details"> = {},
): Response => {
  const headers = new Headers();
  applyHeaders(headers, options.headers);
  headers.set("allow", allow);
  return errorJson(405, "MethodNotAllowed", `Allowed methods: ${allow}`, {
    ...options,
    headers,
  });
};

/** Strip the body of a `Response` for `HEAD` requests while preserving status and headers. */
export const headOf = (response: Response): Response =>
  new Response(null, { status: response.status, headers: response.headers });

const secretTextEncoder = new TextEncoder();
const secretTextDecoder = new TextDecoder();

/**
 * Constant-time UTF-8 string comparison for secrets and Bearer tokens.
 * Does not short-circuit on length mismatch (compares up to `max(a.length, b.length)` bytes).
 */
export const timingSafeEqual = (a: string, b: string): boolean => {
  const ab = secretTextEncoder.encode(a);
  const bb = secretTextEncoder.encode(b);
  const maxLen = Math.max(ab.byteLength, bb.byteLength);
  let diff = ab.byteLength ^ bb.byteLength;
  for (let i = 0; i < maxLen; i++) {
    diff |= (ab[i] ?? 0) ^ (bb[i] ?? 0);
  }
  return diff === 0;
};

/** Extract the trimmed token from an `Authorization: Bearer <token>` header, or `undefined`. */
export const bearerToken = (request: Request): string | undefined => {
  const auth = request.headers.get("authorization");
  if (!auth) return undefined;
  const m = /^Bearer\s+(\S+)$/i.exec(auth.trim());
  return m ? m[1] : undefined;
};

/**
 * Verify a presented secret against an expected secret in constant time, enforcing a minimum
 * expected secret length (default `1`) so misconfigured/empty secrets fail closed.
 */
export const verifySecret = (
  presented: string | null | undefined,
  expected: string | undefined,
  minLength = 1,
): boolean => {
  if (!expected || expected.length < minLength || !presented) return false;
  return timingSafeEqual(presented, expected);
};

// -----------------------------------------------------------------------------
// Zero-dep Web Crypto HMAC-SHA256 signed payload/header auth helpers
// -----------------------------------------------------------------------------

/** Failure reasons for `Http.signHmacPayload` and `Http.verifyHmacPayload`. */
export type HmacAuthErrorReason =
  | "Malformed"
  | "InvalidSignature"
  | "Expired"
  | "NotYetValid"
  | "InvalidPayload"
  | "CryptoError";

/** Typed error produced by `Http.signHmacPayload` and `Http.verifyHmacPayload`. */
export class HmacAuthError extends Schema.TaggedError<HmacAuthError>()(
  "@miraicloud/effect-workers/HmacAuthError",
  {
    reason: Schema.Literals([
      "Malformed",
      "InvalidSignature",
      "Expired",
      "NotYetValid",
      "InvalidPayload",
      "CryptoError",
    ]),
    message: Schema.String,
  },
) {}

/** Secret accepted by `Http.signHmacPayload` and `Http.verifyHmacPayload`. */
export type HmacSecret = string | Redacted.Redacted<string> | Uint8Array;

/** Options for `Http.signHmacPayload`. */
export interface SignHmacPayloadOptions {
  /** Optional time-to-live; embeds `exp = iat + ttl` into the signed envelope. */
  readonly ttl?: Duration.Input | undefined;
}

/** Options for `Http.verifyHmacPayload`. */
export interface VerifyHmacPayloadOptions {
  /** Maximum tolerated clock skew for future `iat` and `exp` grace. Default `0`. */
  readonly maxSkew?: Duration.Input | undefined;
  /** Maximum accepted token age (`now - iat > maxAge + maxSkew` → `"Expired"`). */
  readonly maxAge?: Duration.Input | undefined;
}

const copyBytes = (bytes: Uint8Array): Uint8Array<ArrayBuffer> => {
  const out = new Uint8Array(bytes.byteLength);
  out.set(bytes);
  return out;
};

const secretToBytes = (secret: HmacSecret): Effect.Effect<Uint8Array<ArrayBuffer>, HmacAuthError> =>
  Effect.suspend(() => {
    const raw = secret instanceof Uint8Array
      ? secret
      : Redacted.isRedacted(secret)
      ? secretTextEncoder.encode(Redacted.value(secret))
      : secretTextEncoder.encode(secret);
    if (raw.byteLength === 0) {
      return Effect.fail(new HmacAuthError({ reason: "CryptoError", message: "HMAC secret must not be empty" }));
    }
    return Effect.succeed(copyBytes(raw));
  });

const importHmacKey = (
  keyBytes: Uint8Array<ArrayBuffer>,
  usage: "sign" | "verify",
): Effect.Effect<CryptoKey, HmacAuthError> =>
  Effect.tryPromise({
    try: () => crypto.subtle.importKey("raw", keyBytes, { name: "HMAC", hash: "SHA-256" }, false, [usage]),
    catch: (err) =>
      new HmacAuthError({
        reason: "CryptoError",
        message: err instanceof Error ? err.message : String(err),
      }),
  });

/**
 * Encode `payload` with `schema` (JSON codec), stamp `iat` (and optional `exp` from `ttl`) using
 * Effect `Clock`, and sign with Web Crypto HMAC-SHA256 into a compact `<b64url(envelope)>.<b64url(sig)>` token.
 */
export const signHmacPayload = <A, I>(
  schema: Schema.Codec<A, I, never, never>,
  payload: A,
  secret: HmacSecret,
  options?: SignHmacPayloadOptions,
): Effect.Effect<string, HmacAuthError> =>
  Effect.gen(function* () {
    const codec = Schema.toCodecJson(schema);
    const encoded = yield* Schema.encodeUnknownEffect(codec)(payload).pipe(
      Effect.mapError((err) => new HmacAuthError({ reason: "InvalidPayload", message: err.message })),
    );
    const keyBytes = yield* secretToBytes(secret);
    const iat = yield* Clock.currentTimeMillis;
    let exp: number | undefined;
    if (options?.ttl !== undefined) {
      const ttlMs = Duration.toMillis(Duration.fromInputUnsafe(options.ttl));
      if (!Number.isFinite(ttlMs) || ttlMs < 0) {
        return yield* Effect.fail(
          new HmacAuthError({ reason: "InvalidPayload", message: "ttl must be a finite non-negative duration" }),
        );
      }
      exp = iat + ttlMs;
    }
    const envelope = exp !== undefined ? { p: encoded, iat, exp } : { p: encoded, iat };
    const bodyB64 = toBase64Url(secretTextEncoder.encode(JSON.stringify(envelope)));
    const key = yield* importHmacKey(keyBytes, "sign");
    const sigBuf = yield* Effect.tryPromise({
      try: () => crypto.subtle.sign("HMAC", key, copyBytes(secretTextEncoder.encode(bodyB64))),
      catch: (err) =>
        new HmacAuthError({
          reason: "CryptoError",
          message: err instanceof Error ? err.message : String(err),
        }),
    });
    const sigB64 = toBase64Url(new Uint8Array(sigBuf));
    return `${bodyB64}.${sigB64}`;
  });

/**
 * Verify a `<b64url(envelope)>.<b64url(sig)>` HMAC-SHA256 token produced by `signHmacPayload`.
 * Supports single secrets or key-rotation arrays (`string | Redacted<string> | Uint8Array`),
 * constant-time `crypto.subtle.verify`, Effect `Clock` expiry/skew/maxAge checks, and `Schema` decoding.
 */
export const verifyHmacPayload = <A, I>(
  schema: Schema.Codec<A, I, never, never>,
  token: string,
  secretOrSecrets: HmacSecret | ReadonlyArray<HmacSecret>,
  options?: VerifyHmacPayloadOptions,
): Effect.Effect<A, HmacAuthError> =>
  Effect.gen(function* () {
    if (typeof token !== "string") {
      return yield* Effect.fail(new HmacAuthError({ reason: "Malformed", message: "Token must be a string" }));
    }
    const parts = token.trim().split(".");
    if (parts.length !== 2 || !parts[0] || !parts[1]) {
      return yield* Effect.fail(
        new HmacAuthError({ reason: "Malformed", message: "Token must have <payload>.<signature> format" }),
      );
    }
    const [bodyB64, sigB64] = parts;
    const bodyBytes = fromBase64Url(bodyB64);
    const sigBytes = fromBase64Url(sigB64);
    if (bodyBytes === undefined || sigBytes === undefined || sigBytes.byteLength === 0) {
      return yield* Effect.fail(new HmacAuthError({ reason: "Malformed", message: "Invalid base64url token encoding" }));
    }

    const secrets: ReadonlyArray<HmacSecret> = Array.isArray(secretOrSecrets)
      ? secretOrSecrets
      : [secretOrSecrets as HmacSecret];
    if (secrets.length === 0) {
      return yield* Effect.fail(new HmacAuthError({ reason: "CryptoError", message: "No HMAC secrets provided" }));
    }

    const dataBytes = copyBytes(secretTextEncoder.encode(bodyB64));
    const sigCopy = copyBytes(sigBytes);
    let verified = false;
    for (const candidate of secrets) {
      const keyBytes = yield* secretToBytes(candidate);
      const key = yield* importHmacKey(keyBytes, "verify");
      const ok = yield* Effect.tryPromise({
        try: () => crypto.subtle.verify("HMAC", key, sigCopy, dataBytes),
        catch: (err) =>
          new HmacAuthError({
            reason: "CryptoError",
            message: err instanceof Error ? err.message : String(err),
          }),
      });
      if (ok) {
        verified = true;
        break;
      }
    }
    if (!verified) {
      return yield* Effect.fail(
        new HmacAuthError({ reason: "InvalidSignature", message: "HMAC signature verification failed" }),
      );
    }

    let parsed: unknown;
    try {
      parsed = JSON.parse(secretTextDecoder.decode(bodyBytes));
    } catch {
      return yield* Effect.fail(new HmacAuthError({ reason: "Malformed", message: "Signed envelope is not valid JSON" }));
    }
    if (
      typeof parsed !== "object" ||
      parsed === null ||
      Array.isArray(parsed) ||
      !Object.hasOwn(parsed, "p") ||
      typeof (parsed as { readonly iat?: unknown }).iat !== "number" ||
      !Number.isFinite((parsed as { readonly iat: number }).iat)
    ) {
      return yield* Effect.fail(new HmacAuthError({ reason: "Malformed", message: "Signed envelope is missing iat or payload" }));
    }
    const rawExp = (parsed as { readonly exp?: unknown }).exp;
    if (rawExp !== undefined && (typeof rawExp !== "number" || !Number.isFinite(rawExp))) {
      return yield* Effect.fail(new HmacAuthError({ reason: "Malformed", message: "Signed envelope has invalid exp" }));
    }

    const iat = (parsed as { readonly iat: number }).iat;
    const exp = rawExp as number | undefined;
    const now = yield* Clock.currentTimeMillis;
    const skewMs = options?.maxSkew !== undefined
      ? Math.max(0, Duration.toMillis(Duration.fromInputUnsafe(options.maxSkew)))
      : 0;

    if (iat > now + skewMs) {
      return yield* Effect.fail(
        new HmacAuthError({ reason: "NotYetValid", message: `Token iat (${iat}) is in the future relative to ${now}` }),
      );
    }
    if (exp !== undefined && now > exp + skewMs) {
      return yield* Effect.fail(
        new HmacAuthError({ reason: "Expired", message: `Token expired at ${exp} (now=${now})` }),
      );
    }
    if (options?.maxAge !== undefined) {
      const maxAgeMs = Duration.toMillis(Duration.fromInputUnsafe(options.maxAge));
      if (now - iat > maxAgeMs + skewMs) {
        return yield* Effect.fail(
          new HmacAuthError({ reason: "Expired", message: `Token exceeded maxAge (${maxAgeMs} ms)` }),
        );
      }
    }

    const codec = Schema.toCodecJson(schema);
    return yield* Schema.decodeUnknownEffect(codec)((parsed as { readonly p: unknown }).p).pipe(
      Effect.mapError((err) => new HmacAuthError({ reason: "InvalidPayload", message: err.message })),
    );
  });

/** Return `true` when `request` asks for a WebSocket upgrade (`Upgrade: websocket`). */
export const isWebSocketUpgrade = (request: Request): boolean =>
  (request.headers.get("upgrade") ?? "").toLowerCase() === "websocket";

/** Options for `Http.upgradeWebSocket`. */
export interface UpgradeWebSocketOptions {
  /** Call `server.accept()` before returning (default `true`; pass `false` when using `ctx.acceptWebSocket` Hibernation). */
  readonly accept?: boolean;
  /** Set `server.binaryType` (default `"arraybuffer"`). */
  readonly binaryType?: "arraybuffer" | "blob";
  /** Optional extra headers on the `101 Switching Protocols` response (e.g. `Sec-WebSocket-Protocol`). */
  readonly headers?: HttpHeadersInput;
}

/** Result of `Http.upgradeWebSocket`. */
export interface UpgradedWebSocket<WS = WebSocket> {
  readonly client: WS;
  readonly server: WS;
  readonly response: Response;
}

/**
 * Create a Cloudflare `WebSocketPair`, configure `server` (`accept()` + `binaryType: "arraybuffer"` by default),
 * and build the `101 Switching Protocols` response holding `client`.
 */
export const upgradeWebSocket = <WS = WebSocket>(
  options: UpgradeWebSocketOptions = {},
): UpgradedWebSocket<WS> => {
  const Pair = (globalThis as { readonly WebSocketPair?: new () => { 0: WS; 1: WS } }).WebSocketPair;
  if (Pair === undefined) {
    throw new TypeError("Http.upgradeWebSocket: WebSocketPair is not available in this runtime");
  }
  const pair = new Pair();
  const client = pair[0];
  const server = pair[1];
  const srv = server as unknown as { accept?: () => void; binaryType?: string };
  if (options.accept !== false && typeof srv.accept === "function") {
    srv.accept();
  }
  const binaryType = options.binaryType ?? "arraybuffer";
  try {
    srv.binaryType = binaryType;
  } catch {
    // ignore runtimes where binaryType is read-only
  }
  const headers = options.headers !== undefined ? new Headers() : undefined;
  if (headers !== undefined) applyHeaders(headers, options.headers);
  const init: ResponseInit & { webSocket: WS } =
    headers !== undefined ? { status: 101, webSocket: client, headers } : { status: 101, webSocket: client };
  return {
    client,
    server,
    response: new Response(null, init),
  };
};

/** Extract a zero-copy `Uint8Array` view from a binary WebSocket message payload (`ArrayBuffer` or `ArrayBufferView`). */
export const frameToBytes = (data: unknown): Uint8Array | undefined => {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  return undefined;
};

import { CacheControl, fromBase64Url, toBase64Url } from "./cache/workers.ts";
import {
  ServiceBinding,
  ServiceBindingError,
  type ServiceBindingFetchOptions,
  type ServiceFetcherLike,
} from "./runtime/service-binding.ts";
export { CacheControl, ServiceBinding, ServiceBindingError, type ServiceBindingFetchOptions, type ServiceFetcherLike };

/** Alias for `ServiceBinding.fetch` — forward an HTTP request to a Cloudflare Service Binding. */
export const forward = ServiceBinding.fetch;

/** Effect HTTP for `workerd`. */
export const Http = {
  serve,
  lazy,
  handler,
  stream,
  r2Response,
  onBodyEnd,
  withStreamEnd,
  corsHeaders,
  corsForRequest,
  preflight,
  preflightForRequest,
  withCors,
  withCorsForRequest,
  json,
  text,
  errorJson,
  methodNotAllowed,
  headOf,
  timingSafeEqual,
  bearerToken,
  verifySecret,
  signHmacPayload,
  verifyHmacPayload,
  forward,
  isWebSocketUpgrade,
  upgradeWebSocket,
  frameToBytes,
} as const;
