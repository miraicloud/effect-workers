# @miraicloud/effect-workers

[![CI](https://github.com/miraicloud/effect-workers/actions/workflows/ci.yml/badge.svg)](https://github.com/miraicloud/effect-workers/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Effect v4](https://img.shields.io/badge/Effect-v4-black.svg)](https://effect.website)

**An opinionated Effect v4 framework for Cloudflare Workers — zero runtime dependencies.**

Peer-depends only on `effect >=4.1.5 <5`, requires zero `@cloudflare/workers-types` dependency, ships pure ESM + `.d.ts`, and loads natively in Bun and Node without `cloudflare:workers`.

---

## Why `effect-workers`?

Cloudflare's `workerd` runtime violates core assumptions that Node/Bun Effect setups rely on. `@miraicloud/effect-workers` solves the real `workerd ↔ Effect` hazards once:

- **Synchronous isolate scheduler (`MixedScheduler("sync")`)**: `workerd` tears down request-owned timers when a request ends. Every fiber runs on one shared synchronous isolate scheduler so effects never stall or orphan across invocations.
- **3-scope lifecycle (Isolate / Object / Request)**:
  - **Isolate scope** (`Layer<I, E, never>`): built synchronously at module load. Async suspension throws `IsolateLayerAsyncError` naming the offending span/operation, and `RIn = never` stops request services from leaking in at compile time.
  - **Object scope** (Durable Objects): built once per instance inside `ctx.blockConcurrencyWhile` with a 15 s default timeout (`ObjectScopeTimeout`, leaving headroom under Cloudflare's 30 s cap).
  - **Request / Invocation scope**: assembled per invocation as a plain `Context` — zero per-request `Layer` / `MemoMap` overhead.
- **Stamped `Worker.env` Proxy**: validates string vars/secrets once per isolate (WeakMap keyed by `env`, redacting raw values in `EnvValidationError`), installs `ConfigProvider.fromUnknown(env)`, and wraps bindings in an invocation-stamped `Proxy` that eagerly throws `CrossRequestIoError { binding, builtFor, usedIn }` if a binding leaks across invocations.
- **Native Tiered Workers Cache (`exports.Cached`), never `caches.default`**: `Cache.resource` and `WorkersCache` run through Cloudflare's native Tiered Workers Cache (`exports.Cached` + `cross_version_cache: true`), normalize `ctx.props` (`ctx.exports.Cached({ props: {} })`), and round-trip typed domain errors (like `404 NotFound`) with `Cache-Control: no-store` without double-loading origin.
- **Two-phase HTTP streaming scope**: `Http.serve` / `Http.lazy` / `Http.handler` compile routers synchronously, keep the invocation's `Context` alive during `Stream` body pulls (`Http.stream`), and decouple handler scope (closes once headers are ready) from body completion (`BodyScope` / `Http.onBodyEnd`, firing after both Effect `Stream` bodies and raw `ReadableStream` pass-throughs like `Http.r2Response` drain or cancel).

### Subpaths at a Glance

| Subpath | Exports |
| --- | --- |
| `@miraicloud/effect-workers` | `Worker.make` (`fetch`/`queue`/`scheduled`/`email`/`tail`, `.Cached`, `.Entrypoint`), `Worker.env`, `Invocation`, `WaitUntil`, `Budget`, `CacheContext`, `ServiceBinding`, `MemoryBudget`, `Colo`, `ServerTiming`, `WorkersLogger`, `RpcExit`, `IsolateScheduler` |
| `@miraicloud/effect-workers/http` | `Http.serve`, `Http.lazy`, `Http.handler`, `Http.stream`, `Http.onBodyEnd`, `Http.r2Response`, `D1Session`, `BodyScope`, `CacheControl`, `ServiceBinding` / `Http.forward`, dynamic allowlist CORS (`corsForRequest`/`preflightForRequest`/`withCorsForRequest`), Web Crypto HMAC-SHA256 auth (`signHmacPayload`/`verifyHmacPayload`), JSON/error, constant-time secret auth, and WebSocket upgrade helpers |
| `@miraicloud/effect-workers/cache` | `Cache.resource`, `MemoryCache` (byte-budgeted SIEVE L1 + `isolate` + `*Sync` + `budget` + `SizeOf`), `WorkersCache` (native Tiered Workers Cache L2 + `makeHandler` with `tags`/`cdnCacheControl`/`vary` + `layerTest`), `TieredCache`, `Codec` |
| `@miraicloud/effect-workers/queue` | `Queue.consumer`, `Queue.batchConsumer`, `Queue.sendBatch`, `Queue.retryDelaySeconds` |
| `@miraicloud/effect-workers/rate-limit` | `RateLimit.check`, `RateLimit.enforce`, `RateLimited` over Cloudflare's rate limiting binding |
| `@miraicloud/effect-workers/durable-object` | `DurableObject.make`, `DurableObject.stub` & `DurableObject.namedStub` (`jurisdiction` + `locationHint`), `DurableObjectState`, `Hibernation`, `Alarms` |
| `@miraicloud/effect-workers/entrypoint` | `Entrypoint.make`, `Entrypoint.props`, `Entrypoint.cached`, `EntrypointProps`, `Rpc.define`/`method`/`implement`/`stub`, `Workflow.make`, `Step` |
| `@miraicloud/effect-workers/testing` | `WorkerTest.make` (`TestClock`, `drainWaitUntil`, in-memory `ctx.exports.Cached` + `ctx.cache` purge/invalidate simulator), `DurableObjectTest.make` (in-memory SQLite + `transactionSync` + KV + `TestClock` alarms + `connectWebSocket` / `sendWebSocketMessage`), `TestWebSocket`, `TestExecutionContext` |

---

## Install & Wrangler Setup

```bash
bun add @miraicloud/effect-workers effect
# or
npm install @miraicloud/effect-workers effect
```

Generate your Worker's `Cloudflare.Env` types with `wrangler types` — `Worker.env<Cloudflare.Env>()` consumes them directly with no hand-maintained binding wrappers.

To enable Tiered Workers Cache on `app.Cached`, configure `exports.Cached` in `wrangler.jsonc`:

```jsonc
{
  "$schema": "node_modules/wrangler/config-schema.json",
  "name": "my-worker",
  "main": "src/index.ts",
  "compatibility_date": "2025-11-17",
  "exports": {
    "Cached": {
      "cache": {
        "enabled": true,
        "cross_version_cache": true
      }
    }
  }
}
```

> **TypeScript circularity tip**: when `wrangler types` generates `Cloudflare.Env` referencing your exported `Cached` entrypoint, explicitly annotate the export using `CachedEntrypointClass`:
>
> ```ts
> import { type CachedEntrypointClass, Worker } from "@miraicloud/effect-workers";
>
> export const Cached: CachedEntrypointClass = app.Cached;
> ```
>
> This breaks circular type inference between `Cloudflare.Env` and `app.Cached`.

> **Local pnpm checkout tip (`file:` vs `link:`)**: when testing a local checkout of `@miraicloud/effect-workers` from a pnpm workspace running a newer `effect` minor (e.g. `effect@4.2.x`), always use pnpm's **`file:`** protocol rather than `link:`:
>
> ```json
> "@miraicloud/effect-workers": "file:../effect-workers"
> ```
>
> `link:` symlinks directly to the repo's own `node_modules/effect` devDependency, causing TypeScript to see two `effect` instances and fail with `Property '[NodeInspectSymbol]' is missing in type 'Effect<...>'`. `file:` copies/hardlinks the package while isolating `peerDependencies` to your workspace's single `effect` version.

---

## Quick Start

```ts
// src/index.ts — `Cloudflare.Env` generated by `wrangler types`
import { Effect, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { type CachedEntrypointClass, WaitUntil, Worker } from "@miraicloud/effect-workers";
import { Cache } from "@miraicloud/effect-workers/cache";
import { Http } from "@miraicloud/effect-workers/http";

const Product = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  price: Schema.Number,
});

class NotFound extends Schema.TaggedError<NotFound>()("NotFound", {
  id: Schema.String,
}) {}

const Env = Worker.env<Cloudflare.Env>({
  ADMIN_TOKEN: Schema.String,
});

// Declared once: owns L1 SIEVE store + L2 `/c/v1/products/:key` + typed 404 round-trip
const Products = Cache.resource("products", {
  schema: Product,
  errors: { NotFound: { schema: NotFound, status: 404 } },
  l1: { maxBytes: 8 * 1024 * 1024, ttl: "30 seconds", swr: "5 minutes" },
  l2: { ttl: "5 minutes" },
  load: (id: string) =>
    Effect.gen(function* () {
      const { DB } = yield* Env;
      const row = yield* Effect.tryPromise(() =>
        DB.withSession("first-unconstrained")
          .prepare("SELECT id, name, price FROM products WHERE id = ?")
          .bind(id)
          .first(),
      );
      if (!row) return yield* new NotFound({ id });
      return yield* Schema.decodeUnknownEffect(Product)(row);
    }),
});

const Routes = HttpRouter.addAll([
  HttpRouter.route(
    "GET",
    "/products/:id",
    Effect.gen(function* () {
      const { id } = yield* HttpRouter.schemaPathParams(Schema.Struct({ id: Schema.String }));
      const { DB } = yield* Env;
      const { value, tier } = yield* Products.get(id);
      yield* WaitUntil.fork(
        Effect.tryPromise(() =>
          DB.prepare("UPDATE stats SET views = views + 1 WHERE id = ?").bind(id).run(),
        ),
      );
      return yield* HttpServerResponse.json(value, { headers: { "x-cache": tier } });
    }),
  ),
  HttpRouter.route(
    "GET",
    "/media/:key",
    Effect.gen(function* () {
      const { key } = yield* HttpRouter.schemaPathParams(Schema.Struct({ key: Schema.String }));
      const req = yield* HttpServerRequest.HttpServerRequest;
      const { MEDIA } = yield* Env;
      const obj = yield* Effect.tryPromise(() =>
        MEDIA.get(key, { range: (req.source as Request).headers }),
      );
      if (!obj || !("body" in obj)) return yield* new NotFound({ id: key });
      return Http.r2Response(obj);
    }),
  ),
]);

const app = Worker.make({
  env: Env,
  caches: [Products],
  fetch: Http.serve(Routes, { errors: { NotFound: 404 }, serverTiming: true }),
});

export default app;
export const Cached: CachedEntrypointClass = app.Cached;
```

---

## Modules

### Core Runtime (`@miraicloud/effect-workers`)

- **`Worker.make(options)`**: wires `isolate` (`Layer<I, E, never>`), `env`, `caches`, custom `cached` fallback handler, `fetch`, `queue`, `scheduled`, `email`, `tail`, `onDefect`, and `passThroughOnException`. Returns an `ExportedHandler` plus:
  - `app.Cached` (`CachedEntrypointClass`): serves every `Cache.resource` at `/c/<version>/<name>/:key` and falls back to `options.cached` when provided.
  - `app.Entrypoint` (`WorkerEntrypointClass`): subclassable `WorkerEntrypoint` (with structural `__WORKER_ENTRYPOINT_BRAND`) delegating `fetch`/`queue`/`scheduled`/`email`/`tail` and exposing `this.runRpc(effect)` and `this.runFetch(request, effect)` for custom RPC methods.
- **`Worker.env<TEnv>(varsSchema?)`**: validates vars/secrets once per isolate, installs `ConfigProvider.fromUnknown(env)`, and stamps every binding per invocation (`CrossRequestIoError`).
- **Invocation services**:
  - `Invocation`: `{ id, kind, startedAt, deadline, ray? }`
  - `WaitUntil`: `WaitUntil.fork(effect)` (timeout-bounded, defect-isolated) and `WaitUntil.toCallback` for bridging Promise APIs.
  - `Budget`: wall-clock deadline (`remainingMillis`, `checkDeadline`) and subrequest ceiling (`subrequest()`, `used()`) failing with `BudgetExceeded`.
  - `CacheContext`: first-class `ctx.cache` invocation service (`CacheContext.purge({ tags, pathPrefixes, purgeEverything })`, `CacheContext.invalidate(...)`, `CacheContext.available`) failing with typed `CachePurgeError` (`"Unavailable" | "InvalidOptions" | "RuntimeError"`).
  - `ServiceBinding`: `ServiceBinding.fetch(fetcher, request, { name?, desc?, mergeServerTiming?, signal?, countSubrequest? })` (also re-exported from `./http` and aliased as `Http.forward`) — accounts for `Budget.subrequest()`, records `ServerTiming`, optionally merges upstream `Server-Timing`, and maps transport failures to `ServiceBindingError`.
  - `MemoryBudget`: isolate-wide strictly non-queuing `MemoryBudget.tryAdmit(bytes)` with scoped release, time-boxed backstop (`maxHold`), and shared L1 cache reservations (`MemoryBudget.caches`).
  - `Colo`: `Option.fromNullishOr(request.cf?.colo)` with zero subrequests.
  - `ServerTiming`: per-invocation `ServerTiming.record` / `ServerTiming.measure`, plus pure helpers `ServerTiming.timed(effect)` → `[value, elapsedMs]`, `ServerTiming.parse(header)` (parses upstream `Server-Timing` headers), `ServerTiming.format`, `ServerTiming.merge`, `ServerTiming.append`, and `ServerTiming.withResponse`.
  - `WorkersLogger`: structured JSON logs carrying `invocation.id`, `kind`, `ray`, and `colo`.

### HTTP (`@miraicloud/effect-workers/http`)

- **Routers & handlers**:
  - `Http.serve(Routes, options?)`: compiles `HttpRouter` synchronously at module load. Maps `request.signal` aborts to fiber interruption, renders tagged errors (`errors`) and defects as RFC 9457 `application/problem+json` (or `onDefect: "passThrough"`), and emits `Server-Timing` when `serverTiming: true`.
  - `Http.lazy(Routes, options?)`: compiles `HttpRouter` lazily on first request (synchronously, cached once per isolate) — ideal alongside fast-path endpoints (`/healthz`, `OPTIONS`, `/openapi.json`) or Durable Objects that should not pay router compilation on cold wake.
  - `Http.handler(effect, options?)`: lightweight single-Effect handler producing an `HttpServerResponse` or Web `Response`.
- **Streaming & R2**:
  - `Http.stream(body, options?)`: streams an Effect `Stream` while keeping the invocation's `Context` (`Env`, `Invocation`, ...) available to stream pulls.
  - `Http.onBodyEnd(finalizer)` / `BodyScope` / `Http.withStreamEnd`: runs cleanup when either an Effect `Stream` or a raw `ReadableStream` finishes or cancels.
  - `Http.r2Response(obj, options?)`: zero-copy R2 pass-through preserving `Content-Length`, `ETag`, `Content-Type`, `206 Partial Content` / `Content-Range`, and `304` for bodiless precondition misses.
- **D1 Sessions**: `D1Session.middleware(header?, fallback?)` + `D1Session.session(db)` round-trip `x-d1-bookmark` for read-your-writes consistency.
- **Web Response, CORS, Auth & WebSocket helpers**:
  - Responses & static CORS: `Http.corsHeaders(opts?)`, `Http.preflight(opts?)`, `Http.withCors(res, opts?)`, `Http.json(body, opts?)`, `Http.text(body, opts?)`, `Http.errorJson(status, tag, msg, opts?)`, `Http.methodNotAllowed(allow, opts?)`, `Http.headOf(res)`, and `CacheControl` (`immutable`, `noStore`, `public(maxAge, { mustRevalidate?, sMaxAge?, ... })`).
  - Dynamic allowlist CORS: `Http.corsForRequest(req, { allowedOrigins, credentials?, ... })`, `Http.preflightForRequest(req, opts?)`, and `Http.withCorsForRequest(req, res, opts?)` — accepts `ReadonlyArray<string> | ReadonlySet<string> | ((origin: string) => boolean)`, never emits `Access-Control-Allow-Origin: *` with `credentials: true`, omits `Access-Control-Allow-Origin` when unmatched, and always merges `Origin` into `Vary` (case-insensitive dedup).
  - Constant-time & HMAC-SHA256 auth: `Http.verifySecret(presented, expected, minLength?)`, `Http.bearerToken(request)`, `Http.timingSafeEqual(a, b)`, plus zero-dep Web Crypto `Http.signHmacPayload(schema, payload, secret, { ttl? })` and `Http.verifyHmacPayload(schema, token, secretOrSecrets, { maxSkew?, maxAge? })` (supporting `string | Redacted<string> | Uint8Array`, key-rotation secret arrays, Effect `Clock` expiry/skew checks, `Schema` decode, and typed `HmacAuthError`).
  - Service Binding forwarding: `Http.forward` (`ServiceBinding.fetch`).
  - WebSockets: `Http.isWebSocketUpgrade(request)`, `Http.upgradeWebSocket(opts?)`, `Http.frameToBytes(data)`.

```ts
const apiFetch = Http.lazy(ApiRoutes, { errors: { NotFound: 404 }, serverTiming: true });

const app = Worker.make({
  env: Env,
  fetch: (request) => {
    const url = new URL(request.url);
    if (request.method === "OPTIONS") return Effect.succeed(Http.preflight());
    if (url.pathname === "/healthz") return Effect.succeed(Http.json({ ok: true }, { cors: true }));
    if (url.pathname.startsWith("/admin/")) {
      return Effect.flatMap(Env, ({ ADMIN_TOKEN }) =>
        Http.verifySecret(Http.bearerToken(request), ADMIN_TOKEN, 16)
          ? apiFetch(request)
          : Effect.succeed(Http.errorJson(401, "Unauthorized", "Invalid token", { cors: true })),
      );
    }
    return apiFetch(request);
  },
});
```

### Two-Tier Caching (`@miraicloud/effect-workers/cache`)

- **`Cache.resource(name, { schema, errors?, l1?, l2?, version?, load })`**: single pull-through declaration. Auto-registers its L1 SIEVE store in `Worker.make`'s `MemoryBudget`, serves `/c/<version>/<name>/:key` on `app.Cached`, normalizes `ctx.props` via `ctx.exports.Cached({ props: {} })`, round-trips declared errors with `Cache-Control: no-store` without running `load` twice, and records `ServerTiming`.
- **`MemoryCache`** (byte-budgeted SIEVE L1):
  - `MemoryCache.isolate(opts)`: module-scoped isolate store with `coalesce: "none"` enforced statically; refuses to store `Response`, `Request`, Streams, or `Promise` values.
  - `MemoryCache.make(opts)`, `MemoryCache.budget(totalBytes)`, `MemoryCache.Tag<K, V>(id)`, `MemoryCache.layer(store)`, `SizeOf` (`bytes`, `utf8`, `jsonEstimate`, `constant`), and `onEvict(key, value, reason)` (`"capacity" | "expired" | "predicate"`).
  - Zero-overhead `*Sync` hot-path API: `getSync`, `peekSync`, `hasSync`, `keysSync`, `entriesSync`, `setSync`, `deleteSync`, `pruneExpiredSync`, `evictWhileSync`, `clearSync`, `setMaxBytesSync`, and `statsSync`.
- **`WorkersCache`** (native Tiered Workers Cache L2):
  - Outer service: `WorkersCache.make` / `WorkersCache.layer(fetcher, config?)` / `WorkersCache.layerTest(handler)` / `WorkersCache.layerPassthrough`, supporting deterministic sorted query URLs, `AbortSignal` forwarding (`signal`), and SHA-256 synthetic-`GET` caching for `POST` bodies `≤ 6 144 B` (with automatic `POST` bypass above the limit).
  - Inner `Cached` entrypoint handler: `WorkersCache.makeHandler({ version, allowPaths, resolve, onError, shouldCache, defaultPolicy })` enforcing route/version allowlisting, SHA-256 payload integrity, `Cache-Control` (`maxAge`, `sMaxAge`, `mustRevalidate`, `immutable`, `staleWhileRevalidate`), `Cache-Tag` (`tags`), `Cloudflare-CDN-Cache-Control` (`cdnCacheControl`), explicit `Vary` (`vary`), forced `no-store` (clearing `Cache-Tag` and `Cloudflare-CDN-Cache-Control`) on non-200 or `shouldCache === false`, and header hygiene.
- **`TieredCache` & `Codec`**: composable look-aside L1 → L2 → origin (`TieredCacheOriginError` prevents double-loads on non-200 `Cached` answers) and typed byte codecs (`Codec.bytes`, `Codec.text`, `Codec.json(schema)`).

### Queues (`@miraicloud/effect-workers/queue`)

- **`Queue.consumer`** / **`Queue.batchConsumer`**: Schema body decoding (decode failures route directly to `onPoison`), bounded `concurrency`, `Schedule`-driven `retry: { when, delay }` → `message.retry({ delaySeconds })` (clamped to Cloudflare's 12 h `MAX_RETRY_DELAY_SECONDS`), `onPoison: "ack-and-log" | { deadLetter }`, and first-call-wins settlement.
- **`Queue.sendBatch(queue, bodies, { schema?, contentType?, delaySeconds? })`**: encodes and chunks batches automatically to stay within Cloudflare's `≤ 100` messages, `≤ 256 KB` per call, and `≤ 128 KB` per message limits.

### Rate limiting (`@miraicloud/effect-workers/rate-limit`)

- **`RateLimit.check(limiter, { key, delta?, onFailure? })`**: whether the caller named by `key` is within the binding's limit. A limiter that fails is logged and allows the call (`onFailure: "deny"` refuses it).
- **`RateLimit.enforce(limiter, { key, delta?, periodSeconds?, onFailure? })`**: goes on within the limit, else fails with `RateLimited` (`retryAfterSeconds`).

```ts
yield* RateLimit.enforce(env.ORDER_LIMITER, { key: `order:${userId}`, periodSeconds: 60 });
```

Key on a stable id rather than an IP address, which many people can share. The platform's counts are approximate and kept apart in each Cloudflare location: use a Durable Object for a strict limit, and a WAF rate limiting rule to stop requests before they invoke the Worker.

### Durable Objects (`@miraicloud/effect-workers/durable-object`)

- **`DurableObject.make({ env?, isolate?, object?, objectTimeout?, rpc?, fetch?, hibernation?, alarms?, alarm?, onDefect? })`**:
  - Builds the **Object scope** once per instance inside `ctx.blockConcurrencyWhile` (tolerating partial/omitted unit-test `ctx` fakes cleanly when `blockConcurrencyWhile` is absent, with default `objectTimeout: "15 seconds"` → `ObjectScopeTimeout`), with access to `DurableObjectState`, raw `Env`, and `MemoryBudget`.
  - Structurally branded (`__DURABLE_OBJECT_BRAND`) so `DurableObjectNamespace<MyDO>` typechecks without importing `cloudflare:workers`.
  - Supports Schema-typed `rpc` methods returning `RpcExit` envelopes, `fetch`, WebSocket `hibernation`, SQLite-multiplexed `alarms` or a raw single-handler `alarm`, plus `this.runRpc(effect)`, `this.runFetch(request, effect)`, and `this.runAlarm(effect)` when subclassing `DurableObject.make(...)`.
- **`DurableObject.stub(targetOrNamespace, rpc, name?, { locationHint?, jurisdiction? })`**: typed `RpcExit` caller returning `Effect<A, E | RpcDefect>`.
- **`DurableObject.namedStub(namespace, name, { locationHint?, jurisdiction? })`**: resolves `namespace.jurisdiction?(...).get(idFromName(name), { locationHint })` with optional Cloudflare hard `jurisdiction` (`"eu"`, `"fedramp"`) and `locationHint`.
- **`Hibernation`**: `Hibernation.handlers` (Schema-validated frames, `autoResponse`, `accept`, `getWebSockets`, and a 3rd `HibernationContext<A>` callback arg `{ attachment, setAttachment, serialize, deserialize, state: HibernationState, getWebSockets }` that avoids circular TS7022 self-references and provides non-optional `getWebSockets`), `Hibernation.attachment`, `Hibernation.serializeAttachment`, `Hibernation.deserializeAttachment`, and `Hibernation.getWebSockets(tag?)`.
- **`Alarms`**: SQLite-backed named alarm multiplexer (`Alarms.handlers`, `Alarms.schedule`, `Alarms.cancel`, `Alarms.list`) over the Durable Object's single `storage.setAlarm`, with per-alarm retries and backoff.

### Entrypoints & Workflows (`@miraicloud/effect-workers/entrypoint`)

- **`Entrypoint.make({ env?, isolate?, props?, rpc?, fetch? })`**: builds a `WorkerEntrypoint` class with Schema-decoded `EntrypointProps` (`Entrypoint.props(schema)`) and `RpcExit` RPC methods.
- **`Rpc.define` / `Rpc.method` / `Rpc.implement` / `Rpc.stub`**: share a schema-only RPC contract across Workers and call it through Service Bindings or `ctx.exports` with typed `Effect<A, E | RpcDefect>`.
- **`Entrypoint.cached(options)`**: shorthand for `Worker.make(options).Cached` when deploying a dedicated cache Worker.
- **`Workflow.make({ env?, isolate?, params?, result?, run })`**: builds a `WorkflowEntrypoint` with `Step.do` (canonical JSON Schema encode before persistence and decode on replay), `Step.sleep`, `Step.sleepUntil`, and `Step.waitForEvent`.

---

## Testing (`@miraicloud/effect-workers/testing`)

Pair fast, deterministic unit tests in Bun/Node (`WorkerTest`) with end-to-end `workerd` integration tests (`@cloudflare/vitest-pool-workers`):

### 1. Fast Deterministic Unit Tests (`WorkerTest` + `TestClock`)

```ts
import { expect, test } from "bun:test";
import { WorkerTest } from "@miraicloud/effect-workers/testing";

test("caches products and round-trips 404 with a single origin load", async () => {
  const w = WorkerTest.make(app, { bindings: { DB: fakeDb } });

  const first = await w.fetch("https://shop.test/products/p1");
  expect(first.headers.get("x-cache")).toBe("origin");

  // Deterministic TestClock — zero wall-clock sleep
  await w.adjust("31 seconds");
  await w.drainWaitUntil();

  const missing = await w.fetch("https://shop.test/products/missing");
  expect(missing.status).toBe(404);
  expect(w.cached().originCalls).toBe(2);
});
```

`WorkerTest.make` drives every invocation (`fetch`, `queue`, `scheduled`, `email`, `tail`) on a shared `TestClock`, collects `ctx.waitUntil` promises (`drainWaitUntil()`), simulates `ctx.exports.Cached` (honoring `Cloudflare-CDN-Cache-Control`, `s-maxage`, `stale-while-revalidate`, `no-store`, `cf-cache-status`, `age`, and props-keyed isolation), and wires `ctx.cache` (`purge({ tags, pathPrefixes, purgeEverything })` + `invalidate(...)` with `ETag`/`304` `REVALIDATED` support) directly against the in-memory cache store.

`DurableObjectTest.make(MyDO, { env?, bindings?, sql?, id?, storage?, now? })` drives `DurableObject.make` classes (and subclasses) in both Bun (`bun:sqlite`) and Node 22.5+/24 (`node:sqlite`) with real in-memory SQLite (`SqlStorage` + `SqlStorageCursor` + `storage.transactionSync` with `BEGIN IMMEDIATE` / `SAVEPOINT` rollback), full in-memory KV storage (`get`/`put`/`delete`/`list`/`deleteAll`), serialized `blockConcurrencyWhile`, `drainWaitUntil()`, `TestClock`-driven alarms (`triggerAlarm()`, `adjust()`), and WebSocket Hibernation (`TestWebSocket`, `connectWebSocket({ tags?, attachment? })`, `sendWebSocketMessage`, `acceptWebSocket`/`getWebSockets`/`setWebSocketAutoResponse`).

### 2. Real `workerd` Integration Tests (`@cloudflare/vitest-pool-workers`)

Because `@miraicloud/effect-workers` resolves `#cloudflare-workers` to the real `cloudflare:workers` module under the `workerd` export condition, your `Worker.make`, `DurableObject.make`, `Entrypoint.make`, and `Workflow.make` exports run directly inside `@cloudflare/vitest-pool-workers` against real Miniflare D1, R2, Queues, and SQLite Durable Objects — no test shims required.

---

## Runtime Compatibility (`#cloudflare-workers`)

`@miraicloud/effect-workers` uses a conditional subpath import (`#cloudflare-workers`) in `package.json`:

- Under Wrangler / esbuild / Vitest Workers pool (`workerd` condition), `app.Cached`, `app.Entrypoint`, `DurableObject.make`, `Entrypoint.make`, and `Workflow.make` extend the real `WorkerEntrypoint`, `DurableObject`, and `WorkflowEntrypoint` from `cloudflare:workers`.
- Under Bun and Node, they extend lightweight structural stand-ins so your entire Worker and unit test suite run natively without `cloudflare:workers`.

---

## Contributing & Security

- See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup and Cloudflare Workers invariants.
- See [SECURITY.md](SECURITY.md) for private vulnerability reporting and built-in security boundaries.
- See [CHANGELOG.md](CHANGELOG.md) for release notes.

## License

MIT — Copyright (c) 2026 Studio Mirai, LLC. See [LICENSE](LICENSE).
