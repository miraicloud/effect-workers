# Changelog

All notable changes to `@miraicloud/effect-workers` are documented in this file.

## 1.2.0

- **`./rate-limit`** (new): Cloudflare's rate limiting binding (`ratelimits`) as Effects.
  - `RateLimit.check(limiter, { key, delta?, onFailure? })` answers whether a caller is within the limit. A limiter that fails is logged and allows the call, unless `onFailure: "deny"`.
  - `RateLimit.enforce(limiter, { key, periodSeconds?, ... })` fails with a typed `RateLimited` (`retryAfterSeconds`). Neither the error nor the log carries the key.
- **`./testing`**:
  - Added `TestRateLimiter`, an exact in-memory limiter with the platform's counting rules and no clock (`nextPeriod()`).

## 1.1.1

- **`./durable-object`**, **`./entrypoint`**:
  - Fixed `DurableObject.stub` and `Rpc.stub` failing with `The RPC receiver does not implement the method "call"` on real RPC stubs in workerd (#10).

## 1.1.0

- **`./durable-object`**:
  - Added `transactionSync<T>(closure: () => T): T` to `DurableObjectStorageLike` for atomic SQLite Durable Object transactions (#7).
  - Added `HibernationContext<A>` (`attachment`, `setAttachment`, `serialize`, `deserialize`, `state: HibernationState`, `getWebSockets`) as the 3rd callback argument to `Hibernation.handlers` (`onMessage`, `onClose`, `onError`, `onInvalid`), eliminating circular `TS7022` self-reference errors on attachment helpers and providing non-optional `getWebSockets` typing (#8).
  - Added `Hibernation.getWebSockets(tag?)` and `handlers.getWebSockets(tag?)` Effect helpers for non-optional WebSocket fan-out across RPC, `fetch`, and alarm handlers (#8).
- **`./testing`**:
  - Implemented `TestDurableObjectStorage.transactionSync<T>(closure)` backed by `bun:sqlite` and `node:sqlite` `BEGIN IMMEDIATE` / `SAVEPOINT` transactions with full rollback on thrown errors, nested savepoint support, and `TypeError` + rollback on async/Promise-returning closures (#7).
  - Exported `TestWebSocket` (plus `DurableObjectTest.webSocket`) and added `harness.connectWebSocket({ tags?, attachment?, ws? })` and `harness.sendWebSocketMessage(ws, data)` on `DurableObjectTest` with automatic TypeScript 5.9 `Uint8Array` / `ArrayBufferView` → `ArrayBuffer` slicing, `autoResponse` handling, and active `getWebSockets()` cleanup on close (#9).

## 1.0.0

First stable release of `@miraicloud/effect-workers` (MIT licensed, npm OIDC Trusted Publishing with provenance).

- **`.` (Core runtime)**:
  - Exposed `ExecutionContextLike.cache` (`CacheContextLike`) and added first-class `CacheContext` invocation service (`CacheContext.purge`, `CacheContext.invalidate`, `CacheContext.available`) with typed `CachePurgeError` (`"Unavailable" | "InvalidOptions" | "RuntimeError"`).
  - Added `ServiceBinding.fetch` and `ServiceBindingError` (also re-exported from `./http` and aliased as `Http.forward`) with automatic `Budget.subrequest()` accounting, `ServerTiming.timed` recording, optional upstream `Server-Timing` merging (`mergeServerTiming`), and `AbortSignal` forwarding.
- **`./cache`**:
  - Extended `WorkersCachePolicy` and `WorkersCacheControl` (`CacheControlOptions`) with `mustRevalidate`, `tags` (`Cache-Tag`), `cdnCacheControl` (`Cloudflare-CDN-Cache-Control`), and `vary` (`Vary`, explicitly preserved after default header stripping).
  - Cleared `Cloudflare-CDN-Cache-Control` and `Cache-Tag` on uncacheable responses and updated `WorkersCache.layerTest` to honor `Cloudflare-CDN-Cache-Control` precedence.
- **`./http`**:
  - Added allowlist-based dynamic `Origin` CORS helpers (`AllowedOrigins`, `Http.corsForRequest`, `Http.preflightForRequest`, `Http.withCorsForRequest`) enforcing no `*` with `credentials: true` and always merging `Origin` into `Vary` (case-insensitive dedup).
  - Added zero-dep Web Crypto HMAC-SHA256 signed payload/header auth helpers (`Http.signHmacPayload`, `Http.verifyHmacPayload`, `HmacAuthError`) supporting `string | Redacted<string> | Uint8Array`, key-rotation secret arrays, Effect `Clock` expiry/skew/`maxAge` checks, and Effect `Schema` encoding/decoding.
- **`./durable-object`**:
  - Guarded `blockConcurrencyWhile`, `setWebSocketAutoResponse`, and `waitUntil` in `DurableObject.make` so partial or omitted `ctx` fakes work cleanly in unit tests, and logged clear diagnostics when object-scope initialization fails.
  - Added `jurisdiction?: string` support (`ns.jurisdiction(j)` before `idFromName` + `get`) alongside `locationHint` on `DurableObject.namedStub` and `DurableObject.stub`.
- **`./testing`**:
  - Wired simulated `ctx.cache` (`purge` + `invalidate` with `Cache-Tag` / `pathPrefixes` / `purgeEverything` and `ETag`/`304` `REVALIDATED` support) into `WorkerTest.make`.
  - Added `DurableObjectTest.make` (and `DurableObjectTest.sqlite`) with zero-leak in-memory SQLite (`bun:sqlite` in Bun, `node:sqlite` in Node >=22.5), full in-memory KV storage, serialized `blockConcurrencyWhile`, `drainWaitUntil()`, `TestClock`-driven `triggerAlarm()` / `adjust()`, and WebSocket Hibernation support.
- **Docs**:
  - Documented the pnpm `file:` vs `link:` local linking gotcha for Effect v4 peer dependency deduplication in `README.md` and `CONTRIBUTING.md`.

## 0.1.0

Initial public release (MIT licensed).

- **`.` (Core runtime & 3-scope engine)**:
  - `Worker.make` producing a Cloudflare `ExportedHandler` (`fetch`, `queue`, `scheduled`, `email`, `tail`), `app.Cached` (`CachedEntrypointClass`, serving `caches` resources and optional custom `cached` handler), and a subclassable `app.Entrypoint` (`WorkerEntrypoint` with structural `__WORKER_ENTRYPOINT_BRAND`, `runRpc`, and `runFetch`).
  - Synchronous isolate scope (`Layer<I, E, never>`) on a shared `MixedScheduler("sync")`; async suspension throws `IsolateLayerAsyncError` naming the offending span/operation.
  - `Worker.env<TEnv>(varsSchema?)`: single source of truth from `wrangler types`, per-isolate var validation (WeakMap, never leaking values in `EnvValidationError`), `ConfigProvider.fromUnknown(env)`, and an invocation-stamped `Proxy` raising `CrossRequestIoError` on cross-invocation binding leaks.
  - Per-invocation `Invocation`, lazy timeout-bounded `WaitUntil` (`WaitUntil.fork`, `WaitUntil.toCallback`), `Budget` (wall-clock deadline + subrequest ceiling), strictly non-queuing isolate `MemoryBudget.tryAdmit` with scoped release and time-boxed backstop, `Colo`, `WorkersLogger`, `RpcExit` / `RpcDefect`, and `ServerTiming` (`record`, `measure`, `timed`, `format`, `parse`, `merge`, `append`, `withResponse`).
  - `#cloudflare-workers` conditional subpath import so `workerd` uses genuine `cloudflare:workers` base classes while Bun and Node load natively.
- **`./http` (`Http`, `D1Session`, `BodyScope`, `CacheControl`)**:
  - `Http.serve` (synchronous module-load router compilation), `Http.lazy` (lazy first-request router compilation cached per isolate), and `Http.handler` with `request.signal` abort → interruption, RFC 9457 `application/problem+json` error/defect rendering (plus `onDefect: "passThrough"`), and `Server-Timing` emission.
  - Fixes both `effect@4.1.5` streaming hazards on `workerd`: per-request `Context` propagation for `Stream` bodies (`Http.stream`) and two-phase scope lifetime (`BodyScope` / `Http.onBodyEnd` / `Http.withStreamEnd`) covering both `Stream` bodies and raw `ReadableStream` pass-throughs.
  - `Http.r2Response` (`Content-Length`, `ETag`, `Content-Type`, `206`/`Content-Range`, `304`), `D1Session.middleware` / `D1Session.session`, and Web Response / CORS / Auth / WebSocket helpers (`corsHeaders`, `preflight`, `withCors`, `json`, `text`, `errorJson`, `methodNotAllowed`, `headOf`, `timingSafeEqual`, `bearerToken`, `verifySecret`, `isWebSocketUpgrade`, `upgradeWebSocket`, `frameToBytes`).
- **`./cache` (`Cache`, `MemoryCache`, `WorkersCache`, `TieredCache`, `Codec`)**:
  - Pull-through `Cache.resource` unifying isolate L1 SIEVE (auto-registered in `Worker.make`'s `MemoryBudget`), L2 `/c/<version>/<name>/:key` via `ctx.exports.Cached({ props: {} })`, typed domain error round-trips (`no-store`, zero double-query on `404`), and `ServerTiming`.
  - Byte-budgeted SIEVE `MemoryCache` (`make`, `isolate` enforcing `coalesce: "none"`, `budget`, `Tag`, `layer`, `SizeOf`, `onEvict`, plus zero-overhead `*Sync` methods including `pruneExpiredSync` and `evictWhileSync`).
  - Native Tiered Workers Cache `WorkersCache` (`make`, `layer`, `layerTest`, `layerPassthrough`, `makeHandler`, `CacheControl`, `signal` forwarding, SHA-256 `POST` synthetic-GET with 6 144 B bypass, and request/response header hygiene), `TieredCache` (`TieredCacheOriginError`), and `Codec` (`bytes`, `text`, `json`).
- **`./queue` (`Queue`)**:
  - `Queue.consumer` and `Queue.batchConsumer` with Schema decoding, bounded concurrency, `Schedule`-driven `delaySeconds` retries (clamped to 12 h), poison/DLQ handling, and first-call-wins settlement.
  - `Queue.sendBatch` auto-chunking within `≤ 100` messages, `≤ 256 KB` per call, and `≤ 128 KB` per message.
- **`./durable-object` (`DurableObject`, `Hibernation`, `Alarms`, `DurableObjectState`)**:
  - `DurableObject.make` with 3 scopes (Isolate + Object inside `blockConcurrencyWhile` with 15 s `objectTimeout` → `ObjectScopeTimeout` + Invocation), structural `__DURABLE_OBJECT_BRAND`, typed `rpc` (`RpcExit`), `fetch`, `hibernation`, SQLite `alarms` multiplexer or raw `alarm`, and `runRpc`/`runFetch`/`runAlarm` for subclassing.
  - `DurableObject.stub` (typed `RpcExit` caller) and `DurableObject.namedStub` (`idFromName` + `get` with optional `locationHint`).
  - `Hibernation` (`handlers`, `attachment`, `serializeAttachment`, `deserializeAttachment`) and SQLite-backed `Alarms` (`handlers`, `schedule`, `cancel`, `list`).
- **`./entrypoint` (`Entrypoint`, `Rpc`, `Workflow`, `Step`)**:
  - `Entrypoint.make` (`WorkerEntrypoint` + Schema-decoded `EntrypointProps` + `RpcExit`), `Entrypoint.cached`, `Rpc.define` / `method` / `implement` / `stub`, and `Workflow.make` with Schema-replayed `Step.do` / `sleep` / `sleepUntil` / `waitForEvent`.
- **`./testing` (`WorkerTest`, `TestExecutionContext`)**:
  - Deterministic `TestClock`-driven Worker harness (`adjust`, `drainWaitUntil`, in-memory `ctx.exports.Cached` Tiered Workers Cache simulator).
