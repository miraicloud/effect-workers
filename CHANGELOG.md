# Changelog

All notable changes to `@miraicloud/effect-workers` are documented in this file.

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
