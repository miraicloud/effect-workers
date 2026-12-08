# Changelog

## 0.1.0

First release.

- **`.` (Core runtime & two-scope engine)**:
  - `Worker.make` emitting an `ExportedHandler` (`fetch`, `queue`, `scheduled`, `email`, `tail`) plus `app.Cached` sharing one isolate scope, env declaration, and observability stack.
  - Synchronous isolate scope (`Layer<I, E, never>`) built on a shared `MixedScheduler("sync")`; async suspension throws `IsolateLayerAsyncError` naming the offending span/operation.
  - `Worker.env<TEnv>(varsSchema?)`: single source of truth from `wrangler types`, per-isolate var validation (WeakMap, never leaking values in `EnvValidationError`), `ConfigProvider.fromUnknown(env)`, and an invocation-stamped `Proxy` raising `CrossRequestIoError` on cross-invocation binding leaks.
  - Per-invocation `Invocation`, lazy timeout-bounded `WaitUntil`, `Budget` (wall-clock deadline + subrequests), strictly non-queuing isolate `MemoryBudget.tryAdmit` with scoped release and backstop, `Colo`, `ServerTiming`, `WorkersLogger`, and `RpcExit`.
  - `#cloudflare-workers` conditional import so `workerd` uses genuine `cloudflare:workers` base classes while Bun and Node load natively.
- **`./http` (`Http`, `D1Session`, `BodyScope`)**:
  - Synchronous `Http.serve` (`HttpRouter`) and `Http.handler` with `request.signal` abort → interruption, RFC 9457 `application/problem+json` error/defect mapping (and `onDefect: "passThrough"`), and `Server-Timing` header emission.
  - Fixes both `effect@4.1.5` streaming bugs: per-request `Context` propagation for `Stream` bodies (`Http.stream`) and two-phase scope lifetime (`BodyScope` / `Http.onBodyEnd`) supporting both `Stream` bodies and raw `ReadableStream` pass-throughs.
  - `Http.r2Response` range/ETag/`Content-Length`/`206`/`304` pass-through and `D1Session.middleware` / `D1Session.session` bookmark round-trip.
- **`./cache` (`Cache`, `MemoryCache`, `WorkersCache`, `TieredCache`, `Codec`)**:
  - Pull-through `Cache.resource` unifying isolate L1 SIEVE (auto-registered in `Worker.make`'s `MemoryBudget`), L2 `/c/<version>/<name>/:key` via `ctx.exports.Cached({ props: {} })`, typed domain error round-trips (zero double-query on `404`), and `ServerTiming`.
  - Absorbs SIEVE `MemoryCache` (`SizeOf`, `MemoryCache.budget`), `WorkersCache` (native Tiered Workers Cache, `POST` SHA-256 + 6 144 B bypass, header hygiene, `layerTest`), `TieredCache` (fixed so non-200 `no-store` L2 responses fail with `TieredCacheOriginError` instead of double-loading origin), and `Codec`.
- **`./queue` (`Queue`)**:
  - `Queue.consumer` and `Queue.batchConsumer` with Schema decoding, bounded concurrency, `Schedule`-driven `delaySeconds` retries, poison/dead-letter handling, and first-call-wins settlement.
  - `Queue.sendBatch` auto-chunking within `≤ 100` messages and `≤ 256 KB` per call.
- **`./durable-object` (`DurableObject`, `Hibernation`, `Alarms`, `DurableObjectState`)**:
  - `DurableObject.make` with Object scope inside `blockConcurrencyWhile` (15 s timeout headroom → `ObjectScopeTimeout`), typed `rpc` methods (`RpcExit`) + `DurableObject.stub`, Schema-validated WebSocket `Hibernation.handlers`, and SQLite-backed `Alarms` multiplexer.
- **`./entrypoint` (`Entrypoint`, `Rpc`, `Workflow`, `Step`)**:
  - `Entrypoint.make` (`WorkerEntrypoint` + Schema-decoded `EntrypointProps` + `RpcExit`), `Rpc.define`/`method`/`stub`, `Entrypoint.cached`, and `Workflow.make` with Schema-replayed `Step.do` / `sleep` / `sleepUntil` / `waitForEvent`.
- **`./testing` (`WorkerTest`, `TestExecutionContext`)**:
  - Deterministic `TestClock`-driven Worker harness with `drainWaitUntil()` and an in-memory `ctx.exports.Cached` Tiered Workers Cache simulator.
