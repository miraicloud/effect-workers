# Contributing

Issues and pull requests are welcome.

- `bun install`, then `bun run check` (`tsc --noEmit && bun test test/ && bun run build`) must pass with zero warnings or errors.
- New behaviour comes with deterministic tests in `test/` using `TestClock` from `effect/testing` (no wall-clock `sleep` in tests).
- Keep runtime dependencies at zero (`effect` is the only peer dependency).
- Preserve Cloudflare Workers safety invariants:
  - never import `cloudflare:workers` at the top level of the root entrypoint (use `#cloudflare-workers` conditional imports);
  - never use `caches.default` (use Tiered Workers Cache via `ctx.exports.Cached` / `env.CACHED`);
  - never allow async suspension in the isolate scope (`IsolateLayerAsyncError`);
  - never leak request bindings across invocations (`CrossRequestIoError`);
  - never share in-flight promises or I/O handles across requests by default;
  - never queue cross-request waiters in isolate memory (`MemoryBudget.tryAdmit` is strictly non-queuing).
- Note user-facing changes in `CHANGELOG.md`.

By contributing, you agree that your contributions are licensed under the Apache-2.0 license.
