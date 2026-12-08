# Contributing

Issues and pull requests are welcome!

## Development

```bash
bun install
bun run check   # tsc --noEmit && bun test test/ && bun run build
```

All checks must pass with zero warnings or errors before submitting a PR.

## Guidelines

- **Deterministic tests**: cover new behavior in `test/` using `WorkerTest` and `TestClock` from `effect/testing` — no wall-clock `sleep` in unit tests.
- **Zero runtime dependencies**: `effect` (`>=4.1.5 <5`) is the only peer dependency. Never add runtime dependencies or require `@cloudflare/workers-types`.
- **Preserve Cloudflare Workers safety invariants**:
  - Never import `cloudflare:workers` at the top level of published entrypoints — use `#cloudflare-workers` conditional imports so Bun and Node load natively.
  - Never use `caches.default` — use Tiered Workers Cache via `ctx.exports.Cached` / `env.CACHED`.
  - Never allow async suspension in the isolate scope (`IsolateLayerAsyncError`).
  - Never leak request bindings across invocations (`CrossRequestIoError`).
  - Never share in-flight promises or I/O handles across requests by default (`coalesce: "none"`).
  - Never queue cross-request waiters in isolate memory (`MemoryBudget.tryAdmit` is strictly non-queuing).
- **Changelog & SPDX**: document user-facing changes in `CHANGELOG.md` and include `// SPDX-License-Identifier: MIT` in new source/test files.

By contributing, you agree that your contributions will be licensed under the [MIT License](LICENSE).
