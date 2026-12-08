# Security Policy

## Reporting a Vulnerability

Please report security vulnerabilities privately via GitHub's
[private vulnerability reporting](https://github.com/miraicloud/effect-workers/security/advisories/new)
for this repository rather than opening a public issue. We aim to acknowledge reports within a few working days.

## Built-in Security Boundaries

`@miraicloud/effect-workers` enforces several invariants by default to prevent cross-request leaks, secret exposure, timing side channels, and cache poisoning on Cloudflare Workers:

- **Cross-request I/O guard (`Worker.env`)**: every invocation wraps `env` in an invocation-stamped `Proxy`. Accessing a binding obtained in invocation A from invocation B's fiber throws `CrossRequestIoError` eagerly rather than silently corrupting state or failing later inside `workerd`.
- **Secret redaction on env validation**: `Worker.env(varsSchema)` validates vars/secrets once per isolate and reports only missing or invalid key names in `EnvValidationError` — never raw secret values.
- **Constant-time secret verification (`Http.verifySecret`, `Http.timingSafeEqual`)**: compares UTF-8 secrets without short-circuiting on byte or length mismatches and fails closed on empty/under-length configured secrets.
- **No internal leaks on HTTP or RPC defects**: `Http.serve` / `Http.lazy` / `Http.handler` render unhandled defects as a generic RFC 9457 `application/problem+json` `500` response, and `RpcExit` strips stack traces across Workers RPC boundaries.
- **Cache isolation & header hygiene**:
  - `Cache.resource` normalizes `ctx.props` via `ctx.exports.Cached({ props: {} })` so caller props cannot fragment or cross-contaminate shared cache entries.
  - `WorkersCache` strips `authorization`, `cookie`, `x-api-key`, and `proxy-authorization` on inbound cache requests, verifies SHA-256 digests on cached `POST` payloads, strips `set-cookie`, `pragma`, `server-timing`, `vary`, and `access-control-*` on responses, and forces `Cache-Control: no-store` on non-200 or rejected responses.
  - `MemoryCache` refuses to store `Response`, `Request`, Web Streams, or `Promise` values and disables cross-request in-flight coalescing (`coalesce: "none"`) by default (`MemoryCache.isolate` enforces it statically).
