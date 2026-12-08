// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * Cloudflare Tiered Workers Cache L2 (`WorkersCache`).
 *
 * Built exclusively for Cloudflare's native Workers Cache (`exports.Cached` with
 * `cache: { enabled: true }` and `cross_version_cache: true` in `wrangler.jsonc`) — never
 * `caches.default`. Uses a minimal Web Fetch `WorkersFetcher` interface so it requires zero
 * `@cloudflare/workers-types` dependency and runs identically in Workers, Bun, and Node.
 *
 * Pattern:
 * - **Outer Worker (`default` entrypoint)**: calls `WorkersCache.get(...)` or
 *   `WorkersCache.post(...)` against the self-bound `env.CACHED` service binding (provided via
 *   `WorkersCache.layer(env.CACHED, config)`). Strips sensitive headers, builds deterministic
 *   `/c/<version>/...` URLs, and turns cacheable `POST` payloads (≤ `maxBodyBytes`, default
 *   6 144 B) into SHA-256-keyed synthetic `GET` requests carrying the payload in a base64url
 *   internal header. Larger `POST` payloads bypass the cache cleanly.
 * - **Inner Worker (`export class Cached extends WorkerEntrypoint<Env>`)**: wraps your origin
 *   resolver in `WorkersCache.makeHandler(...)`, enforcing strict route/version allowlisting,
 *   verifying payload hashes, shaping `Cache-Control`, forcing `no-store` on non-200 or
 *   `shouldCache === false` (e.g. HTTP 200 JSON-RPC errors), and stripping unsafe headers
 *   (`set-cookie`, `pragma`, `server-timing`, `vary`, `access-control-*`).
 */

import { Clock, Context, Duration, Effect, Layer, Schema } from "effect";

const utf8Encoder = new TextEncoder();

/** Default synthetic cache origin used for internal `env.CACHED` service-binding requests. */
export const DEFAULT_CACHE_ORIGIN = "https://cache.internal";
/** Default cache namespace version (`/c/v1/...`). */
export const DEFAULT_CACHE_VERSION = "v1";
/** Default maximum POST payload size eligible for synthetic-GET header transport (6 KiB). */
export const DEFAULT_MAX_BODY_BYTES = 6144;
/** Default internal header transporting base64url-encoded POST body on synthetic GETs. */
export const DEFAULT_BODY_HEADER = "x-cf-cache-body";
/** Default internal header marking an explicit cache bypass (e.g. oversize POST). */
export const DEFAULT_BYPASS_HEADER = "x-cf-cache-bypass";

/** Inbound request headers stripped by default before entering the shared cache layer. */
export const DEFAULT_STRIP_REQUEST_HEADERS: ReadonlyArray<string> = [
  "authorization",
  "cookie",
  "x-api-key",
  "proxy-authorization",
];

/** Response headers stripped by default before returning from `Cached` to Workers Cache. */
export const DEFAULT_STRIP_RESPONSE_HEADERS: ReadonlyArray<string> = [
  "set-cookie",
  "pragma",
  "server-timing",
  "vary",
];

/** Normalized L2 cache outcome. */
export type NormalizedCacheStatus = "HIT" | "MISS" | "BYPASS";

/** Standard header input accepted by Web `new Headers(...)`, with zero DOM lib dependency. */
export type HeadersInput = Headers | ReadonlyArray<readonly [string, string]> | Record<string, string>;

/** Minimal Fetcher interface compatible with Cloudflare `Fetcher`, `env.CACHED`, and `fetch`. */
export interface WorkersFetcher {
  fetch(input: Request | URL | string, init?: RequestInit): Promise<Response>;
}

/** A network or binding failure while contacting the L2 `Cached` entrypoint. */
export class WorkersCacheError extends Schema.TaggedError<WorkersCacheError>()(
  "@miraicloud/effect-workers/WorkersCacheError",
  {
    reason: Schema.String,
  },
) {}

/** Configuration for the outer `WorkersCache` service. */
export interface WorkersCacheConfig {
  /** Synthetic origin URL (never leaves the Cloudflare Worker binding). Default `"https://cache.internal"`. */
  readonly origin?: string;
  /** Cache key version prefix (`/c/<version>/...`). Default `"v1"`. */
  readonly version?: string;
  /** Maximum POST body size in bytes to encode into a cached synthetic GET. Default `6144`. */
  readonly maxBodyBytes?: number;
  /** Internal header name for base64url POST body transport. Default `"x-cf-cache-body"`. */
  readonly bodyHeader?: string;
  /** Internal header name signaling an explicit bypass. Default `"x-cf-cache-bypass"`. */
  readonly bypassHeader?: string;
  /** Inbound request headers to strip before forwarding (lowercased). Defaults to auth/cookie/api-key headers. */
  readonly stripRequestHeaders?: ReadonlyArray<string>;
  /** Optional dedicated fetcher used when a request bypasses the cache (e.g. oversize POST). */
  readonly bypassFetcher?: WorkersFetcher;
}

/** Options for `WorkersCache.get`. */
export interface WorkersCacheGetOptions {
  /** Query parameters appended in deterministic sorted order. */
  readonly query?: Record<string, string> | URLSearchParams;
  /** Inbound headers to forward after stripping sensitive headers. */
  readonly headers?: HeadersInput;
  /** Override cache version for this request. */
  readonly version?: string;
  /** Optional `AbortSignal` forwarded to the underlying `WorkersFetcher` request. */
  readonly signal?: AbortSignal | undefined;
}

/** Options for `WorkersCache.post`. */
export interface WorkersCachePostOptions extends WorkersCacheGetOptions {
  /** Override `maxBodyBytes` for this request. */
  readonly maxBodyBytes?: number;
}

/** Result returned by outer `WorkersCache.get` / `WorkersCache.post`. */
export interface WorkersCacheResponse {
  readonly response: Response;
  /** Normalized cache status (`HIT|STALE|UPDATING|REVALIDATED` → `"HIT"`). */
  readonly status: NormalizedCacheStatus;
  /** Raw uppercase `cf-cache-status` header value, if present. */
  readonly rawStatus: string | undefined;
  /** `true` when the request bypassed L2 caching (e.g. oversize POST or `layerPassthrough`). */
  readonly bypassed: boolean;
}

/** Effectful outer L2 cache service (`WorkersCache`). */
export interface WorkersCacheService {
  /** `true` when backed by `WorkersCache.layerPassthrough`. */
  readonly isPassthrough: boolean;
  /** Issue a synthetic cached `GET /c/<version>/<path>` against the `Cached` entrypoint. */
  readonly get: (
    path: string,
    options?: WorkersCacheGetOptions,
  ) => Effect.Effect<WorkersCacheResponse, WorkersCacheError>;
  /**
   * Issue a cached synthetic `GET` for a `POST` payload ≤ `maxBodyBytes` (keyed by SHA-256
   * query hash + base64url internal body header), or bypass cleanly when larger.
   */
  readonly post: (
    path: string,
    body: Uint8Array | ArrayBuffer | string,
    options?: WorkersCachePostOptions,
  ) => Effect.Effect<WorkersCacheResponse, WorkersCacheError>;
}

/** Cache-Control directives formatted into `Cache-Control` or `Cloudflare-CDN-Cache-Control`. */
export interface WorkersCacheControl {
  /** Browser/client TTL (`max-age=<seconds>`). Numbers are seconds; strings use Effect `Duration`. */
  readonly maxAge?: number | Duration.Input | undefined;
  /** Shared CDN/Tiered Cache TTL (`s-maxage=<seconds>`). Numbers are seconds; strings use Effect `Duration`. */
  readonly sMaxAge?: number | Duration.Input | undefined;
  /** Append `, immutable` (ideal for finalized/content-addressed payloads). */
  readonly immutable?: boolean | undefined;
  /** Append `, must-revalidate` (useful with `maxAge: 0` when Cloudflare CDN holds a longer TTL). */
  readonly mustRevalidate?: boolean | undefined;
  /** Append `, stale-while-revalidate=<seconds>`. Numbers are seconds; strings use Effect `Duration`. */
  readonly staleWhileRevalidate?: number | Duration.Input | undefined;
  /** Force `no-store`. */
  readonly noStore?: boolean | undefined;
}

/** Alias for `WorkersCacheControl` directives. */
export type CacheControlOptions = WorkersCacheControl;

/** Cache-Control, CDN Cache-Control, Cache-Tag, and Vary policy for `WorkersCache.makeHandler`. */
export interface WorkersCachePolicy extends WorkersCacheControl {
  /** Emit `Cache-Tag` header values (comma-separated, trimmed, deduplicated) for `ctx.cache.purge({ tags })`. */
  readonly tags?: ReadonlyArray<string> | undefined;
  /**
   * Emit `Cloudflare-CDN-Cache-Control` independently of browser `Cache-Control`
   * (e.g. browser `max-age=0, must-revalidate` while Cloudflare CDN caches `s-maxage=3600`).
   */
  readonly cdnCacheControl?: WorkersCacheControl | string | undefined;
  /**
   * Emit or merge into the `Vary` response header (e.g. `["Accept"]` for content negotiation).
   * Applied after default header stripping so `Vary` is preserved only when explicitly requested.
   */
  readonly vary?: ReadonlyArray<string> | undefined;
}

/** Context passed to `resolve` and `shouldCache` inside `WorkersCache.makeHandler`. */
export interface WorkersHandlerContext<Env = unknown> {
  /** Incoming request to the `Cached` entrypoint. */
  readonly request: Request;
  /** Worker `env` passed from `Cached.fetch(request)`. */
  readonly env: Env;
  /** Matched cache version (e.g. `"v1"`). */
  readonly version: string;
  /** Logical route path after `/c/<version>` (always starts with `/`). */
  readonly path: string;
  /** Parsed query parameters with the internal `_h` body hash removed. */
  readonly query: URLSearchParams;
  /** SHA-256 hex digest from `_h` when dispatched from a cached `POST`, if present. */
  readonly bodyHash: string | undefined;
  /** Decoded payload bytes for cached `POST` (from header) or bypassed `POST` (from request body). */
  readonly body: Uint8Array | undefined;
  /** `true` when invoked via an explicit `POST` cache bypass (will always receive `no-store`). */
  readonly bypassed: boolean;
}

/** Return value accepted from `WorkersCache.makeHandler`'s `resolve` callback. */
export type WorkersResolveResult =
  | Response
  | { readonly response: Response; readonly policy?: WorkersCachePolicy }
  | null
  | undefined;

/** Options for `WorkersCache.makeHandler` (used inside `export class Cached extends WorkerEntrypoint<Env>`). */
export interface WorkersHandlerOptions<Env = unknown> {
  /** Cache version(s) accepted by this entrypoint (e.g. `"v1"` or `["v2", "v1"]`). Defaults to `"v1"`. */
  readonly version?: string | ReadonlyArray<string>;
  /**
   * Optional strict allowlist of logical paths (matched against `ctx.path`, e.g. `"/blocks/1"`).
   * Strings match exact path or prefix ending in `/`; `RegExp` tests the full logical path.
   */
  readonly allowPaths?: ReadonlyArray<string | RegExp>;
  /** Origin resolver producing a `Response` (optionally paired with a per-response `CachePolicy`). */
  readonly resolve: (ctx: WorkersHandlerContext<Env>) => Promise<WorkersResolveResult> | WorkersResolveResult;
  /**
   * Optional error handler invoked when `resolve` throws (e.g. map R2/upstream errors to `503`).
   * The returned response is always forced to `Cache-Control: no-store`.
   * Defaults to `500 Origin handler failed`.
   */
  readonly onError?: (error: unknown, ctx: WorkersHandlerContext<Env>) => Promise<Response> | Response;
  /**
   * Optional cacheability predicate run on `200` non-bypassed responses.
   * Return `false` (sync or async, e.g. after inspecting `response.clone().json()` for a JSON-RPC
   * error) to force `Cache-Control: no-store`.
   */
  readonly shouldCache?: (
    response: Response,
    ctx: WorkersHandlerContext<Env>,
  ) => boolean | Promise<boolean>;
  /** Additional response header names to strip (case-insensitive) alongside the built-in defaults. */
  readonly stripResponseHeaders?: ReadonlyArray<string>;
  /** Response header names to preserve even if present in `DEFAULT_STRIP_RESPONSE_HEADERS` (e.g. `["server-timing"]`). */
  readonly preserveResponseHeaders?: ReadonlyArray<string>;
  /** Default `Cache-Control` policy applied to cacheable `200` responses without an explicit policy. */
  readonly defaultPolicy?: WorkersCachePolicy;
  /** Internal header name carrying base64url POST body. Default `"x-cf-cache-body"`. */
  readonly bodyHeader?: string;
  /** Internal header name marking bypassed POST requests. Default `"x-cf-cache-bypass"`. */
  readonly bypassHeader?: string;
}

const HIT_STATUSES = new Set(["HIT", "STALE", "UPDATING", "REVALIDATED"]);

/** Return `true` for Cloudflare cache statuses representing a served cached object. */
export const isHitStatus = (status: string | null | undefined): boolean => {
  if (!status) return false;
  return HIT_STATUSES.has(status.trim().toUpperCase());
};

/** Normalize a raw `cf-cache-status` value into `"HIT"`, `"BYPASS"`, or `"MISS"`. */
export const normalizeCacheStatus = (status: string | null | undefined): NormalizedCacheStatus => {
  if (!status) return "MISS";
  const upper = status.trim().toUpperCase();
  if (HIT_STATUSES.has(upper)) return "HIT";
  if (upper === "BYPASS") return "BYPASS";
  return "MISS";
};

/** Read and normalize `cf-cache-status` from a `Response`. */
export const statusFromResponse = (response: Response): NormalizedCacheStatus =>
  normalizeCacheStatus(response.headers.get("cf-cache-status"));

/** Encode bytes to unpadded base64url (RFC 4648 §5). */
export const toBase64Url = (bytes: Uint8Array): string => {
  let binary = "";
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.length; i += chunkSize) {
    const chunk = bytes.subarray(i, i + chunkSize);
    binary += String.fromCharCode(...chunk);
  }
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
};

/** Decode unpadded (or padded) base64url into bytes; returns `undefined` on malformed input. */
export const fromBase64Url = (encoded: string): Uint8Array | undefined => {
  if (!/^[A-Za-z0-9_-]*={0,2}$/.test(encoded)) return undefined;
  const base64 = encoded.replace(/-/g, "+").replace(/_/g, "/");
  const padLen = (4 - (base64.length % 4)) % 4;
  try {
    const binary = atob(base64 + "=".repeat(padLen));
    const out = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) {
      out[i] = binary.charCodeAt(i);
    }
    return out;
  } catch {
    return undefined;
  }
};

/** Compute lowercase hex SHA-256 digest using standard Web Crypto (`crypto.subtle`). */
export const sha256Hex = async (bytes: Uint8Array): Promise<string> => {
  const copy = new Uint8Array(bytes.byteLength);
  copy.set(bytes);
  const digest = await crypto.subtle.digest("SHA-256", copy);
  const view = new Uint8Array(digest);
  let hex = "";
  for (let i = 0; i < view.length; i++) {
    hex += view[i]!.toString(16).padStart(2, "0");
  }
  return hex;
};

const toUint8Array = (body: Uint8Array | ArrayBuffer | string): Uint8Array => {
  if (typeof body === "string") return utf8Encoder.encode(body);
  if (body instanceof Uint8Array) return body;
  return new Uint8Array(body);
};

const normalizePath = (path: string): string => {
  const trimmed = path.trim();
  const withLeading = trimmed.startsWith("/") ? trimmed : `/${trimmed}`;
  return withLeading.replace(/\/{2,}/g, "/");
};

/**
 * Build a deterministic synthetic cache URL: `<origin>/c/<version><path>?<sortedQuery>`.
 * Sorting query keys guarantees identical parameter sets map to the same Cloudflare cache key.
 */
export const buildCacheUrl = (
  origin: string,
  version: string,
  path: string,
  query?: Record<string, string> | URLSearchParams,
  extraQuery?: Record<string, string>,
): string => {
  const base = origin.endsWith("/") ? origin.slice(0, -1) : origin;
  const cleanVersion = encodeURIComponent(version);
  const cleanPath = normalizePath(path);
  const url = new URL(`${base}/c/${cleanVersion}${cleanPath}`);

  const pairs: Array<[string, string]> = [];
  if (query instanceof URLSearchParams) {
    query.forEach((value, key) => {
      pairs.push([key, value]);
    });
  } else if (query !== undefined) {
    for (const [key, value] of Object.entries(query)) {
      pairs.push([key, value]);
    }
  }
  if (extraQuery !== undefined) {
    for (const [key, value] of Object.entries(extraQuery)) {
      pairs.push([key, value]);
    }
  }
  pairs.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0));
  for (const [k, v] of pairs) {
    url.searchParams.append(k, v);
  }
  return url.toString();
};

const sanitizeRequestHeaders = (
  init: HeadersInput | undefined,
  stripSet: ReadonlySet<string>,
): Headers => {
  const headers = new Headers();
  if (init instanceof Headers) {
    init.forEach((value, key) => {
      headers.append(key, value);
    });
  } else if (Array.isArray(init)) {
    for (const [key, value] of init) {
      headers.append(key, value);
    }
  } else if (init !== undefined) {
    for (const [key, value] of Object.entries(init)) {
      headers.append(key, value);
    }
  }
  for (const name of stripSet) {
    headers.delete(name);
  }
  return headers;
};

const toSeconds = (value: number | Duration.Input | undefined): number | undefined => {
  if (value === undefined) return undefined;
  if (typeof value === "number") {
    return Number.isFinite(value) ? Math.max(0, Math.floor(value)) : undefined;
  }
  const ms = Duration.toMillis(Duration.fromInputUnsafe(value));
  return Number.isFinite(ms) ? Math.max(0, Math.floor(ms / 1000)) : undefined;
};

/** Format a `WorkersCacheControl` / `WorkersCachePolicy` into a `Cache-Control` header string. */
export const formatCacheControl = (policy: WorkersCacheControl): string => {
  if (policy.noStore) return "no-store";
  const parts: string[] = ["public"];
  const maxAge = toSeconds(policy.maxAge);
  const sMaxAge = toSeconds(policy.sMaxAge);
  const swr = toSeconds(policy.staleWhileRevalidate);
  if (maxAge !== undefined) parts.push(`max-age=${maxAge}`);
  if (sMaxAge !== undefined) parts.push(`s-maxage=${sMaxAge}`);
  if (policy.mustRevalidate) parts.push("must-revalidate");
  if (policy.immutable) parts.push("immutable");
  if (swr !== undefined) parts.push(`stale-while-revalidate=${swr}`);
  return parts.length === 1 ? "no-store" : parts.join(", ");
};

const hasCacheControlDirectives = (policy: WorkersCacheControl): boolean =>
  policy.noStore === true ||
  policy.maxAge !== undefined ||
  policy.sMaxAge !== undefined ||
  policy.mustRevalidate === true ||
  policy.immutable === true ||
  policy.staleWhileRevalidate !== undefined;

const mergeCommaTokens = (
  existing: string | null,
  extra: ReadonlyArray<string>,
  caseInsensitive: boolean,
): string | undefined => {
  const out: string[] = [];
  const seen = new Set<string>();
  const add = (raw: string): void => {
    const token = raw.trim();
    if (token.length === 0) return;
    const key = caseInsensitive ? token.toLowerCase() : token;
    if (seen.has(key)) return;
    seen.add(key);
    out.push(token);
  };
  if (existing !== null) {
    for (const part of existing.split(",")) add(part);
  }
  for (const part of extra) {
    for (const piece of part.split(",")) add(piece);
  }
  return out.length === 0 ? undefined : out.join(", ");
};

/** Opinionated `Cache-Control` header presets for Workers & Tiered Cache responses. */
export const CacheControl = {
  /** `"public, max-age=31536000, immutable"` — for content-addressed / finalized data. */
  immutable: "public, max-age=31536000, immutable",
  /** `"no-store"` — never cache (errors, mutations, auth-scoped responses). */
  noStore: "no-store",
  /** Format a `public, max-age=<seconds>` header (numbers are seconds; strings use Effect `Duration`). */
  public: (
    maxAge: number | Duration.Input,
    options?: Omit<WorkersCacheControl, "maxAge" | "noStore">,
  ): string => formatCacheControl({ ...options, maxAge }),
} as const;

const responseDisallowsCaching = (headers: Headers): boolean => {
  const cc = headers.get("cache-control");
  if (!cc) return false;
  const lower = cc.toLowerCase();
  return lower.includes("no-store") || lower.includes("private");
};

const isPathAllowed = (path: string, allowPaths: ReadonlyArray<string | RegExp>): boolean => {
  for (const rule of allowPaths) {
    if (typeof rule === "string") {
      if (rule.endsWith("/")) {
        if (path.startsWith(rule)) return true;
      } else if (path === rule) {
        return true;
      }
    } else if (rule.test(path)) {
      return true;
    }
  }
  return false;
};

const noStoreText = (status: number, body: string): Response =>
  new Response(body, {
    status,
    headers: {
      "content-type": "text/plain; charset=utf-8",
      "cache-control": "no-store",
    },
  });

/**
 * Create an inner fetch handler for `export class Cached extends WorkerEntrypoint<Env>`.
 *
 * Enforces versioned `/c/<version>/...` dispatch, optional path allowlist, POST-header
 * hash integrity, `Cache-Control` policy shaping, automatic `no-store` on non-200 or
 * `shouldCache === false`, and stripping of `set-cookie`, `pragma`, `server-timing`,
 * `vary`, and `access-control-*` headers.
 */
const makeHandler = <Env = unknown>(
  options: WorkersHandlerOptions<Env>,
): ((request: Request, env?: Env) => Promise<Response>) => {
  const versionsInput = options.version ?? DEFAULT_CACHE_VERSION;
  const versions = typeof versionsInput === "string" ? [versionsInput] : [...versionsInput];
  if (versions.length === 0) {
    throw new RangeError("WorkersCache.makeHandler: version list must not be empty");
  }
  const versionPrefixes = versions.map((v) => ({
    version: v,
    prefix: `/c/${encodeURIComponent(v)}`,
  }));
  const bodyHeader = (options.bodyHeader ?? DEFAULT_BODY_HEADER).toLowerCase();
  const bypassHeader = (options.bypassHeader ?? DEFAULT_BYPASS_HEADER).toLowerCase();
  const stripSet = new Set<string>([
    ...DEFAULT_STRIP_RESPONSE_HEADERS,
    ...(options.stripResponseHeaders ?? []).map((h) => h.toLowerCase()),
  ]);
  for (const keep of options.preserveResponseHeaders ?? []) {
    stripSet.delete(keep.toLowerCase());
  }

  return async (request: Request, env?: Env): Promise<Response> => {
    const bypassed = request.headers.get(bypassHeader) === "1";
    const method = request.method.toUpperCase();

    if (method !== "GET" && !(method === "POST" && bypassed)) {
      return noStoreText(405, "Method Not Allowed");
    }

    const url = new URL(request.url);
    let matchedVersion: string | undefined;
    let matchedPrefix: string | undefined;
    for (const candidate of versionPrefixes) {
      if (url.pathname === candidate.prefix || url.pathname.startsWith(`${candidate.prefix}/`)) {
        matchedVersion = candidate.version;
        matchedPrefix = candidate.prefix;
        break;
      }
    }
    if (matchedVersion === undefined || matchedPrefix === undefined) {
      return noStoreText(404, "Not Found");
    }

    const logicalPath =
      url.pathname.length === matchedPrefix.length ? "/" : url.pathname.slice(matchedPrefix.length);
    if (options.allowPaths !== undefined && !isPathAllowed(logicalPath, options.allowPaths)) {
      return noStoreText(404, "Not Found");
    }

    const query = new URLSearchParams(url.searchParams);
    const bodyHash = query.get("_h") ?? undefined;
    query.delete("_h");

    let body: Uint8Array | undefined;
    if (bypassed && method === "POST") {
      body = new Uint8Array(await request.arrayBuffer());
    } else {
      const encodedBody = request.headers.get(bodyHeader);
      if (encodedBody !== null) {
        const decoded = fromBase64Url(encodedBody);
        if (decoded === undefined) {
          return noStoreText(400, "Invalid cached body encoding");
        }
        if (bodyHash !== undefined) {
          const actualHash = await sha256Hex(decoded);
          if (actualHash !== bodyHash) {
            return noStoreText(400, "Body hash mismatch");
          }
        }
        body = decoded;
      }
    }

    const ctx: WorkersHandlerContext<Env> = {
      request,
      env: env as Env,
      version: matchedVersion,
      path: logicalPath,
      query,
      bodyHash,
      body,
      bypassed,
    };

    let resolved: WorkersResolveResult;
    try {
      resolved = await options.resolve(ctx);
    } catch (error) {
      if (options.onError !== undefined) {
        try {
          const errRes = await options.onError(error, ctx);
          const errHeaders = new Headers(errRes.headers);
          errHeaders.set("cache-control", "no-store");
          return new Response(errRes.body, {
            status: errRes.status,
            statusText: errRes.statusText,
            headers: errHeaders,
          });
        } catch {
          return noStoreText(500, "Origin handler failed");
        }
      }
      return noStoreText(500, "Origin handler failed");
    }

    if (resolved === null || resolved === undefined) {
      return noStoreText(404, "Not Found");
    }

    const response = resolved instanceof Response ? resolved : resolved.response;
    const policy = resolved instanceof Response ? options.defaultPolicy : (resolved.policy ?? options.defaultPolicy);

    const headers = new Headers(response.headers);
    for (const key of [...headers.keys()]) {
      const lower = key.toLowerCase();
      if (stripSet.has(lower) || lower.startsWith("access-control-")) {
        headers.delete(key);
      }
    }

    let cacheable = !bypassed && response.status === 200 && !responseDisallowsCaching(headers);
    if (cacheable && options.shouldCache !== undefined) {
      try {
        cacheable = await options.shouldCache(response.clone() as unknown as Response, ctx);
      } catch {
        cacheable = false;
      }
    }

    if (!cacheable) {
      headers.set("cache-control", "no-store");
      headers.delete("cloudflare-cdn-cache-control");
      headers.delete("cache-tag");
    } else if (policy !== undefined) {
      if (hasCacheControlDirectives(policy)) {
        headers.set("cache-control", formatCacheControl(policy));
      } else if (policy.cdnCacheControl === undefined && !headers.has("cache-control")) {
        headers.set("cache-control", "no-store");
      }
      if (policy.cdnCacheControl !== undefined) {
        const cdnHeader = typeof policy.cdnCacheControl === "string"
          ? policy.cdnCacheControl
          : formatCacheControl(policy.cdnCacheControl);
        headers.set("cloudflare-cdn-cache-control", cdnHeader);
      }
      if (policy.tags !== undefined && policy.tags.length > 0) {
        const mergedTags = mergeCommaTokens(headers.get("cache-tag"), policy.tags, false);
        if (mergedTags !== undefined) headers.set("cache-tag", mergedTags);
      }
    } else if (!headers.has("cache-control") && !headers.has("cloudflare-cdn-cache-control")) {
      headers.set("cache-control", "no-store");
    }

    if (policy?.vary !== undefined && policy.vary.length > 0) {
      const mergedVary = mergeCommaTokens(headers.get("vary"), policy.vary, true);
      if (mergedVary !== undefined) headers.set("vary", mergedVary);
    }

    return new Response(response.body, {
      status: response.status,
      statusText: response.statusText,
      headers,
    });
  };
};

/** Construct an outer `WorkersCacheService` backed by a `WorkersFetcher` (e.g. `env.CACHED`). */
const makeService = (fetcher: WorkersFetcher, config?: WorkersCacheConfig): WorkersCacheService => {
  const origin = config?.origin ?? DEFAULT_CACHE_ORIGIN;
  const defaultVersion = config?.version ?? DEFAULT_CACHE_VERSION;
  const defaultMaxBodyBytes = config?.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
  const bodyHeader = config?.bodyHeader ?? DEFAULT_BODY_HEADER;
  const bypassHeader = config?.bypassHeader ?? DEFAULT_BYPASS_HEADER;
  const stripSet = new Set(
    (config?.stripRequestHeaders ?? DEFAULT_STRIP_REQUEST_HEADERS).map((h) => h.toLowerCase()),
  );
  const bypassFetcher = config?.bypassFetcher ?? fetcher;

  const invoke = (target: WorkersFetcher, request: Request): Effect.Effect<Response, WorkersCacheError> =>
    Effect.tryPromise({
      try: () => target.fetch(request),
      catch: (err) =>
        new WorkersCacheError({
          reason: err instanceof Error ? err.message : String(err),
        }),
    });

  return {
    isPassthrough: false,
    get: (path, options) =>
      Effect.gen(function* () {
        const version = options?.version ?? defaultVersion;
        const url = buildCacheUrl(origin, version, path, options?.query);
        const headers = sanitizeRequestHeaders(options?.headers, stripSet);
        const request = new Request(url, {
          method: "GET",
          headers,
          ...(options?.signal !== undefined ? { signal: options.signal } : {}),
        });
        const response = yield* invoke(fetcher, request);
        const rawStatus = response.headers.get("cf-cache-status")?.trim().toUpperCase();
        return {
          response,
          status: normalizeCacheStatus(rawStatus),
          rawStatus,
          bypassed: false,
        };
      }),

    post: (path, bodyInput, options) =>
      Effect.gen(function* () {
        const version = options?.version ?? defaultVersion;
        const maxBodyBytes = options?.maxBodyBytes ?? defaultMaxBodyBytes;
        const bytes = toUint8Array(bodyInput);
        const headers = sanitizeRequestHeaders(options?.headers, stripSet);

        if (bytes.byteLength > maxBodyBytes) {
          const url = buildCacheUrl(origin, version, path, options?.query);
          headers.set(bypassHeader, "1");
          const bodyCopy = new Uint8Array(bytes.byteLength);
          bodyCopy.set(bytes);
          const request = new Request(url, {
            method: "POST",
            headers,
            body: bodyCopy,
            ...(options?.signal !== undefined ? { signal: options.signal } : {}),
          });
          const response = yield* invoke(bypassFetcher, request);
          const rawStatus = response.headers.get("cf-cache-status")?.trim().toUpperCase() ?? "BYPASS";
          return {
            response,
            status: "BYPASS",
            rawStatus,
            bypassed: true,
          };
        }

        const hash = yield* Effect.tryPromise({
          try: () => sha256Hex(bytes),
          catch: (err) =>
            new WorkersCacheError({
              reason: err instanceof Error ? err.message : String(err),
            }),
        });
        const url = buildCacheUrl(origin, version, path, options?.query, { _h: hash });
        headers.set(bodyHeader, toBase64Url(bytes));
        const request = new Request(url, {
          method: "GET",
          headers,
          ...(options?.signal !== undefined ? { signal: options.signal } : {}),
        });
        const response = yield* invoke(fetcher, request);
        const rawStatus = response.headers.get("cf-cache-status")?.trim().toUpperCase();
        return {
          response,
          status: normalizeCacheStatus(rawStatus),
          rawStatus,
          bypassed: false,
        };
      }),
  };
};

interface ParsedCacheControl {
  readonly noStore: boolean;
  readonly isPrivate: boolean;
  readonly maxAge?: number;
  readonly sMaxAge?: number;
  readonly swr?: number;
}

const parseCacheControl = (header: string | null): ParsedCacheControl => {
  if (!header) return { noStore: false, isPrivate: false };
  let noStore = false;
  let isPrivate = false;
  let maxAge: number | undefined;
  let sMaxAge: number | undefined;
  let swr: number | undefined;

  for (const rawPart of header.split(",")) {
    const part = rawPart.trim().toLowerCase();
    if (part === "no-store") {
      noStore = true;
    } else if (part === "private") {
      isPrivate = true;
    } else if (part.startsWith("max-age=")) {
      const n = Number(part.slice(8));
      if (Number.isFinite(n) && n >= 0) maxAge = n;
    } else if (part.startsWith("s-maxage=")) {
      const n = Number(part.slice(9));
      if (Number.isFinite(n) && n >= 0) sMaxAge = n;
    } else if (part.startsWith("stale-while-revalidate=")) {
      const n = Number(part.slice(23));
      if (Number.isFinite(n) && n >= 0) swr = n;
    }
  }

  return {
    noStore,
    isPrivate,
    ...(maxAge !== undefined ? { maxAge } : {}),
    ...(sMaxAge !== undefined ? { sMaxAge } : {}),
    ...(swr !== undefined ? { swr } : {}),
  };
};

interface SimulatedCacheEntry {
  readonly body: Uint8Array;
  readonly status: number;
  readonly statusText: string;
  readonly headers: ReadonlyArray<readonly [string, string]>;
  readonly storedAt: number;
  readonly freshUntil: number;
  readonly staleUntil: number;
}

const stampResponse = (
  body: Uint8Array,
  status: number,
  statusText: string,
  headersList: ReadonlyArray<readonly [string, string]>,
  cfStatus: string,
  ageSeconds?: number,
): Response => {
  const headers = new Headers();
  for (const [k, v] of headersList) {
    headers.append(k, v);
  }
  headers.set("cf-cache-status", cfStatus);
  if (ageSeconds !== undefined) {
    headers.set("age", String(ageSeconds));
  }
  const copy = new Uint8Array(body.byteLength);
  copy.set(body);
  return new Response(copy, { status, statusText, headers });
};

/**
 * Create an in-memory Tiered Cache simulator `WorkersCacheService` driven by Effect `Clock`
 * (works deterministically with `TestClock` — zero `sleep` needed!).
 */
const makeTestService = (
  handler: (request: Request) => Promise<Response> | Response,
  config?: WorkersCacheConfig,
): WorkersCacheService => {
  const store = new Map<string, SimulatedCacheEntry>();

  const runThroughSimulator = (request: Request): Effect.Effect<Response, WorkersCacheError> =>
    Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;

      if (request.method.toUpperCase() !== "GET") {
        const res = yield* Effect.tryPromise({
          try: () => Promise.resolve(handler(request)),
          catch: (err) => new WorkersCacheError({ reason: err instanceof Error ? err.message : String(err) }),
        });
        const body = yield* Effect.tryPromise({
          try: () => res.arrayBuffer().then((b) => new Uint8Array(b)),
          catch: (err) => new WorkersCacheError({ reason: err instanceof Error ? err.message : String(err) }),
        });
        return stampResponse(body, res.status, res.statusText, [...res.headers.entries()], "BYPASS");
      }

      const key = request.url;
      const cached = store.get(key);
      if (cached !== undefined) {
        if (now < cached.freshUntil) {
          const ageSeconds = Math.max(0, Math.floor((now - cached.storedAt) / 1000));
          return stampResponse(
            cached.body,
            cached.status,
            cached.statusText,
            cached.headers,
            "HIT",
            ageSeconds,
          );
        }
        if (now < cached.staleUntil) {
          const ageSeconds = Math.max(0, Math.floor((now - cached.storedAt) / 1000));
          return stampResponse(
            cached.body,
            cached.status,
            cached.statusText,
            cached.headers,
            "STALE",
            ageSeconds,
          );
        }
        store.delete(key);
      }

      const originRes = yield* Effect.tryPromise({
        try: () => Promise.resolve(handler(request)),
        catch: (err) => new WorkersCacheError({ reason: err instanceof Error ? err.message : String(err) }),
      });
      const body = yield* Effect.tryPromise({
        try: () => originRes.arrayBuffer().then((b) => new Uint8Array(b)),
        catch: (err) => new WorkersCacheError({ reason: err instanceof Error ? err.message : String(err) }),
      });
      const headerPairs = [...originRes.headers.entries()];
      const cc = parseCacheControl(
        originRes.headers.get("cloudflare-cdn-cache-control") ?? originRes.headers.get("cache-control"),
      );
      const ttlSeconds = cc.sMaxAge ?? cc.maxAge ?? 0;
      const swrSeconds = cc.swr ?? 0;

      if (originRes.status === 200 && !cc.noStore && !cc.isPrivate && ttlSeconds > 0) {
        const freshUntil = now + ttlSeconds * 1000;
        store.set(key, {
          body,
          status: originRes.status,
          statusText: originRes.statusText,
          headers: headerPairs,
          storedAt: now,
          freshUntil,
          staleUntil: freshUntil + swrSeconds * 1000,
        });
      }

      return stampResponse(body, originRes.status, originRes.statusText, headerPairs, "MISS", 0);
    });

  // Wrap simulator in outer service helpers so URL building, POST hashing, header stripping,
  // and maxBodyBytes bypass behave identically to production Workers!
  const origin = config?.origin ?? DEFAULT_CACHE_ORIGIN;
  const defaultVersion = config?.version ?? DEFAULT_CACHE_VERSION;
  const defaultMaxBodyBytes = config?.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
  const bodyHeader = config?.bodyHeader ?? DEFAULT_BODY_HEADER;
  const bypassHeader = config?.bypassHeader ?? DEFAULT_BYPASS_HEADER;
  const stripSet = new Set(
    (config?.stripRequestHeaders ?? DEFAULT_STRIP_REQUEST_HEADERS).map((h) => h.toLowerCase()),
  );

  return {
    isPassthrough: false,
    get: (path, options) =>
      Effect.gen(function* () {
        const version = options?.version ?? defaultVersion;
        const url = buildCacheUrl(origin, version, path, options?.query);
        const headers = sanitizeRequestHeaders(options?.headers, stripSet);
        const request = new Request(url, {
          method: "GET",
          headers,
          ...(options?.signal !== undefined ? { signal: options.signal } : {}),
        });
        const response = yield* runThroughSimulator(request);
        const rawStatus = response.headers.get("cf-cache-status")?.trim().toUpperCase();
        return {
          response,
          status: normalizeCacheStatus(rawStatus),
          rawStatus,
          bypassed: false,
        };
      }),

    post: (path, bodyInput, options) =>
      Effect.gen(function* () {
        const version = options?.version ?? defaultVersion;
        const maxBodyBytes = options?.maxBodyBytes ?? defaultMaxBodyBytes;
        const bytes = toUint8Array(bodyInput);
        const headers = sanitizeRequestHeaders(options?.headers, stripSet);

        if (bytes.byteLength > maxBodyBytes) {
          const url = buildCacheUrl(origin, version, path, options?.query);
          headers.set(bypassHeader, "1");
          const bodyCopy = new Uint8Array(bytes.byteLength);
          bodyCopy.set(bytes);
          const request = new Request(url, {
            method: "POST",
            headers,
            body: bodyCopy,
            ...(options?.signal !== undefined ? { signal: options.signal } : {}),
          });
          const response = yield* runThroughSimulator(request);
          const rawStatus = response.headers.get("cf-cache-status")?.trim().toUpperCase() ?? "BYPASS";
          return {
            response,
            status: "BYPASS",
            rawStatus,
            bypassed: true,
          };
        }

        const hash = yield* Effect.tryPromise({
          try: () => sha256Hex(bytes),
          catch: (err) => new WorkersCacheError({ reason: err instanceof Error ? err.message : String(err) }),
        });
        const url = buildCacheUrl(origin, version, path, options?.query, { _h: hash });
        headers.set(bodyHeader, toBase64Url(bytes));
        const request = new Request(url, {
          method: "GET",
          headers,
          ...(options?.signal !== undefined ? { signal: options.signal } : {}),
        });
        const response = yield* runThroughSimulator(request);
        const rawStatus = response.headers.get("cf-cache-status")?.trim().toUpperCase();
        return {
          response,
          status: normalizeCacheStatus(rawStatus),
          rawStatus,
          bypassed: false,
        };
      }),
  };
};

const passthroughService: WorkersCacheService = {
  isPassthrough: true,
  get: () =>
    Effect.succeed({
      response: new Response(null, {
        status: 404,
        headers: { "cf-cache-status": "BYPASS", "cache-control": "no-store" },
      }),
      status: "BYPASS",
      rawStatus: "BYPASS",
      bypassed: true,
    }),
  post: () =>
    Effect.succeed({
      response: new Response(null, {
        status: 404,
        headers: { "cf-cache-status": "BYPASS", "cache-control": "no-store" },
      }),
      status: "BYPASS",
      rawStatus: "BYPASS",
      bypassed: true,
    }),
};

/**
 * Cloudflare Tiered Workers Cache L2 Effect Service (`Context.Service`).
 *
 * - Per-request production Layer: `WorkersCache.layer(env.CACHED, config)`
 * - Local/disabled L2 Layer: `WorkersCache.layerPassthrough`
 * - Deterministic unit-test Layer (uses Effect `Clock` / `TestClock`): `WorkersCache.layerTest(handler)`
 * - Inner `Cached` entrypoint handler: `WorkersCache.makeHandler(...)`
 */
export class WorkersCache extends Context.Service<WorkersCache, WorkersCacheService>()(
  "@miraicloud/effect-workers/WorkersCache",
) {
  static readonly make = makeService;
  static readonly makeHandler = makeHandler;
  static readonly buildCacheUrl = buildCacheUrl;
  static readonly formatCacheControl = formatCacheControl;
  static readonly isHitStatus = isHitStatus;
  static readonly normalizeCacheStatus = normalizeCacheStatus;
  static readonly statusFromResponse = statusFromResponse;
  static readonly toBase64Url = toBase64Url;
  static readonly fromBase64Url = fromBase64Url;
  static readonly sha256Hex = sha256Hex;

  /** Build a per-request L2 `WorkersCache` Layer bound to `env.CACHED`. */
  static readonly layer = (fetcher: WorkersFetcher, config?: WorkersCacheConfig): Layer.Layer<WorkersCache> =>
    Layer.succeed(WorkersCache, makeService(fetcher, config));

  /** Passthrough L2 Layer that always bypasses L2 so `TieredCache` falls straight through to origin. */
  static readonly layerPassthrough: Layer.Layer<WorkersCache> = Layer.succeed(
    WorkersCache,
    passthroughService,
  );

  /**
   * In-memory Tiered Cache simulator Layer driven by Effect `Clock` (`TestClock`).
   * Honors `Cache-Control` `s-maxage`, `max-age`, `stale-while-revalidate`, `no-store`, and
   * stamps `cf-cache-status: HIT | MISS | STALE | BYPASS` + `age`.
   */
  static readonly layerTest = (
    handler: (request: Request) => Promise<Response> | Response,
    config?: WorkersCacheConfig,
  ): Layer.Layer<WorkersCache> => Layer.sync(WorkersCache, () => makeTestService(handler, config));
}
