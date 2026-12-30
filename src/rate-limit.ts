// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * `@miraicloud/effect-workers/rate-limit`: Cloudflare's rate limiting binding (`ratelimits` in the
 * Wrangler configuration).
 *
 * - `RateLimit.check` answers whether the caller named by `key` is within the limit.
 * - `RateLimit.enforce` fails with a typed `RateLimited` when it is not.
 * - A limiter that fails is logged and lets the call through by default (`onFailure: "deny"` refuses it).
 *
 * The limit and its period belong to the binding. Counts are approximate and kept apart in each
 * Cloudflare location: this keeps a caller from flooding a Worker, it does not count exactly. Use a
 * Durable Object for a strict limit.
 *
 * All platform types are structural: no `@cloudflare/workers-types` dependency.
 */

import { Data, Effect } from "effect";

/** Minimal shape of a Cloudflare rate limiting binding. */
export interface RateLimiterLike {
  limit(options: { readonly key: string; readonly delta?: number }): Promise<{ readonly success: boolean }>;
}

/** Options of `RateLimit.check`. */
export interface RateLimitOptions {
  /** Whose allowance to use, and for what: a stable id such as a user's or an API key's, not an IP address many people share. */
  readonly key: string;
  /** How much of the allowance the call uses: a positive integer. Default `1`. */
  readonly delta?: number | undefined;
  /** What a limiter that fails means for the call. Default `"allow"`. */
  readonly onFailure?: "allow" | "deny" | undefined;
}

/** Options of `RateLimit.enforce`. */
export interface RateLimitEnforceOptions extends RateLimitOptions {
  /** The binding's `period`, to tell the caller when to try again. */
  readonly periodSeconds?: number | undefined;
}

/** The caller is over the limit. It carries no key: keys can be personal, and errors are logged. */
export class RateLimited extends Data.TaggedError("@miraicloud/effect-workers/RateLimited")<{
  readonly retryAfterSeconds?: number | undefined;
}> {
  override get message(): string {
    return this.retryAfterSeconds === undefined
      ? "Too many requests."
      : `Too many requests; retry after ${this.retryAfterSeconds} seconds.`;
  }
}

/** Whether the caller is within the limit. Never fails: see `onFailure`. */
export const check = (limiter: RateLimiterLike, options: RateLimitOptions): Effect.Effect<boolean> =>
  Effect.tryPromise(() =>
    limiter.limit(options.delta === undefined ? { key: options.key } : { key: options.key, delta: options.delta }),
  ).pipe(
    Effect.map((outcome) => outcome.success),
    Effect.catch((error) =>
      Effect.logWarning(
        options.onFailure === "deny" ? "the rate limiter failed; refusing" : "the rate limiter failed; allowing",
        error,
      ).pipe(Effect.as(options.onFailure !== "deny")),
    ),
  );

/** Go on only within the limit, else fail with `RateLimited`. */
export const enforce = (limiter: RateLimiterLike, options: RateLimitEnforceOptions): Effect.Effect<void, RateLimited> =>
  Effect.flatMap(check(limiter, options), (within) =>
    within ? Effect.void : Effect.fail(new RateLimited({ retryAfterSeconds: options.periodSeconds })),
  );

/** Cloudflare's rate limiting binding, as Effects. */
export const RateLimit = {
  check,
  enforce,
} as const;
