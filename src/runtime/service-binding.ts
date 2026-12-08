// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * Effect-native Cloudflare Service Binding `fetch` helper (`ServiceBinding.fetch` / `Http.forward`).
 *
 * Accounts for `Budget.subrequest()` when running inside an invocation, times the call via
 * `ServerTiming.timed`, optionally merges upstream `Server-Timing` entries, and maps transport
 * errors to a typed `ServiceBindingError`.
 */

import { Effect, Exit, Option, Schema } from "effect";
import type { BudgetExceeded } from "./errors.ts";
import { Budget, ServerTiming } from "./services.ts";

/** Minimal Cloudflare Service Binding fetcher shape (`Fetcher`, `env.UPSTREAM_SVC`, etc.). */
export interface ServiceFetcherLike {
  fetch(input: Request | URL | string, init?: RequestInit): Promise<Response>;
}

/** Transport or binding error while calling a Cloudflare Service Binding. */
export class ServiceBindingError extends Schema.TaggedError<ServiceBindingError>()(
  "@miraicloud/effect-workers/ServiceBindingError",
  {
    service: Schema.optional(Schema.String),
    reason: Schema.String,
  },
) {
  override get message(): string {
    return this.service !== undefined
      ? `Service binding "${this.service}" fetch failed: ${this.reason}`
      : `Service binding fetch failed: ${this.reason}`;
  }
}

/** Options for `ServiceBinding.fetch` / `Http.forward`. */
export interface ServiceBindingFetchOptions {
  /** Metric & diagnostic service name (records `ServerTiming` duration and tags `ServiceBindingError`). */
  readonly name?: string | undefined;
  /** Optional `Server-Timing` description when `name` is set. */
  readonly desc?: string | undefined;
  /**
   * When `true`, parse upstream `Server-Timing` entries from the response into the invocation's
   * `ServerTiming` collector, and append the local `name` metric to the returned response header.
   * Default `false`.
   */
  readonly mergeServerTiming?: boolean | undefined;
  /** Optional `AbortSignal` applied to the forwarded request. */
  readonly signal?: AbortSignal | undefined;
  /** Account against `Budget.subrequest(1)` when `Budget` is in context. Default `true`. */
  readonly countSubrequest?: boolean | undefined;
}

const fetchService = (
  fetcher: ServiceFetcherLike,
  input: Request | URL | string,
  options?: ServiceBindingFetchOptions,
): Effect.Effect<Response, ServiceBindingError | BudgetExceeded> =>
  Effect.gen(function* () {
    if (options?.countSubrequest !== false) {
      const budget = yield* Effect.serviceOption(Budget);
      if (Option.isSome(budget)) {
        yield* budget.value.subrequest(1);
      }
    }

    const request = options?.signal !== undefined
      ? (input instanceof Request
        ? new Request(input, { signal: options.signal })
        : new Request(String(input), { signal: options.signal }))
      : (input instanceof Request ? input : new Request(String(input)));

    const [exit, elapsedMs] = yield* ServerTiming.timed(
      Effect.exit(
        Effect.tryPromise({
          try: () => fetcher.fetch(request),
          catch: (err) =>
            new ServiceBindingError({
              ...(options?.name !== undefined ? { service: options.name } : {}),
              reason: err instanceof Error ? err.message : String(err),
            }),
        }),
      ),
    );

    if (Exit.isFailure(exit)) {
      if (options?.name !== undefined) {
        yield* ServerTiming.record(options.name, elapsedMs, options.desc);
      }
      return yield* Effect.failCause(exit.cause);
    }

    const response = exit.value;

    if (options?.mergeServerTiming === true) {
      for (const upstream of ServerTiming.parse(response.headers.get("server-timing"))) {
        yield* ServerTiming.record(upstream.name, upstream.dur, upstream.desc);
      }
    }

    if (options?.name !== undefined) {
      yield* ServerTiming.record(options.name, elapsedMs, options.desc);
      if (options.mergeServerTiming === true) {
        return ServerTiming.withResponse(response, [
          {
            name: options.name,
            dur: elapsedMs,
            ...(options.desc !== undefined ? { desc: options.desc } : {}),
          },
        ]);
      }
    }

    return response;
  });

/** Effect-native Cloudflare Service Binding helpers. */
export const ServiceBinding = {
  fetch: fetchService,
} as const;
