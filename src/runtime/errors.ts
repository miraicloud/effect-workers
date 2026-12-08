// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { Schema } from "effect";

/**
 * The isolate layer suspended on asynchronous work while being built at module load.
 *
 * The isolate scope is built synchronously so it can never capture the first request's I/O
 * context. Move async initialisation into the invocation (or a Durable Object's object scope).
 */
export class IsolateLayerAsyncError extends Schema.TaggedError<IsolateLayerAsyncError>()(
  "@miraicloud/effect-workers/IsolateLayerAsyncError",
  {
    /** Name of the isolate layer (the `name` passed to `Worker.make`, default `"isolate"`). */
    layer: Schema.String,
    /** Innermost span active when the build suspended (name layers with `Layer.withSpan`). */
    operation: Schema.String,
  },
) {
  override get message(): string {
    return `Isolate layer "${this.layer}" suspended on asynchronous work during "${this.operation}". The isolate scope is built synchronously at module load; move async setup into the invocation scope.`;
  }
}

/**
 * A binding obtained in one invocation was used from another one's fiber.
 *
 * `workerd` forbids this ("Cannot perform I/O on behalf of a different request"); the stamped
 * `Env` proxy reports it eagerly, naming the binding and both invocation ids.
 */
export class CrossRequestIoError extends Schema.TaggedError<CrossRequestIoError>()(
  "@miraicloud/effect-workers/CrossRequestIoError",
  {
    binding: Schema.String,
    builtFor: Schema.Number,
    usedIn: Schema.Number,
  },
) {
  override get message(): string {
    return `Binding "${this.binding}" belongs to invocation #${this.builtFor} but was used from invocation #${this.usedIn}. Bindings must not outlive the invocation that obtained them.`;
  }
}

/** Worker vars or secrets failed validation. Lists the keys only, never their values. */
export class EnvValidationError extends Schema.TaggedError<EnvValidationError>()(
  "@miraicloud/effect-workers/EnvValidationError",
  {
    missing: Schema.Array(Schema.String),
    invalid: Schema.Array(Schema.String),
  },
) {
  override get message(): string {
    const parts: string[] = [];
    if (this.missing.length > 0) parts.push(`missing: ${this.missing.join(", ")}`);
    if (this.invalid.length > 0) parts.push(`invalid: ${this.invalid.join(", ")}`);
    return `Worker env failed validation (${parts.join("; ")})`;
  }
}

/** The invocation ran out of wall-clock time or subrequests. */
export class BudgetExceeded extends Schema.TaggedError<BudgetExceeded>()(
  "@miraicloud/effect-workers/BudgetExceeded",
  {
    resource: Schema.Literals(["subrequests", "wall-clock"]),
    limit: Schema.Number,
  },
) {}

/** Failed to purge or invalidate Cloudflare Workers Caching via `ctx.cache`. */
export class CachePurgeError extends Schema.TaggedError<CachePurgeError>()(
  "@miraicloud/effect-workers/CachePurgeError",
  {
    operation: Schema.Literals(["purge", "invalidate"]),
    reason: Schema.Literals(["Unavailable", "InvalidOptions", "RuntimeError"]),
    message: Schema.String,
  },
) {}
