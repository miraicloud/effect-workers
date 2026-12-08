// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * Structural stand-ins for the `cloudflare:workers` base classes.
 *
 * This file is what `#cloudflare-workers` resolves to everywhere except `workerd`, so the
 * package loads in Bun and Node (tests, tooling) without a `cloudflare:workers` import. Under
 * Wrangler/esbuild the `workerd` export condition swaps in `cloudflare.workerd.ts`, which
 * re-exports the real classes, so `app.Cached`, `DurableObject.make` and `Entrypoint.make`
 * extend the genuine `WorkerEntrypoint` / `DurableObject` / `WorkflowEntrypoint` in production.
 *
 * Keep this file free of imports: consumers' TypeScript resolves its types directly.
 */

/** Stand-in for `WorkerEntrypoint` from `cloudflare:workers`. */
export class WorkerEntrypoint {
  readonly ctx: any;
  readonly env: any;
  constructor(ctx: unknown, env: unknown) {
    this.ctx = ctx;
    this.env = env;
  }
}

/** Stand-in for `DurableObject` from `cloudflare:workers`. */
export class DurableObject {
  readonly ctx: any;
  readonly env: any;
  constructor(ctx: unknown, env: unknown) {
    this.ctx = ctx;
    this.env = env;
  }
}

/** Stand-in for `WorkflowEntrypoint` from `cloudflare:workers`. */
export class WorkflowEntrypoint {
  readonly ctx: any;
  readonly env: any;
  constructor(ctx: unknown, env: unknown) {
    this.ctx = ctx;
    this.env = env;
  }
}

/** `true` in this build; `false` when the real `cloudflare:workers` classes are in use. */
export const isStandIn = true;
