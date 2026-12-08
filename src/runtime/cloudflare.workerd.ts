// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * `workerd` build of `#cloudflare-workers`: the genuine base classes, selected by the
 * `workerd` export condition (Wrangler/esbuild). Never loaded by Bun or Node.
 */

// @ts-ignore `cloudflare:workers` only exists inside workerd.
export { DurableObject, WorkerEntrypoint, WorkflowEntrypoint } from "cloudflare:workers";

/** `false` in this build: the real `cloudflare:workers` classes are in use. */
export const isStandIn = false;
