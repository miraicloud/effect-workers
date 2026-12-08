// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * Contracts between `Worker.make` and the subpath modules (`./http`, `./cache`), so the root
 * never imports them.
 */

import type { Context, Effect } from "effect";
import type { MemoryBudgetService } from "./services.ts";

/** Marks a fetch handler that must be compiled against the isolate context at module load. */
export const FetchCompileId: unique symbol = Symbol.for("@miraicloud/effect-workers/FetchCompile") as never;

/** A plain fetch handler running in the invocation scope. */
export type FetchFunction<R> = (request: Request) => Effect.Effect<Response, unknown, R>;

/** A fetch handler compiled once, synchronously, against the isolate context (`Http.serve`). */
export interface CompilableFetch<R> {
  readonly [FetchCompileId]: (isolate: Context.Context<any>) => FetchFunction<R>;
}

/** Anything `Worker.make({ fetch })` accepts. */
export type FetchHandler<R> = FetchFunction<R> | CompilableFetch<R>;

/** `true` when `u` must be compiled before use. */
export const isCompilableFetch = (u: unknown): u is CompilableFetch<unknown> =>
  (typeof u === "object" || typeof u === "function") && u !== null && FetchCompileId in u;

/** Marks a `Cache.resource` so `Worker.make({ caches })` can wire it. */
export const CacheResourceId: unique symbol = Symbol.for("@miraicloud/effect-workers/CacheResource") as never;

/** What `Worker.make` needs from a `Cache.resource`. */
export interface CacheResourceHooks<R> {
  readonly name: string;
  readonly version: string;
  /** Reserve the resource's L1 store from the isolate `MemoryBudget`. */
  readonly register: (budget: MemoryBudgetService) => void;
  /** Serve `GET /c/<version>/<name>/<key>` inside the `Cached` entrypoint (runs `load`). */
  readonly serve: (key: string, request: Request) => Effect.Effect<Response, never, R>;
}

/** A value declaring cache hooks (a `Cache.resource`). */
export interface CacheResourceLike<R> {
  readonly [CacheResourceId]: CacheResourceHooks<R>;
}

/** Marks a defect asking `Worker.make` to rethrow (after `ctx.passThroughOnException()`). */
export const PassThroughId: unique symbol = Symbol.for("@miraicloud/effect-workers/PassThrough") as never;

/** A pass-through defect carrying the original cause. */
export interface PassThroughDefect {
  readonly [PassThroughId]: true;
  readonly cause: unknown;
}

/** `true` for a pass-through defect. */
export const isPassThrough = (u: unknown): u is PassThroughDefect =>
  typeof u === "object" && u !== null && PassThroughId in u;
