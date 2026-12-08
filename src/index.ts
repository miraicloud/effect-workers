// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * `@miraicloud/effect-workers`: Effect v4 on Cloudflare Workers.
 *
 * The root entry has no `cloudflare:workers` import, so it loads in Bun and Node as-is.
 */

import { env } from "./runtime/env.ts";
import { make } from "./runtime/worker.ts";

export { type Env, type EnvSpec, type VarsFields, type WorkerEnv } from "./runtime/env.ts";
export {
  type InvocationInput,
  type InvocationServices,
  type IsolateRuntime,
  runInvocation,
  runInvocationOrThrow,
  type RuntimeOptions,
} from "./runtime/engine.ts";
export {
  BudgetExceeded,
  CachePurgeError,
  CrossRequestIoError,
  EnvValidationError,
  IsolateLayerAsyncError,
} from "./runtime/errors.ts";
export { Invocation, type InvocationInfo, type InvocationKind } from "./runtime/invocation.ts";
export { RpcDefect, RpcExit, type RpcSchemas } from "./runtime/rpc-exit.ts";
export { scheduler as IsolateScheduler } from "./runtime/scheduler.ts";
export {
  Budget,
  type BudgetService,
  CacheContext,
  type CacheContextLike,
  type CacheContextService,
  type CachePurgeOptions,
  Colo,
  type ExecutionContextLike,
  MemoryBudget,
  type MemoryBudgetOptions,
  type MemoryBudgetService,
  type MemoryBudgetStats,
  ServerTiming,
  type ServerTimingEntry,
  type ServerTimingService,
  toLogRecord,
  WaitUntil,
  type WaitUntilService,
  WorkersLogger,
  type WorkersLogRecord,
} from "./runtime/services.ts";
export {
  type CachedEntrypointClass,
  type WorkerBaseOptions,
  type WorkerEntrypointClass,
  type WorkerEntrypointInstance,
  type WorkerOptionsWithIsolate,
  type ScheduledControllerLike,
  type WorkerApp,
  type WorkerOptions,
  type WorkerServices,
} from "./runtime/worker.ts";
export { type FetchFunction, type FetchHandler } from "./runtime/protocol.ts";
export {
  ServiceBinding,
  ServiceBindingError,
  type ServiceBindingFetchOptions,
  type ServiceFetcherLike,
} from "./runtime/service-binding.ts";

/** Build a Worker (`Worker.make`) and declare its env (`Worker.env`). */
export const Worker = {
  make,
  env,
} as const;
