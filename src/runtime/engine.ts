// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * The two-scope engine.
 *
 * - **Isolate scope**: a `Layer<I, E, never>` built synchronously at module load on the shared
 *   `MixedScheduler("sync")`. Suspending on async work throws `IsolateLayerAsyncError`.
 * - **Invocation scope**: a fresh `Scope` plus `Invocation`, the stamped `Env`, `WaitUntil`,
 *   `Budget`, `Colo`, `ServerTiming` and a `ConfigProvider` over `env`, assembled as a plain
 *   `Context` (no per-request `Layer` build, no `MemoMap`).
 */

import {
  Cause,
  Clock,
  ConfigProvider,
  Context,
  Duration,
  Effect,
  Exit,
  Layer,
  Logger,
  Option,
  Scheduler,
  Scope,
} from "effect";
import { EnvTag, type EnvSpec, stampEnv, validateVars } from "./env.ts";
import { IsolateLayerAsyncError } from "./errors.ts";
import { Invocation, type InvocationInfo, type InvocationKind, nextInvocationId } from "./invocation.ts";
import { runSyncDraining, scheduler } from "./scheduler.ts";
import {
  Budget,
  CacheContext,
  Colo,
  coloOf,
  type ExecutionContextLike,
  makeBudget,
  makeCacheContext,
  makeServerTiming,
  makeWaitUntil,
  MemoryBudget,
  type MemoryBudgetService,
  ServerTiming,
  WaitUntil,
  WorkersLogger,
} from "./services.ts";

/** Services every invocation provides on top of the isolate scope. */
export type InvocationServices =
  | Invocation
  | import("./env.ts").Env
  | WaitUntil
  | Budget
  | CacheContext
  | Colo
  | ServerTiming
  | MemoryBudget
  | Scope.Scope;

/**
 * Symbol under which an `ExecutionContext` may carry extra services for every invocation
 * (used by `WorkerTest` to inject a `TestClock`).
 */
export const ExtraContext: unique symbol = Symbol.for("@miraicloud/effect-workers/ExtraContext") as never;

/** Isolate-level limits and observability options. */
export interface RuntimeOptions {
  /** Name used in diagnostics (e.g. `IsolateLayerAsyncError.layer`). Default `"isolate"`. */
  readonly name?: string;
  /** Upper bound for each `WaitUntil.fork` task. Default 30 s. */
  readonly waitUntilTimeout?: Duration.Input;
  /** Wall-clock budget per invocation (sets `Invocation.deadline`). Default: none. */
  readonly wallClock?: Duration.Input;
  /** Subrequests allowed per invocation. Default 1000. */
  readonly subrequests?: number;
  /** Isolate memory budget options. */
  readonly memory?: import("./services.ts").MemoryBudgetOptions;
  /** Logger installed for every fiber; `false` keeps Effect's default logger. Default `WorkersLogger`. */
  readonly logger?: Logger.Logger<unknown, unknown> | false;
}

/** A built isolate: its context plus the per-invocation settings. */
export interface IsolateRuntime<I = never> {
  readonly name: string;
  readonly context: Context.Context<I | MemoryBudget>;
  readonly memoryBudget: MemoryBudgetService;
  readonly envSpec: EnvSpec | undefined;
  readonly waitUntilTimeout: Duration.Duration;
  readonly wallClockMs: number | undefined;
  readonly subrequests: number;
}

/**
 * Build the isolate scope synchronously. Throws `IsolateLayerAsyncError` if the layer suspends
 * on async work, or the squashed failure if it fails.
 */
export const buildIsolate = <I, E = never>(
  layer: Layer.Layer<I, E, never> | undefined,
  options: RuntimeOptions & { readonly envSpec?: EnvSpec | undefined } = {},
): IsolateRuntime<I> => {
  const name = options.name ?? "isolate";
  const memoryBudget = MemoryBudget.make(options.memory);
  let base = Context.make(Scheduler.Scheduler, scheduler).pipe(
    Context.add(MemoryBudget, memoryBudget),
  );
  if (options.logger !== false) {
    base = Context.add(base, Logger.CurrentLoggers, new Set([options.logger ?? WorkersLogger]));
  }
  let context = base as Context.Context<I | MemoryBudget>;
  if (layer !== undefined) {
    const scope = Scope.makeUnsafe();
    const run = runSyncDraining(Layer.buildWithScope(layer, scope), base);
    if (run.exit === undefined) {
      run.fiber.interruptUnsafe();
      throw new IsolateLayerAsyncError({ layer: name, operation: run.suspendedIn ?? "unknown (name layers with Layer.withSpan)" });
    }
    if (Exit.isFailure(run.exit)) {
      throw Cause.squash(run.exit.cause);
    }
    context = Context.merge(base, run.exit.value) as Context.Context<I | MemoryBudget>;
  }
  return {
    name,
    context,
    memoryBudget,
    envSpec: options.envSpec,
    waitUntilTimeout: Duration.fromInputUnsafe(options.waitUntilTimeout ?? "30 seconds"),
    wallClockMs: options.wallClock === undefined
      ? undefined
      : Duration.toMillis(Duration.fromInputUnsafe(options.wallClock)),
    subrequests: options.subrequests ?? 1000,
  };
};

/** One invocation to run. */
export interface InvocationInput {
  readonly kind: InvocationKind;
  readonly env: unknown;
  readonly ctx: ExecutionContextLike | undefined;
  /** Inbound request (for `cf-ray`, colo and abort → interrupt). */
  readonly request?: Request | undefined;
  /** Extra services for this invocation only. */
  readonly extra?: Context.Context<never> | undefined;
}

const configProviders = new WeakMap<object, ConfigProvider.ConfigProvider>();

const providerFor = (rawEnv: object): ConfigProvider.ConfigProvider => {
  let provider = configProviders.get(rawEnv);
  if (provider === undefined) {
    provider = ConfigProvider.fromUnknown(rawEnv);
    configProviders.set(rawEnv, provider);
  }
  return provider;
};

/**
 * Assemble the invocation context (synchronous, allocation-light). Returns a defect `Exit` when
 * the env fails validation.
 */
export const makeInvocationContext = (
  runtime: IsolateRuntime<any>,
  input: InvocationInput,
): Exit.Exit<Context.Context<any>, never> => {
  const rawEnv = (typeof input.env === "object" && input.env !== null ? input.env : {}) as object;
  if (runtime.envSpec !== undefined) {
    const checked = validateVars(rawEnv, runtime.envSpec);
    if (!checked.ok) return Exit.die(checked.error);
  }
  let context: Context.Context<any> = runtime.context;
  const fromCtx = (input.ctx as { readonly [ExtraContext]?: Context.Context<never> } | undefined)?.[ExtraContext];
  if (fromCtx !== undefined) context = Context.merge(context, fromCtx);
  if (input.extra !== undefined) context = Context.merge(context, input.extra);

  const clock = Context.get(context, Clock.Clock);
  const startedAt = clock.currentTimeMillisUnsafe();
  const id = nextInvocationId();
  const deadline = runtime.wallClockMs === undefined ? Option.none() : Option.some(startedAt + runtime.wallClockMs);
  const ray = input.request?.headers.get("cf-ray") ?? undefined;
  const invocation: InvocationInfo = {
    id,
    kind: input.kind,
    startedAt,
    deadline,
    ...(ray !== undefined ? { ray } : {}),
  };

  context = context.pipe(
    Context.add(Invocation, invocation),
    Context.add(EnvTag, stampEnv(rawEnv, id)),
    Context.add(WaitUntil, makeWaitUntil(input.ctx, runtime.waitUntilTimeout)),
    Context.add(Budget, makeBudget(deadline, runtime.subrequests, runtime.wallClockMs ?? 0)),
    Context.add(CacheContext, makeCacheContext(input.ctx)),
    Context.add(Colo, coloOf(input.request)),
    Context.add(ServerTiming, makeServerTiming()),
    Context.add(ConfigProvider.ConfigProvider, providerFor(rawEnv)),
    Context.add(CurrentExecutionContext, input.ctx),
    Context.add(RawEnv, rawEnv),
  );
  return Exit.succeed(context);
};

/** The raw `ExecutionContext` of the current invocation (internal: cache bridge, testing). */
export const CurrentExecutionContext = Context.Reference<ExecutionContextLike | undefined>(
  "@miraicloud/effect-workers/CurrentExecutionContext",
  { defaultValue: () => undefined },
);

/** The raw, unstamped `env` of the current invocation (internal: cache bridge). */
export const RawEnv = Context.Reference<object>("@miraicloud/effect-workers/RawEnv", {
  defaultValue: () => ({}),
});

/**
 * Run `effect` as one invocation: fresh scope, invocation services, shared scheduler. Aborting
 * `input.request.signal` interrupts the fiber. Resolves with the `Exit`; never rejects.
 */
export const runInvocation = <A, E>(
  runtime: IsolateRuntime<any>,
  input: InvocationInput,
  effect: Effect.Effect<A, E, any>,
): Promise<Exit.Exit<A, E>> => {
  const built = makeInvocationContext(runtime, input);
  if (Exit.isFailure(built)) return Promise.resolve(built as Exit.Exit<never, never>);
  const signal = input.request?.signal;
  return new Promise((resolve) => {
    const fiber = Effect.runForkWith(built.value)(Effect.scoped(effect), {
      scheduler,
      ...(signal !== undefined ? { signal } : {}),
    });
    const exit = fiber.pollUnsafe();
    if (exit !== undefined) {
      resolve(exit);
    } else {
      fiber.addObserver(resolve);
    }
  });
};

/** Run an invocation and throw its squashed cause on failure (queue, cron, email, tail). */
export const runInvocationOrThrow = async <A, E>(
  runtime: IsolateRuntime<any>,
  input: InvocationInput,
  effect: Effect.Effect<A, E, any>,
): Promise<A> => {
  const exit = await runInvocation(runtime, input, effect);
  if (Exit.isSuccess(exit)) return exit.value;
  throw Cause.squash(exit.cause);
};
