// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * `@miraicloud/effect-workers/entrypoint`: typed Workers RPC entrypoints and Workflows.
 *
 * - `Entrypoint.make` builds a `WorkerEntrypoint` class whose methods are Effect handlers.
 *   Every call is a fresh `"rpc"` invocation with `EntrypointProps` decoded from `ctx.props`,
 *   and returns an `RpcExit` envelope (Schema-encoded success / typed failure / defect message).
 * - `Rpc.stub` is the typed caller over a Service Binding, `ctx.exports` entry or any object
 *   with the same methods: it encodes the payload, awaits the envelope and decodes it into
 *   `Effect<A, E | RpcDefect>`. `Rpc.define` declares a schema-only contract that both sides
 *   can import; `Rpc.implement` / `Rpc.method` attach handlers with full inference.
 * - `Entrypoint.cached` is `Worker.make(options).Cached`, for a dedicated cache Worker.
 * - `Workflow.make` builds a thin `WorkflowEntrypoint`: `Step.do` encodes its result with a
 *   Schema (canonical JSON) before handing it to the platform and decodes it on every replay;
 *   `Step.sleep`, `Step.sleepUntil` and `Step.waitForEvent` wrap the platform `step` structurally.
 *
 * No `cloudflare:workers` import: base classes come from `#cloudflare-workers`.
 */

import { Cause, Context, Duration, Effect, Exit, type Layer, Option, Schema } from "effect";
import { WorkerEntrypoint, WorkflowEntrypoint } from "#cloudflare-workers";
import { buildIsolate, type IsolateRuntime, runInvocation, type RuntimeOptions } from "./runtime/engine.ts";
import { envSpecOf, type WorkerEnv } from "./runtime/env.ts";
import { type FetchFunction, type FetchHandler, FetchCompileId, isCompilableFetch } from "./runtime/protocol.ts";
import { fromExit, RpcDefect, type RpcExit, toEffect } from "./runtime/rpc-exit.ts";
import { scheduler } from "./runtime/scheduler.ts";
import {
  type CachedEntrypointClass,
  make as makeWorker,
  type WorkerBaseOptions,
  type WorkerOptions,
  type WorkerOptionsWithIsolate,
  type WorkerServices,
} from "./runtime/worker.ts";

// -----------------------------------------------------------------------------
// Shared helpers
// -----------------------------------------------------------------------------

const messageOf = (u: unknown): string =>
  u instanceof Error ? `${u.name}: ${u.message}` : typeof u === "string" ? u : "Unknown error";

const defectEnvelope = (message: string): RpcExit => ({ _tag: "Defect", message });

const exitToEnvelope = (exit: Exit.Exit<RpcExit, unknown>): RpcExit =>
  Exit.isSuccess(exit) ? exit.value : Effect.runSync(fromExit(exit as Exit.Exit<never, never>));

const noStore = (status: number, body: string): Response =>
  new Response(body, {
    status,
    headers: { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" },
  });

// -----------------------------------------------------------------------------
// EntrypointProps
// -----------------------------------------------------------------------------

const PROPS_KEY = "@miraicloud/effect-workers/EntrypointProps";
const PropsSchemaId: unique symbol = Symbol.for("@miraicloud/effect-workers/EntrypointPropsSchema") as never;

/**
 * `ctx.props` of the current entrypoint call, decoded with the entrypoint's `props` schema
 * (the raw value when no schema is declared). Use `Entrypoint.props(schema)` for a typed view.
 */
export class EntrypointProps extends Context.Service<EntrypointProps, unknown>()(PROPS_KEY) {}

/** A typed view of `EntrypointProps`, yielded as `const { tenant } = yield* Props`. */
export interface PropsDeclaration<T> extends Context.Service<EntrypointProps, T> {
  readonly [PropsSchemaId]: Schema.Codec<T, any>;
}

/**
 * Declare the props an entrypoint expects (`ctx.props`, set by the caller's binding or
 * `ctx.exports.Name({ props })`). Pass the result as `Entrypoint.make({ props })` and yield it
 * inside handlers.
 */
export const props = <T>(schema: Schema.Codec<T, any>): PropsDeclaration<T> =>
  Object.assign(Context.Service<EntrypointProps, T>(PROPS_KEY), { [PropsSchemaId]: schema }) as unknown as PropsDeclaration<
    T
  >;

const propsSchemaOf = (
  input: Schema.Codec<any, any> | PropsDeclaration<any> | undefined,
): Schema.Codec<any, any> | undefined => {
  if (input === undefined) return undefined;
  const declared = (input as { readonly [PropsSchemaId]?: Schema.Codec<any, any> })[PropsSchemaId];
  return declared ?? (input as Schema.Codec<any, any>);
};

// -----------------------------------------------------------------------------
// RPC contracts
// -----------------------------------------------------------------------------

/** Schemas of one RPC method: payload (argument), success and typed failure. */
export interface RpcMethodSchemas<P, A, E> {
  readonly payload?: Schema.Codec<P, any> | undefined;
  readonly success?: Schema.Codec<A, any> | undefined;
  readonly error?: Schema.Codec<E, any> | undefined;
}

/** One RPC method: its schemas plus the handler. */
export interface RpcMethod<P, A, E, R> extends RpcMethodSchemas<P, A, E> {
  readonly handler: (payload: P) => Effect.Effect<A, E, R>;
}

/** A schema-only RPC contract, shared by the entrypoint and its callers. */
export type RpcSpec = Readonly<Record<string, RpcMethodSchemas<any, any, any>>>;

/** Payload type of an RPC method (`void` when it takes none). */
export type PayloadOf<M> = M extends RpcMethodSchemas<infer P, any, any> ? P : never;
/** Success type of an RPC method. */
export type SuccessOf<M> = M extends RpcMethodSchemas<any, infer A, any> ? A : never;
/** Typed failure of an RPC method. */
export type ErrorOf<M> = M extends RpcMethodSchemas<any, any, infer E> ? E : never;

type SchemaType<M, K extends string, Fallback> = M extends { readonly [P in K]: Schema.Codec<infer T, any> } ? T
  : Fallback;

/** The normalized contract `Rpc.define` returns. */
export type DefinedSpec<S> = {
  readonly [K in keyof S]: RpcMethodSchemas<
    SchemaType<S[K], "payload", void>,
    SchemaType<S[K], "success", void>,
    SchemaType<S[K], "error", never>
  >;
};

/** Handlers implementing a contract `S`. */
export type RpcHandlers<S> = {
  readonly [K in keyof S]: (payload: PayloadOf<S[K]>) => Effect.Effect<SuccessOf<S[K]>, ErrorOf<S[K]>, any>;
};

/** What `Rpc.implement(spec, handlers)` returns. */
export type Implemented<S, H> = {
  readonly [K in keyof S]: RpcMethod<
    PayloadOf<S[K]>,
    SuccessOf<S[K]>,
    ErrorOf<S[K]>,
    K extends keyof H ? H[K] extends (...args: any) => infer Fx ? Effect.Services<Fx> : never : never
  >;
};

/** Arguments of a client method: optional when the payload is `void`. */
export type PayloadArgs<P> = [P] extends [void] ? [payload?: P] : [payload: P];

/** The typed caller `Rpc.stub` returns. */
export type RpcClient<S> = {
  readonly [K in keyof S]: (
    ...args: PayloadArgs<PayloadOf<S[K]>>
  ) => Effect.Effect<SuccessOf<S[K]>, ErrorOf<S[K]> | RpcDefect>;
};

/** Declare a schema-only RPC contract (importable by callers without the handlers). */
export const define = <const S extends Readonly<Record<string, RpcMethodSchemas<any, any, any>>>>(spec: S): DefinedSpec<S> =>
  spec as unknown as DefinedSpec<S>;

/** Declare one RPC method with full inference of its payload, success and error types. */
export const method = <P = void, A = void, E = never, R = never>(m: RpcMethod<P, A, E, R>): RpcMethod<P, A, E, R> => m;

/** Attach handlers to a contract from `Rpc.define`. */
export const implement = <S extends RpcSpec, H extends RpcHandlers<S>>(spec: S, handlers: H): Implemented<S, H> => {
  const out: Record<string, RpcMethod<any, any, any, any>> = {};
  for (const name of Object.keys(spec)) {
    const handler = (handlers as Record<string, ((payload: unknown) => Effect.Effect<unknown, unknown, unknown>) | undefined>)[name];
    if (handler === undefined) throw new TypeError(`Rpc.implement: missing handler "${name}"`);
    out[name] = { ...spec[name], handler };
  }
  return out as Implemented<S, H>;
};

/** Anything carrying an RPC contract as a static `rpc` (an `Entrypoint.make` class). */
export interface HasRpc<S> {
  readonly rpc: S;
}

/**
 * Typed caller for an entrypoint reached through a Service Binding, `ctx.exports`, or any
 * object exposing the same methods. Each call Schema-encodes the payload, awaits the method's
 * `RpcExit` envelope and decodes it; transport failures and defects become `RpcDefect`.
 */
export function stub<S extends RpcSpec>(binding: unknown, spec: (abstract new(...args: any) => any) & HasRpc<S>): RpcClient<S>;
export function stub<S extends RpcSpec>(binding: unknown, spec: S): RpcClient<S>;
export function stub(binding: unknown, specOrClass: unknown): RpcClient<RpcSpec> {
  const spec = (typeof specOrClass === "function" ? (specOrClass as unknown as HasRpc<RpcSpec>).rpc : specOrClass) as RpcSpec;
  const client: Record<string, (payload?: unknown) => Effect.Effect<unknown, unknown>> = {};
  for (const name of Object.keys(spec)) {
    const schemas = spec[name]!;
    const encode = schemas.payload === undefined ? undefined : Schema.encodeUnknownEffect(schemas.payload);
    client[name] = (payload) =>
      Effect.gen(function* () {
        const encoded = encode === undefined ? payload : yield* encode(payload).pipe(
          Effect.mapError(() => new RpcDefect({ message: `Rpc.stub: failed to encode payload for "${name}"` })),
        );
        const envelope = yield* Effect.tryPromise({
          try: () => {
            const fn = (binding as Record<string, unknown> | null | undefined)?.[name];
            if (typeof fn !== "function") throw new TypeError(`RPC method "${name}" not found on binding`);
            // Not `fn.call(...)`: on a workerd RPC stub that is a remote method named "call" (#10).
            return Promise.resolve(Reflect.apply(fn, binding, [encoded]));
          },
          catch: (cause) => new RpcDefect({ message: messageOf(cause) }),
        });
        return yield* toEffect(envelope, schemas);
      });
  }
  return client as RpcClient<RpcSpec>;
}

/** Typed Workers RPC contracts and callers. */
export const Rpc = {
  define,
  method,
  implement,
  stub,
} as const;

// -----------------------------------------------------------------------------
// Entrypoint.make
// -----------------------------------------------------------------------------

/** Services available to entrypoint handlers on top of the isolate layer's output. */
export type EntrypointServices = WorkerServices | EntrypointProps;

/** Base options of `Entrypoint.make`, shared with or without an `isolate` layer. */
export interface EntrypointBaseOptions<
  I = never,
  Rpcs extends Readonly<Record<string, RpcMethod<any, any, any, any>>> = {},
> extends RuntimeOptions {
  /** `Worker.env<Env>(vars?)` declaration: validates vars once per isolate. */
  readonly env?: WorkerEnv<any> | undefined;
  /** Schema (or `Entrypoint.props(schema)` declaration) decoding `ctx.props`. */
  readonly props?: Schema.Codec<any, any> | PropsDeclaration<any> | undefined;
  /** RPC methods: `Rpc.method(...)`, `Rpc.implement(spec, handlers)` or plain objects. */
  readonly rpc?:
    | (Rpcs & { readonly [K in keyof Rpcs]: RpcMethod<any, any, any, NoInfer<I> | EntrypointServices> })
    | undefined;
  /** HTTP handler for `binding.fetch(request)`. */
  readonly fetch?: FetchHandler<NoInfer<I> | EntrypointServices> | undefined;
}

/** Options of `Entrypoint.make` with an isolate layer (`RIn` must be `never`). */
export interface EntrypointOptionsWithIsolate<
  I,
  IE = never,
  Rpcs extends Readonly<Record<string, RpcMethod<any, any, any, any>>> = {},
> extends EntrypointBaseOptions<I, Rpcs> {
  /** Isolate-scoped services, built synchronously at module load. Must not require anything. */
  readonly isolate: Layer.Layer<I, IE, never>;
}

/** Options of `Entrypoint.make` (with or without an isolate layer). */
export type EntrypointOptions<
  I = never,
  IE = never,
  Rpcs extends Readonly<Record<string, RpcMethod<any, any, any, any>>> = {},
> =
  | EntrypointOptionsWithIsolate<I, IE, Rpcs>
  | (EntrypointBaseOptions<never, Rpcs> & { readonly isolate?: undefined });

/** Instance methods of an `Entrypoint.make` class. */
export type EntrypointMethods<Rpcs> = {
  readonly [K in keyof Rpcs]: (payload: PayloadOf<Rpcs[K]>) => Promise<RpcExit>;
};

/** What `Entrypoint.make` returns: extend it (`export class Api extends Entrypoint.make(...) {}`). */
export interface EntrypointClass<Rpcs, I = never> {
  new(ctx: any, env: any): { readonly ctx: any; readonly env: any } & EntrypointMethods<Rpcs> & {
    fetch(request: Request): Promise<Response>;
  };
  /** The RPC contract, for `Rpc.stub(binding, ThisClass)`. */
  readonly rpc: Rpcs;
  /** The built isolate. */
  readonly runtime: IsolateRuntime<I>;
}

const RESERVED = new Set(["constructor", "fetch", "ctx", "env", "connect", "queue", "scheduled", "tail", "email", "alarm"]);

/**
 * Build a `WorkerEntrypoint` class serving typed RPC methods (and optionally `fetch`). Every
 * call runs as a fresh invocation (kind `"rpc"`, `"fetch"` for `fetch`) with `EntrypointProps`
 * decoded from `ctx.props`; RPC methods return `RpcExit` envelopes for `Rpc.stub`.
 *
 * ```ts
 * const Props = Entrypoint.props(Schema.Struct({ tenant: Schema.String }));
 * export class Accounts extends Entrypoint.make({
 *   props: Props,
 *   rpc: {
 *     balance: Rpc.method({
 *       payload: AccountId,
 *       success: Money,
 *       error: NotFound,
 *       handler: (id) => Effect.flatMap(Props, ({ tenant }) => lookup(tenant, id)),
 *     }),
 *   },
 * }) {}
 * ```
 */
export function make<
  I,
  IE = never,
  const Rpcs extends Readonly<Record<string, RpcMethod<any, any, any, any>>> = {},
>(options: EntrypointOptionsWithIsolate<I, IE, Rpcs>): EntrypointClass<Rpcs, I>;
export function make<
  const Rpcs extends Readonly<Record<string, RpcMethod<any, any, any, any>>> = {},
>(options: EntrypointBaseOptions<never, Rpcs> & { readonly isolate?: undefined }): EntrypointClass<Rpcs, never>;
export function make<
  I = never,
  IE = never,
  const Rpcs extends Readonly<Record<string, RpcMethod<any, any, any, any>>> = {},
>(options: EntrypointOptions<I, IE, Rpcs>): EntrypointClass<Rpcs, I> {
  const envSpec = options.env === undefined ? undefined : envSpecOf(options.env);
  const runtime = buildIsolate(options.isolate as Layer.Layer<any, any, never> | undefined, { ...options, envSpec });
  const propsSchema = propsSchemaOf(options.props);
  const decodeProps = propsSchema === undefined ? undefined : Schema.decodeUnknownExit(propsSchema);
  const rpc = (options.rpc ?? {}) as Rpcs;

  const fetchFn: FetchFunction<any> | undefined = options.fetch === undefined
    ? undefined
    : isCompilableFetch(options.fetch)
    ? options.fetch[FetchCompileId](runtime.context)
    : options.fetch;

  /** Context with `EntrypointProps`, or `undefined` when `ctx.props` does not decode. */
  const propsContext = (ctx: unknown): Context.Context<never> | undefined => {
    const raw = (ctx as { readonly props?: unknown } | undefined)?.props;
    if (decodeProps === undefined) return Context.make(EntrypointProps, raw) as Context.Context<never>;
    const exit = decodeProps(raw);
    return Exit.isSuccess(exit) ? (Context.make(EntrypointProps, exit.value) as Context.Context<never>) : undefined;
  };

  class Entrypoint extends WorkerEntrypoint {
    static readonly rpc = rpc;
    static readonly runtime = runtime;

    async fetch(request: Request): Promise<Response> {
      if (fetchFn === undefined) return noStore(404, "Not Found");
      const extra = propsContext(this.ctx);
      if (extra === undefined) return noStore(500, "Internal Server Error");
      const exit = await runInvocation(runtime, { kind: "fetch", env: this.env, ctx: this.ctx, request, extra }, fetchFn(request));
      if (Exit.isSuccess(exit)) return exit.value;
      if (Cause.hasInterruptsOnly(exit.cause)) return new Response(null, { status: 499 });
      console.error({ level: "ERROR", message: "Unhandled entrypoint fetch failure", cause: Cause.pretty(exit.cause) });
      return noStore(500, "Internal Server Error");
    }
  }

  for (const name of Object.keys(rpc)) {
    if (RESERVED.has(name)) throw new TypeError(`Entrypoint.make: "${name}" cannot be an RPC method name`);
    const spec = rpc[name] as RpcMethod<unknown, unknown, unknown, unknown>;
    const decodePayload = spec.payload === undefined ? undefined : Schema.decodeUnknownEffect(spec.payload);
    const invoke = async function (this: WorkerEntrypoint, payload: unknown): Promise<RpcExit> {
      const extra = propsContext(this.ctx);
      if (extra === undefined) return defectEnvelope("Entrypoint: invalid ctx.props");
      const program: Effect.Effect<RpcExit, never, unknown> = decodePayload === undefined
        ? fromExitOf(spec, Effect.suspend(() => spec.handler(payload)))
        : Effect.flatMap(Effect.exit(decodePayload(payload)), (decoded) =>
          Exit.isSuccess(decoded)
            ? fromExitOf(spec, Effect.suspend(() => spec.handler(decoded.value)))
            : Effect.succeed(defectEnvelope(`Entrypoint: invalid payload for "${name}"`)));
      const exit = await runInvocation(runtime, { kind: "rpc", env: this.env, ctx: this.ctx, extra }, program);
      return exitToEnvelope(exit);
    };
    Object.defineProperty(Entrypoint.prototype, name, { value: invoke, writable: true, configurable: true });
  }

  return Entrypoint as unknown as EntrypointClass<Rpcs, I>;
}

const fromExitOf = (
  schemas: RpcMethodSchemas<unknown, unknown, unknown>,
  effect: Effect.Effect<unknown, unknown, unknown>,
): Effect.Effect<RpcExit, never, unknown> => Effect.flatMap(Effect.exit(effect), (exit) => fromExit(exit, schemas));

/** A dedicated cache Worker's entrypoint: `Worker.make(options).Cached`. */
export function cached<I, IE = never>(options: WorkerOptionsWithIsolate<I, IE>): CachedEntrypointClass;
export function cached(options: WorkerBaseOptions<never> & { readonly isolate?: undefined }): CachedEntrypointClass;
export function cached<I = never, IE = never>(options: WorkerOptions<I, IE>): CachedEntrypointClass {
  return makeWorker(options as WorkerOptionsWithIsolate<I, IE>).Cached;
}

/** Typed `WorkerEntrypoint` classes. */
export const Entrypoint = {
  make,
  props,
  cached,
} as const;

// -----------------------------------------------------------------------------
// Workflows
// -----------------------------------------------------------------------------

/** Minimal shape of a Workflows `WorkflowEvent`. */
export interface WorkflowEventLike<T = unknown> {
  readonly payload: T;
  readonly timestamp: Date;
  readonly instanceId: string;
}

/** Platform retry/timeout config for one `step.do`. */
export interface WorkflowStepConfigLike {
  readonly retries?: {
    readonly limit: number;
    readonly delay: string | number;
    readonly backoff?: "constant" | "linear" | "exponential";
  };
  readonly timeout?: string | number;
}

/** An event delivered to `step.waitForEvent`. */
export interface WorkflowStepEventLike<T = unknown> {
  readonly payload: T;
  readonly timestamp: Date;
  readonly type: string;
}

/** Minimal shape of the platform `WorkflowStep`. */
export interface WorkflowStepLike {
  do(
    name: string,
    ...args: [callback: () => Promise<unknown>] | [config: WorkflowStepConfigLike, callback: () => Promise<unknown>]
  ): Promise<unknown>;
  sleep(name: string, duration: string | number): Promise<void>;
  sleepUntil(name: string, timestamp: Date | number): Promise<void>;
  waitForEvent(name: string, options: { readonly type: string; readonly timeout?: string | number }): Promise<WorkflowStepEventLike>;
}

/** A platform step failed (retries exhausted, timed out) or its stored value failed to decode. */
export class StepError extends Schema.TaggedError<StepError>()("@miraicloud/effect-workers/StepError", {
  step: Schema.String,
  message: Schema.String,
}) {}

/** Options of `Step.do`. */
export interface StepDoOptions<A> {
  /** Schema of the step's result, stored as canonical JSON (`Schema.toCodecJson`). */
  readonly schema?: Schema.Codec<A, any> | undefined;
  /** Platform retries for this step. */
  readonly retries?: {
    readonly limit: number;
    readonly delay: Duration.Input;
    readonly backoff?: "constant" | "linear" | "exponential";
  } | undefined;
  /** Platform timeout per attempt. */
  readonly timeout?: Duration.Input | undefined;
}

/** Options of `Step.waitForEvent`. */
export interface WaitForEventOptions<A> {
  readonly type: string;
  /** Schema of the event payload (canonical JSON). */
  readonly schema: Schema.Codec<A, any>;
  readonly timeout?: Duration.Input | undefined;
}

/** The Effect view of the platform `step` object. */
export interface StepApi {
  /**
   * Run `effect` as a durable step: its result is encoded with `schema` before the platform
   * stores it, and decoded from storage on every replay. A typed failure of the last attempt
   * fails the step with that error; other platform rejections fail with `StepError`.
   */
  readonly do: <A, E, R>(
    name: string,
    options: StepDoOptions<A>,
    effect: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | StepError, R>;
  /** Durable sleep. */
  readonly sleep: (name: string, duration: Duration.Input) => Effect.Effect<void>;
  /** Durable sleep until an instant. */
  readonly sleepUntil: (name: string, at: Date | number) => Effect.Effect<void>;
  /** Wait for an event of `type`, decoding its payload with `schema`. */
  readonly waitForEvent: <A>(name: string, options: WaitForEventOptions<A>) => Effect.Effect<WorkflowStepEventLike<A>, StepError>;
  /** The platform `step` object. */
  readonly raw: WorkflowStepLike;
}

/** The current Workflow step API (provided inside `Workflow.make` runs). */
export class WorkflowStep extends Context.Service<WorkflowStep, StepApi>()("@miraicloud/effect-workers/WorkflowStep") {}

const toMillis = (input: Duration.Input): number => Duration.toMillis(Duration.fromInputUnsafe(input));

const jsonCodec = <A>(schema: Schema.Codec<A, any>) => Schema.toCodecJson(schema) as unknown as Schema.Codec<A, unknown>;

/** Wrap a platform `step` object. */
export const makeStep = (step: WorkflowStepLike): StepApi => ({
  raw: step,
  do: <A, E, R>(name: string, options: StepDoOptions<A>, effect: Effect.Effect<A, E, R>) =>
    Effect.withFiber<A, E | StepError, R>((fiber) => {
      const codec = options.schema === undefined ? undefined : jsonCodec(options.schema);
      const encoded: Effect.Effect<unknown, E, R> = codec === undefined
        ? effect
        : Effect.flatMap(effect, (a) => Effect.orDie(Schema.encodeUnknownEffect(codec)(a)));
      let failure: Option.Option<E> = Option.none();
      const callback = async (): Promise<unknown> => {
        failure = Option.none();
        const exit = await Effect.runPromiseExitWith(fiber.context as Context.Context<R>)(Effect.scoped(encoded), {
          scheduler,
        });
        if (Exit.isSuccess(exit)) return exit.value;
        failure = Cause.findErrorOption(exit.cause);
        throw Cause.squash(exit.cause);
      };
      const config: WorkflowStepConfigLike | undefined = options.retries === undefined && options.timeout === undefined
        ? undefined
        : {
          ...(options.retries === undefined ? {} : {
            retries: {
              limit: options.retries.limit,
              delay: toMillis(options.retries.delay),
              ...(options.retries.backoff === undefined ? {} : { backoff: options.retries.backoff }),
            },
          }),
          ...(options.timeout === undefined ? {} : { timeout: toMillis(options.timeout) }),
        };
      return Effect.tryPromise({
        try: () => (config === undefined ? step.do(name, callback) : step.do(name, config, callback)),
        catch: (cause): E | StepError =>
          Option.isSome(failure) ? failure.value : new StepError({ step: name, message: messageOf(cause) }),
      }).pipe(
        Effect.flatMap((stored) =>
          codec === undefined
            ? Effect.succeed(stored as A)
            : Schema.decodeUnknownEffect(codec)(stored).pipe(
              Effect.mapError(() => new StepError({ step: name, message: "stored step result failed to decode" })),
            )
        ),
      );
    }),
  sleep: (name, duration) => Effect.promise(() => step.sleep(name, toMillis(duration))),
  sleepUntil: (name, at) => Effect.promise(() => step.sleepUntil(name, at)),
  waitForEvent: <A>(name: string, options: WaitForEventOptions<A>) => {
    const decode = Schema.decodeUnknownEffect(jsonCodec(options.schema));
    return Effect.tryPromise({
      try: () =>
        step.waitForEvent(
          name,
          options.timeout === undefined ? { type: options.type } : { type: options.type, timeout: toMillis(options.timeout) },
        ),
      catch: (cause) => new StepError({ step: name, message: messageOf(cause) }),
    }).pipe(
      Effect.flatMap((event) =>
        decode(event.payload).pipe(
          Effect.map((payload): WorkflowStepEventLike<A> => ({ payload, timestamp: event.timestamp, type: event.type })),
          Effect.mapError(() => new StepError({ step: name, message: `event "${options.type}" payload failed to decode` })),
        )
      ),
    );
  },
});

/** `Step.*` accessors over the current `WorkflowStep`. */
export const Step = {
  do: <A, E, R>(
    name: string,
    options: StepDoOptions<A>,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E | StepError, R | WorkflowStep> =>
    Effect.flatMap(Effect.service(WorkflowStep), (step) => step.do(name, options, effect)),
  sleep: (name: string, duration: Duration.Input): Effect.Effect<void, never, WorkflowStep> =>
    Effect.flatMap(Effect.service(WorkflowStep), (step) => step.sleep(name, duration)),
  sleepUntil: (name: string, at: Date | number): Effect.Effect<void, never, WorkflowStep> =>
    Effect.flatMap(Effect.service(WorkflowStep), (step) => step.sleepUntil(name, at)),
  waitForEvent: <A>(
    name: string,
    options: WaitForEventOptions<A>,
  ): Effect.Effect<WorkflowStepEventLike<A>, StepError, WorkflowStep> =>
    Effect.flatMap(Effect.service(WorkflowStep), (step) => step.waitForEvent(name, options)),
} as const;

/** The decoded event handed to `Workflow.make({ run })`. */
export interface WorkflowEvent<P> {
  readonly payload: P;
  readonly timestamp: Date;
  readonly instanceId: string;
}

/** Services available to a workflow body on top of the isolate layer's output. */
export type WorkflowServices = WorkerServices | WorkflowStep;

/** Base options of `Workflow.make`, shared with or without an `isolate` layer. */
export interface WorkflowBaseOptions<I = never, P = unknown, A = void, E = never> extends RuntimeOptions {
  readonly env?: WorkerEnv<any> | undefined;
  /** Schema of the instance params (canonical JSON). Decode failure fails the instance. */
  readonly params?: Schema.Codec<P, any> | undefined;
  /** Schema of the run's result (canonical JSON). */
  readonly result?: Schema.Codec<A, any> | undefined;
  /** The workflow body. */
  readonly run: (event: WorkflowEvent<P>, step: StepApi) => Effect.Effect<A, E, NoInfer<I> | WorkflowServices>;
}

/** Options of `Workflow.make` with an isolate layer (`RIn` must be `never`). */
export interface WorkflowOptionsWithIsolate<I, IE = never, P = unknown, A = void, E = never>
  extends WorkflowBaseOptions<I, P, A, E>
{
  /** Isolate-scoped services, built synchronously at module load. Must not require anything. */
  readonly isolate: Layer.Layer<I, IE, never>;
}

/** Options of `Workflow.make` (with or without an isolate layer). */
export type WorkflowOptions<I = never, IE = never, P = unknown, A = void, E = never> =
  | WorkflowOptionsWithIsolate<I, IE, P, A, E>
  | (WorkflowBaseOptions<never, P, A, E> & { readonly isolate?: undefined });

/** What `Workflow.make` returns: extend it (`export class Pipeline extends Workflow.make(...) {}`). */
export interface WorkflowClass<I = never> {
  new(ctx: any, env: any): { readonly ctx: any; readonly env: any } & {
    run(event: WorkflowEventLike, step: WorkflowStepLike): Promise<unknown>;
  };
  readonly runtime: IsolateRuntime<I>;
}

/**
 * Build a `WorkflowEntrypoint` whose `run` is an Effect. Each run is a fresh invocation (kind
 * `"rpc"`) with `WorkflowStep` provided; a failure is thrown to the platform (typed errors as
 * themselves), so the instance errors.
 */
export function makeWorkflow<I, IE = never, P = unknown, A = void, E = never>(
  options: WorkflowOptionsWithIsolate<I, IE, P, A, E>,
): WorkflowClass<I>;
export function makeWorkflow<P = unknown, A = void, E = never>(
  options: WorkflowBaseOptions<never, P, A, E> & { readonly isolate?: undefined },
): WorkflowClass<never>;
export function makeWorkflow<I = never, IE = never, P = unknown, A = void, E = never>(
  options: WorkflowOptions<I, IE, P, A, E>,
): WorkflowClass<I> {
  const envSpec = options.env === undefined ? undefined : envSpecOf(options.env);
  const runtime = buildIsolate(options.isolate as Layer.Layer<any, any, never> | undefined, { ...options, envSpec });
  const decodeParams = options.params === undefined ? undefined : Schema.decodeUnknownEffect(jsonCodec(options.params));
  const encodeResult = options.result === undefined ? undefined : Schema.encodeUnknownEffect(jsonCodec(options.result));

  class Workflow extends WorkflowEntrypoint {
    static readonly runtime = runtime;

    async run(event: WorkflowEventLike, step: WorkflowStepLike): Promise<unknown> {
      const api = makeStep(step);
      const program = Effect.gen(function* () {
        const payload = decodeParams === undefined
          ? (event.payload as P)
          : yield* decodeParams(event.payload).pipe(
            Effect.catchCause(() => Effect.die(new Error("Workflow: invalid params"))),
          );
        const result = yield* options.run({ payload, timestamp: event.timestamp, instanceId: event.instanceId }, api).pipe(
          Effect.provideService(WorkflowStep, api),
        );
        return encodeResult === undefined ? result : yield* Effect.orDie(encodeResult(result));
      });
      const exit = await runInvocation(runtime, { kind: "rpc", env: this.env, ctx: this.ctx }, program);
      if (Exit.isSuccess(exit)) return exit.value;
      if (Cause.hasInterruptsOnly(exit.cause)) throw new Error("Workflow run interrupted");
      throw Cause.squash(exit.cause);
    }
  }

  return Workflow as unknown as WorkflowClass<I>;
}

/** Effect-native Cloudflare Workflows. */
export const Workflow = {
  make: makeWorkflow,
  makeStep,
} as const;
