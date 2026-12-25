// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * `@miraicloud/effect-workers/durable-object`: Durable Objects with three scopes.
 *
 * - **Isolate scope**: built synchronously once per class, at module load (`buildIsolate`).
 * - **Object scope**: the `object` layer, built once per instance inside
 *   `ctx.blockConcurrencyWhile` (async allowed), bounded by `objectTimeout` (default 15 s,
 *   leaving headroom under the platform's 30 s limit). It sees the raw, unstamped `Env` and the
 *   `DurableObjectState` service, and lives as long as the instance.
 * - **Invocation scope**: every RPC call, `fetch`, alarm and WebSocket event is a fresh
 *   invocation (`Invocation`, stamped `Env`, `WaitUntil`, `Budget`, ...) on top of the object scope.
 *
 * Also provided: schema-typed RPC methods returning `RpcExit` envelopes plus a typed caller
 * (`DurableObject.stub`), WebSocket Hibernation handlers (`Hibernation.handlers`) and a
 * SQLite-backed multiplexer of named alarms over the single `storage.setAlarm` (`Alarms`).
 *
 * Every Cloudflare type is structural: no `@cloudflare/workers-types` dependency and no direct
 * `cloudflare:workers` import (the base class comes from `#cloudflare-workers`).
 */

import { Cause, Clock, ConfigProvider, Context, Duration, Effect, Exit, Layer, Option, Schema, Scope } from "effect";
import { DurableObject as DurableObjectBase } from "#cloudflare-workers";
import {
  buildIsolate,
  ExtraContext,
  type InvocationServices,
  type IsolateRuntime,
  runInvocation,
  type RuntimeOptions,
} from "./runtime/engine.ts";
import { type Env, EnvTag, envSpecOf, validateVars, type WorkerEnv } from "./runtime/env.ts";
import type { InvocationKind } from "./runtime/invocation.ts";
import { type FetchFunction, type FetchHandler, FetchCompileId, isCompilableFetch } from "./runtime/protocol.ts";
import { RpcDefect, RpcExit } from "./runtime/rpc-exit.ts";
import { scheduler } from "./runtime/scheduler.ts";
import type { MemoryBudget } from "./runtime/services.ts";

// -----------------------------------------------------------------------------
// Structural Cloudflare types
// -----------------------------------------------------------------------------

/** Minimal `SqlStorageCursor` shape. */
export interface SqlCursorLike {
  toArray(): Array<Record<string, unknown>>;
}

/** Minimal `SqlStorage` shape (`ctx.storage.sql`, SQLite-backed Durable Objects). */
export interface SqlStorageLike {
  exec(query: string, ...bindings: Array<unknown>): SqlCursorLike;
}

/** Minimal `DurableObjectStorage` shape (SQLite + optional KV methods). */
export interface DurableObjectStorageLike {
  readonly sql: SqlStorageLike;
  /** Execute `closure` synchronously inside an atomic SQLite transaction (rolls back on throw). */
  transactionSync<T>(closure: () => T): T;
  get?<T = unknown>(key: string): Promise<T | undefined>;
  get?<T = unknown>(keys: ReadonlyArray<string>): Promise<Map<string, T>>;
  put?<T>(key: string, value: T): Promise<void>;
  put?<T>(entries: Record<string, T>): Promise<void>;
  delete?(key: string): Promise<boolean>;
  delete?(keys: ReadonlyArray<string>): Promise<number>;
  list?<T = unknown>(options?: {
    readonly start?: string;
    readonly startAfter?: string;
    readonly end?: string;
    readonly prefix?: string;
    readonly reverse?: boolean;
    readonly limit?: number;
  }): Promise<Map<string, T>>;
  getAlarm(): Promise<number | null>;
  setAlarm(scheduledTime: number | Date): Promise<void>;
  deleteAlarm(): Promise<void>;
  deleteAll?(): Promise<void>;
}

/** Minimal server-side `WebSocket` shape used by Hibernation. */
export interface WebSocketLike {
  send(message: string | ArrayBuffer | ArrayBufferView): void;
  close(code?: number, reason?: string): void;
  serializeAttachment(value: unknown): void;
  deserializeAttachment(): unknown;
}

/** Minimal `DurableObjectState` shape (the `ctx` of a Durable Object). */
export interface DurableObjectStateLike {
  readonly id: { toString(): string; readonly name?: string | undefined };
  readonly storage: DurableObjectStorageLike;
  waitUntil(promise: Promise<unknown>): void;
  blockConcurrencyWhile<T>(callback: () => Promise<T>): Promise<T>;
  abort?(reason?: string): void;
  acceptWebSocket?(ws: WebSocketLike, tags?: Array<string>): void;
  getWebSockets?(tag?: string): Array<WebSocketLike>;
  setWebSocketAutoResponse?(pair?: unknown): void;
}

/** Minimal `DurableObjectNamespace` shape. */
export interface DurableObjectNamespaceLike<TStub = unknown> {
  idFromName(name: string): unknown;
  get(id: any, options?: { readonly locationHint?: any }): TStub;
  getByName?(name: string): TStub;
  jurisdiction?(name: string): DurableObjectNamespaceLike<TStub>;
}

/** Routing options for `DurableObject.namedStub` and `DurableObject.stub`. */
export interface DurableObjectStubOptions {
  /** Optional Cloudflare location hint (e.g. `"wnam"`, `"weur"`, `"apac"`). */
  readonly locationHint?: string | undefined;
  /** Optional Cloudflare hard jurisdiction (e.g. `"eu"`, `"fedramp"`). Calls `ns.jurisdiction(jurisdiction)` before `idFromName` + `get`. */
  readonly jurisdiction?: string | undefined;
}

// -----------------------------------------------------------------------------
// Services and errors
// -----------------------------------------------------------------------------

/** The Durable Object's `ctx` (storage, WebSockets, ...), available in object and invocation scopes. */
export class DurableObjectState extends Context.Service<DurableObjectState, DurableObjectStateLike>()(
  "@miraicloud/effect-workers/DurableObjectState",
) {}

/** The object scope did not finish building within `objectTimeout`. */
export class ObjectScopeTimeout extends Schema.TaggedError<ObjectScopeTimeout>()(
  "@miraicloud/effect-workers/ObjectScopeTimeout",
  {
    /** Name of the Durable Object class (`name` option, default `"durable-object"`). */
    object: Schema.String,
    /** The timeout that was exceeded, in milliseconds. */
    millis: Schema.Number,
  },
) {
  override get message(): string {
    return `Object scope of "${this.object}" did not build within ${this.millis} ms`;
  }
}

/** A WebSocket frame failed to decode against the Hibernation `message` schema. */
export class HibernationMessageError extends Schema.TaggedError<HibernationMessageError>()(
  "@miraicloud/effect-workers/HibernationMessageError",
  {
    message: Schema.String,
  },
) {}

/** Services available to the `object` layer. */
export type ObjectScopeServices = DurableObjectState | Env | MemoryBudget;

/** Services every Durable Object handler may require on top of the isolate and object layers. */
export type DurableObjectServices = InvocationServices | DurableObjectState;

const messageOf = (u: unknown): string =>
  u instanceof Error ? `${u.name}: ${u.message}` : typeof u === "string" ? u : "Unknown defect";

const defectEnvelope = (cause: Cause.Cause<unknown>): RpcExit =>
  Cause.hasInterruptsOnly(cause)
    ? { _tag: "Defect", message: "Interrupted" }
    : { _tag: "Defect", message: messageOf(Cause.squash(cause)) };

type AnyCodec = Schema.Codec<any, any>;

const decodeWith = (schema: AnyCodec | undefined, value: unknown): Effect.Effect<any, Schema.SchemaError> =>
  schema === undefined ? Effect.succeed(value) : Schema.decodeUnknownEffect(schema)(value);

const encodeWith = (schema: AnyCodec | undefined, value: unknown): Effect.Effect<any, Schema.SchemaError> =>
  schema === undefined ? Effect.succeed(value) : Schema.encodeUnknownEffect(schema)(value);

// -----------------------------------------------------------------------------
// RPC
// -----------------------------------------------------------------------------

/** Schemas of one RPC method (shared by the object and its callers). */
export interface RpcMethodSchemas {
  readonly payload?: AnyCodec | undefined;
  readonly success?: AnyCodec | undefined;
  readonly error?: AnyCodec | undefined;
}

/**
 * Payload type as seen by handlers and callers: `void` (no argument) when the method declares no
 * `payload` schema.
 */
export type PayloadOf<P> = unknown extends P ? void : P;

/** Typed failure as seen by handlers and callers: `never` when no `error` schema is declared. */
export type FailureOf<E> = unknown extends E ? never : E;

type At<T, K> = K extends keyof T ? T[K] : unknown;

/**
 * Schemas of a set of RPC methods. `P`, `A` and `E` map each method name to its payload, success
 * and typed-failure types (`unknown` when the schema is omitted).
 */
export type RpcSchemas<P, A, E> =
  & { readonly [K in keyof P]: { readonly payload?: Schema.Codec<P[K], any> | undefined } }
  & { readonly [K in keyof A]: { readonly success?: Schema.Codec<A[K], any> | undefined } }
  & { readonly [K in keyof E]: { readonly error?: Schema.Codec<E[K], any> | undefined } };

/**
 * The `rpc` option of `DurableObject.make`: method name → schemas + handler. Without a `success`
 * schema the value crosses as-is (structured clone); without an `error` schema the handler may
 * not fail with a typed error.
 */
export type RpcMethods<P, A, E, R> =
  & {
    readonly [K in keyof P]: {
      readonly payload?: Schema.Codec<P[K], any> | undefined;
      readonly handler: (payload: PayloadOf<P[K]>) => Effect.Effect<At<A, K>, FailureOf<At<E, K>>, R>;
    };
  }
  & { readonly [K in keyof A]: { readonly success?: Schema.Codec<A[K], any> | undefined } }
  & { readonly [K in keyof E]: { readonly error?: Schema.Codec<E[K], any> | undefined } };

/** Arguments of a method taking payload `P`: none without a `payload` schema. */
export type PayloadArgs<P, T = PayloadOf<P>> = [PayloadOf<P>] extends [void] ? [] : [payload: T];

/** Typed caller produced by `DurableObject.stub`. */
export type RpcClient<P, A, E> = {
  readonly [K in keyof P]: (...args: PayloadArgs<P[K]>) => Effect.Effect<At<A, K>, FailureOf<At<E, K>> | RpcDefect>;
};

/** RPC methods of a `DurableObject.make` instance: encoded payload in, `RpcExit` envelope out. */
export type RpcInstanceMethods<P> = {
  readonly [K in keyof P]: (...args: PayloadArgs<P[K], unknown>) => Promise<RpcExit>;
};

const reservedNames = new Set([
  "constructor",
  "fetch",
  "alarm",
  "webSocketMessage",
  "webSocketClose",
  "webSocketError",
  "runRpc",
  "runFetch",
  "runAlarm",
  "ctx",
  "env",
  "then",
]);

/**
 * Typed caller for a Durable Object built with `DurableObject.make`.
 *
 * Pass a stub (`env.COUNTER.getByName("a")`), or a namespace plus the object name. Each method
 * encodes the payload, calls the remote method and decodes the `RpcExit` envelope back into
 * `Effect<A, E | RpcDefect>`; a rejected call (network, reset object) becomes `RpcDefect`.
 *
 * ```ts
 * const counter = DurableObject.stub(env.COUNTER, Counter.rpc, "global")
 * const n = yield* counter.increment({ by: 2 })
 * ```
 */
export function stub<P, A, E>(target: object, rpc: RpcSchemas<P, A, E>): RpcClient<P, A, E>;
export function stub<P, A, E>(
  namespace: DurableObjectNamespaceLike,
  rpc: RpcSchemas<P, A, E>,
  name: string,
  options?: DurableObjectStubOptions,
): RpcClient<P, A, E>;
export function stub(
  target: object,
  rpc: object,
  name?: string,
  options?: DurableObjectStubOptions,
): RpcClient<any, any, any> {
  let remote = target as Record<string, unknown>;
  if (name !== undefined) {
    const ns = target as DurableObjectNamespaceLike;
    const scoped = resolveJurisdiction(ns, options?.jurisdiction);
    if (options?.locationHint !== undefined) {
      remote = scoped.get(scoped.idFromName(name), { locationHint: options.locationHint }) as Record<string, unknown>;
    } else if (typeof scoped.getByName === "function") {
      remote = scoped.getByName(name) as Record<string, unknown>;
    } else {
      remote = scoped.get(scoped.idFromName(name)) as Record<string, unknown>;
    }
  }
  const client: Record<string, (payload?: unknown) => Effect.Effect<unknown, unknown>> = {};
  for (const [method, schemas] of Object.entries(rpc as Record<string, RpcMethodSchemas>)) {
    client[method] = (payload?: unknown) =>
      encodeWith(schemas.payload, payload).pipe(
        Effect.mapError(() => new RpcDefect({ message: "RpcExit: failed to encode payload" })),
        Effect.flatMap((encoded) =>
          Effect.tryPromise({
            try: () => {
              const fn = remote[method];
              if (typeof fn !== "function") throw new TypeError(`Durable Object has no RPC method "${method}"`);
              // Not `fn.call(...)`: on a workerd RPC stub that is a remote method named "call" (#10).
              return (schemas.payload === undefined && payload === undefined
                ? Reflect.apply(fn, remote, [])
                : Reflect.apply(fn, remote, [encoded])) as PromiseLike<unknown>;
            },
            catch: (error) => new RpcDefect({ message: messageOf(error) }),
          })
        ),
        Effect.flatMap((envelope) => RpcExit.toEffect(envelope, schemas)),
      );
  }
  return client as RpcClient<any, any, any>;
}

// -----------------------------------------------------------------------------
// Hibernation
// -----------------------------------------------------------------------------

/** Close event details passed to `onClose`. */
export interface WebSocketCloseEvent {
  readonly code: number;
  readonly reason: string;
  readonly wasClean: boolean;
}

/** Narrowed `DurableObjectStateLike` with non-optional WebSocket Hibernation methods. */
export interface HibernationState extends DurableObjectStateLike {
  acceptWebSocket(ws: WebSocketLike, tags?: Array<string>): void;
  getWebSockets(tag?: string): Array<WebSocketLike>;
}

/**
 * Context passed as the 3rd argument to `Hibernation.handlers` callbacks (`onMessage`,
 * `onClose`, `onError`, `onInvalid`). Avoids circular TS7022 self-references when accessing
 * schema-typed attachments and provides non-optional `getWebSockets` / `state`.
 */
export interface HibernationContext<A> {
  /** Read and decode the current socket's attachment (`Option.none()` when absent). */
  readonly attachment: Effect.Effect<Option.Option<A>, Schema.SchemaError>;
  /** Encode `value` with the attachment schema and store it on the current socket. */
  readonly setAttachment: (value: A) => Effect.Effect<void, Schema.SchemaError>;
  /** Encode `value` with the attachment schema and store it on `ws`. */
  readonly serialize: (ws: WebSocketLike, value: A) => Effect.Effect<void, Schema.SchemaError>;
  /** Read and decode `target`'s attachment (defaults to the current socket when omitted). */
  readonly deserialize: (target?: WebSocketLike) => Effect.Effect<Option.Option<A>, Schema.SchemaError>;
  /** Narrowed `DurableObjectStateLike` with non-optional `acceptWebSocket` and `getWebSockets`. */
  readonly state: HibernationState;
  /** Return all accepted WebSockets (optionally filtered by `tag`). */
  readonly getWebSockets: (tag?: string) => Array<WebSocketLike>;
}

/** Schema-validated socket attachment (`ws.serializeAttachment`, max 2 KiB encoded). */
export interface WebSocketAttachment<A> {
  /** Encode `value` with the attachment schema and store it on the socket. */
  readonly serialize: (ws: WebSocketLike, value: A) => Effect.Effect<void, Schema.SchemaError>;
  /** Read and decode the socket's attachment (`none` when nothing was stored). */
  readonly deserialize: (ws: WebSocketLike) => Effect.Effect<Option.Option<A>, Schema.SchemaError>;
}

const attachment = <A>(schema: Schema.Codec<A, any> | undefined): WebSocketAttachment<A> => ({
  serialize: (ws, value) =>
    encodeWith(schema, value).pipe(Effect.flatMap((encoded) => Effect.sync(() => ws.serializeAttachment(encoded)))),
  deserialize: (ws) =>
    Effect.suspend(() => {
      const raw = ws.deserializeAttachment();
      if (raw === null || raw === undefined) return Effect.succeed(Option.none());
      return Effect.map(decodeWith(schema, raw), (a) => Option.some(a as A));
    }),
});

/** Return all accepted WebSockets (optionally filtered by `tag`), defaulting to `[]` if unavailable. */
const getWebSockets = (tag?: string): Effect.Effect<Array<WebSocketLike>, never, DurableObjectState> =>
  Effect.map(Effect.service(DurableObjectState), (state) => state.getWebSockets?.(tag) ?? []);

const toHibernationState = (state: DurableObjectStateLike): HibernationState => {
  if (typeof state.acceptWebSocket === "function" && typeof state.getWebSockets === "function") {
    return state as HibernationState;
  }
  return new Proxy(state, {
    get(target, prop) {
      if (prop === "getWebSockets" && typeof target.getWebSockets !== "function") {
        return () => [];
      }
      if (prop === "acceptWebSocket" && typeof target.acceptWebSocket !== "function") {
        return () => {
          throw new TypeError("Hibernation: ctx.acceptWebSocket is not available");
        };
      }
      const value = Reflect.get(target, prop, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  }) as HibernationState;
};

const makeHibernationContext = <A>(
  hibernation: HibernationHandlers<unknown, A, any>,
  state: DurableObjectStateLike,
  ws: WebSocketLike,
): HibernationContext<A> => {
  const hState = toHibernationState(state);
  return {
    attachment: hibernation.deserialize(ws),
    setAttachment: (value: A) => hibernation.serialize(ws, value),
    serialize: hibernation.serialize,
    deserialize: (target?: WebSocketLike) => hibernation.deserialize(target ?? ws),
    state: hState,
    getWebSockets: (tag?: string) => hState.getWebSockets(tag),
  };
};

/**
 * Options of `Hibernation.handlers`. Each callback has its own requirements parameter so their
 * services are unioned rather than unified.
 */
export interface HibernationOptions<M, A, RM, RC = never, RE = never, RI = never> {
  /**
   * Schema for incoming frames (`string | ArrayBuffer`). Use `Schema.fromJsonString(...)` for
   * JSON text frames.
   */
  readonly message: Schema.Codec<M, any>;
  /** Schema for the per-socket attachment (`serializeAttachment`, max 2 KiB encoded). */
  readonly attachment?: Schema.Codec<A, any> | undefined;
  /** Handle one decoded frame. */
  readonly onMessage: (
    ws: WebSocketLike,
    message: NoInfer<M>,
    ctx: HibernationContext<NoInfer<A>>,
  ) => Effect.Effect<void, unknown, RM>;
  /** Socket closed. */
  readonly onClose?: (
    (ws: WebSocketLike, event: WebSocketCloseEvent, ctx: HibernationContext<NoInfer<A>>) => Effect.Effect<void, unknown, RC>
  ) | undefined;
  /** Socket errored. */
  readonly onError?: (
    (ws: WebSocketLike, error: unknown, ctx: HibernationContext<NoInfer<A>>) => Effect.Effect<void, unknown, RE>
  ) | undefined;
  /**
   * A frame failed to decode. Default: close the socket with `1007` (invalid frame payload data).
   */
  readonly onInvalid?: (
    (
      ws: WebSocketLike,
      error: HibernationMessageError,
      ctx: HibernationContext<NoInfer<A>>,
    ) => Effect.Effect<void, unknown, RI>
  ) | undefined;
  /**
   * Request/response pair answered by the runtime without waking the object
   * (`ctx.setWebSocketAutoResponse`), e.g. `{ request: "ping", response: "pong" }`.
   */
  readonly autoResponse?: { readonly request: string; readonly response: string } | undefined;
}

/** What `Hibernation.handlers` returns: pass it as `DurableObject.make({ hibernation })`. */
export interface HibernationHandlers<M, A, R> extends WebSocketAttachment<A> {
  readonly options: HibernationOptions<M, A, R, R, R, R>;
  /** Alias for `serialize`: encode `value` with the attachment schema and store it on the socket. */
  readonly serializeAttachment: (ws: WebSocketLike, value: A) => Effect.Effect<void, Schema.SchemaError>;
  /** Alias for `deserialize`: read and decode the socket's attachment (`none` when absent). */
  readonly deserializeAttachment: (ws: WebSocketLike) => Effect.Effect<Option.Option<A>, Schema.SchemaError>;
  /** `ctx.acceptWebSocket(ws, tags)`, optionally storing an initial attachment. */
  readonly accept: (
    ws: WebSocketLike,
    options?: { readonly tags?: ReadonlyArray<string> | undefined; readonly attachment?: A | undefined },
  ) => Effect.Effect<void, Schema.SchemaError, DurableObjectState>;
  /** Return all accepted WebSockets (optionally filtered by `tag`). */
  readonly getWebSockets: (tag?: string) => Effect.Effect<Array<WebSocketLike>, never, DurableObjectState>;
}

const handlers = <M, A = unknown, RM = never, RC = never, RE = never, RI = never>(
  options: HibernationOptions<M, A, RM, RC, RE, RI>,
): HibernationHandlers<M, A, RM | RC | RE | RI> => {
  const { serialize, deserialize } = attachment(options.attachment);
  const accept = (
    ws: WebSocketLike,
    acceptOptions?: { readonly tags?: ReadonlyArray<string> | undefined; readonly attachment?: A | undefined },
  ): Effect.Effect<void, Schema.SchemaError, DurableObjectState> =>
    Effect.gen(function*() {
      const state = yield* DurableObjectState;
      if (typeof state.acceptWebSocket !== "function") {
        return yield* Effect.die(new TypeError("Hibernation.accept: ctx.acceptWebSocket is not available"));
      }
      if (acceptOptions?.attachment !== undefined) yield* serialize(ws, acceptOptions.attachment);
      const tags = acceptOptions?.tags;
      if (tags === undefined) {
        state.acceptWebSocket(ws);
      } else {
        state.acceptWebSocket(ws, [...tags]);
      }
    });
  return {
    options,
    serialize,
    deserialize,
    serializeAttachment: serialize,
    deserializeAttachment: deserialize,
    accept,
    getWebSockets,
  };
};

/** Encode `value` with `schema` and store it on `ws` via `ws.serializeAttachment`. */
const serializeAttachment = <A>(
  ws: WebSocketLike,
  schema: Schema.Codec<A, any>,
  value: A,
): Effect.Effect<void, Schema.SchemaError> => attachment(schema).serialize(ws, value);

/** Read `ws.deserializeAttachment()` and decode it with `schema` (`none` when absent). */
const deserializeAttachment = <A>(
  ws: WebSocketLike,
  schema: Schema.Codec<A, any>,
): Effect.Effect<Option.Option<A>, Schema.SchemaError> => attachment(schema).deserialize(ws);

/**
 * WebSocket Hibernation API with Schema-validated frames and attachments.
 *
 * - `handlers(options)`: `webSocketMessage/Close/Error` for `DurableObject.make({ hibernation })`.
 * - `attachment(schema)`: standalone attachment codec (usable inside the handlers themselves).
 * - `serializeAttachment` / `deserializeAttachment`: one-shot Schema-validated attachment helpers.
 * - `getWebSockets(tag?)`: Effect returning accepted WebSockets without optional chaining.
 */
export const Hibernation = {
  handlers,
  attachment,
  serializeAttachment,
  deserializeAttachment,
  getWebSockets,
} as const;

// -----------------------------------------------------------------------------
// Alarms
// -----------------------------------------------------------------------------

const ALARMS_TABLE = "_effect_workers_alarms";

/** SQL statements issued by `Alarms` (exported for fakes and inspection). */
export const AlarmsSql = {
  create:
    `CREATE TABLE IF NOT EXISTS ${ALARMS_TABLE} (name TEXT PRIMARY KEY, at INTEGER NOT NULL, payload TEXT, attempts INTEGER NOT NULL DEFAULT 0)`,
  upsert:
    `INSERT INTO ${ALARMS_TABLE} (name, at, payload, attempts) VALUES (?, ?, ?, 0) ON CONFLICT(name) DO UPDATE SET at = excluded.at, payload = excluded.payload, attempts = 0`,
  delete: `DELETE FROM ${ALARMS_TABLE} WHERE name = ?`,
  deleteIfAt: `DELETE FROM ${ALARMS_TABLE} WHERE name = ? AND at = ?`,
  retry: `UPDATE ${ALARMS_TABLE} SET at = ?, attempts = ? WHERE name = ? AND at = ?`,
  list: `SELECT name, at, payload, attempts FROM ${ALARMS_TABLE} ORDER BY at, name`,
} as const;

/** One scheduled alarm. */
export interface ScheduledAlarm {
  /** Unique name; `"<handler>"` or `"<handler>:<id>"`. */
  readonly name: string;
  /** Epoch milliseconds. */
  readonly at: number;
  /** JSON-encoded payload, if any. */
  readonly payload: string | undefined;
  /** Failed attempts so far. */
  readonly attempts: number;
}

/** Context passed to an alarm handler. */
export interface AlarmInfo {
  readonly name: string;
  readonly at: number;
  /** 1 for the first attempt. */
  readonly attempt: number;
}

const tablesReady = new WeakSet<object>();

const sqlOf = (state: DurableObjectStateLike): SqlStorageLike => {
  const sql = state.storage.sql;
  if (!tablesReady.has(sql)) {
    sql.exec(AlarmsSql.create);
    tablesReady.add(sql);
  }
  return sql;
};

const readAlarms = (state: DurableObjectStateLike): Array<ScheduledAlarm> =>
  sqlOf(state).exec(AlarmsSql.list).toArray().map((row) => ({
    name: String(row.name),
    at: Number(row.at),
    payload: typeof row.payload === "string" ? row.payload : undefined,
    attempts: Number(row.attempts ?? 0),
  }));

/** Point the single `storage` alarm at the earliest scheduled one (or delete it). */
const rearm = (state: DurableObjectStateLike, force: boolean): Effect.Effect<void> =>
  Effect.promise(async () => {
    const next = readAlarms(state)[0];
    const current = force ? undefined : await state.storage.getAlarm();
    if (next === undefined) {
      if (current !== null) await state.storage.deleteAlarm();
    } else if (current !== next.at) {
      await state.storage.setAlarm(next.at);
    }
  });

const toMillis = (at: number | Date): number => (typeof at === "number" ? at : at.getTime());

/**
 * Schedule (or reschedule) the alarm `name` at `at` with an already JSON-serialisable
 * `payload`. The handler is looked up by `name`, then by the part before the first `:`.
 */
const schedule = (name: string, at: number | Date, payload?: unknown): Effect.Effect<void, never, DurableObjectState> =>
  Effect.flatMap(Effect.service(DurableObjectState), (state) =>
    Effect.suspend(() => {
      sqlOf(state).exec(AlarmsSql.upsert, name, toMillis(at), payload === undefined ? null : JSON.stringify(payload));
      return rearm(state, false);
    }));

/** Cancel the alarm `name` (no-op when absent). */
const cancel = (name: string): Effect.Effect<void, never, DurableObjectState> =>
  Effect.flatMap(Effect.service(DurableObjectState), (state) =>
    Effect.suspend(() => {
      sqlOf(state).exec(AlarmsSql.delete, name);
      return rearm(state, false);
    }));

/** Every scheduled alarm, earliest first. */
const list: Effect.Effect<ReadonlyArray<ScheduledAlarm>, never, DurableObjectState> = Effect.flatMap(
  Effect.service(DurableObjectState),
  (state) => Effect.sync(() => readAlarms(state)),
);

/**
 * The handlers passed to `Alarms.handlers`: handler key → optional `payload` schema + handler.
 * `P` maps keys to payload types, `R` maps keys to each handler's requirements.
 */
export type AlarmHandlersSpec<P, R> =
  & {
    readonly [K in keyof P]: {
      readonly payload?: Schema.Codec<P[K], any> | undefined;
      readonly handler: (payload: PayloadOf<P[K]>, alarm: AlarmInfo) => Effect.Effect<void, unknown, At<R, K>>;
    };
  }
  & {
    readonly [K in keyof R]: {
      readonly handler: (payload: any, alarm: AlarmInfo) => Effect.Effect<void, unknown, R[K]>;
    };
  };

/** Retry policy of failed alarm handlers. */
export interface AlarmsOptions {
  /** Attempts before a failing alarm is dropped (and logged). Default 3. */
  readonly maxAttempts?: number | undefined;
  /** Delay before retry `attempt` (1-based). Default exponential from 1 s, capped at 1 h. */
  readonly backoff?: ((attempt: number) => Duration.Input) | undefined;
}

/** What `Alarms.handlers` returns: pass it as `DurableObject.make({ alarms })`. */
export interface AlarmHandlers<P, R> {
  readonly spec: AlarmHandlersSpec<P, Record<keyof P, R>>;
  readonly options: AlarmsOptions;
  /**
   * Typed `Alarms.schedule`: `name` is a handler key or `"<key>:<id>"`; the payload is encoded
   * with the handler's schema (as JSON).
   */
  readonly schedule: <K extends keyof P & string>(
    name: K | `${K}:${string}`,
    at: number | Date,
    ...payload: PayloadArgs<P[K]>
  ) => Effect.Effect<void, never, DurableObjectState>;
}

const handlerKeyOf = (spec: object, name: string): string | undefined => {
  if (Object.hasOwn(spec, name)) return name;
  const i = name.indexOf(":");
  if (i === -1) return undefined;
  const prefix = name.slice(0, i);
  return Object.hasOwn(spec, prefix) ? prefix : undefined;
};

const jsonCodec = (schema: AnyCodec | undefined): AnyCodec | undefined =>
  schema === undefined ? undefined : (Schema.toCodecJson(schema) as unknown as AnyCodec);

type AnyAlarmHandler = {
  readonly payload?: AnyCodec | undefined;
  readonly handler: (payload: unknown, alarm: AlarmInfo) => Effect.Effect<void, unknown, any>;
};

const alarmHandlers = <P, R = {}>(
  spec: AlarmHandlersSpec<P, R>,
  options: AlarmsOptions = {},
): AlarmHandlers<P, R[keyof R]> => {
  const entries = spec as unknown as Record<string, AnyAlarmHandler>;
  const typedSchedule = (name: string, at: number | Date, ...rest: Array<unknown>) =>
    Effect.suspend(() => {
      if (rest.length === 0) return schedule(name, at);
      const key = handlerKeyOf(entries, name);
      const schema = key === undefined ? undefined : jsonCodec(entries[key]?.payload);
      return Effect.flatMap(Effect.orDie(encodeWith(schema, rest[0])), (encoded) => schedule(name, at, encoded));
    });
  return {
    spec: spec as unknown as AlarmHandlers<P, R[keyof R]>["spec"],
    options,
    schedule: typedSchedule as AlarmHandlers<P, R[keyof R]>["schedule"],
  };
};

const defaultBackoff = (attempt: number): Duration.Input => Math.min(1000 * 2 ** (attempt - 1), 3_600_000);

/** Run every due alarm in `(at, name)` order, then re-arm for the next one. */
const runDueAlarms = (alarms: AlarmHandlers<any, any>): Effect.Effect<void, never, any> =>
  Effect.gen(function*() {
    const state = yield* DurableObjectState;
    const maxAttempts = alarms.options.maxAttempts ?? 3;
    const backoff = alarms.options.backoff ?? defaultBackoff;
    const spec = alarms.spec as unknown as Record<string, AnyAlarmHandler>;
    const now = yield* Clock.currentTimeMillis;
    const due = readAlarms(state).filter((alarm) => alarm.at <= now);
    for (const alarm of due) {
      const key = handlerKeyOf(spec, alarm.name);
      const entry = key === undefined ? undefined : spec[key];
      if (entry === undefined) {
        yield* Effect.logWarning(`Alarms: no handler for "${alarm.name}", dropping it`);
        sqlOf(state).exec(AlarmsSql.deleteIfAt, alarm.name, alarm.at);
        continue;
      }
      const attempt = alarm.attempts + 1;
      const run = Effect.suspend(() =>
        decodeWith(jsonCodec(entry.payload), alarm.payload === undefined ? undefined : JSON.parse(alarm.payload))
      ).pipe(Effect.flatMap((payload) => entry.handler(payload, { name: alarm.name, at: alarm.at, attempt })));
      const exit = yield* Effect.exit(run);
      if (Exit.isSuccess(exit)) {
        sqlOf(state).exec(AlarmsSql.deleteIfAt, alarm.name, alarm.at);
      } else if (attempt >= maxAttempts) {
        yield* Effect.logError(`Alarms: "${alarm.name}" failed ${attempt} time(s), dropping it`, exit.cause);
        sqlOf(state).exec(AlarmsSql.deleteIfAt, alarm.name, alarm.at);
      } else {
        const retryAt = (yield* Clock.currentTimeMillis) + Duration.toMillis(Duration.fromInputUnsafe(backoff(attempt)));
        yield* Effect.logWarning(`Alarms: "${alarm.name}" failed (attempt ${attempt}), retrying`, exit.cause);
        sqlOf(state).exec(AlarmsSql.retry, retryAt, attempt, alarm.name, alarm.at);
      }
    }
    yield* rearm(state, true);
  });

/**
 * Many named alarms multiplexed over the Durable Object's single `storage.setAlarm`, stored in
 * a SQLite table (`ctx.storage.sql`). `alarm()` runs every due handler in order (each failing
 * one is retried with backoff) and re-arms the storage alarm for the next one.
 */
export const Alarms = {
  handlers: alarmHandlers,
  schedule,
  cancel,
  list,
} as const;

// -----------------------------------------------------------------------------
// DurableObject.make
// -----------------------------------------------------------------------------

/** Base options shared by `DurableObject.make` with or without `isolate` / `object` layers. */
export interface DurableObjectBaseOptions<I, O, P, A, E> extends RuntimeOptions {
  /** `Worker.env<Env>(vars?)` declaration: validates vars once per isolate. */
  readonly env?: WorkerEnv<any> | undefined;
  /** Upper bound for building the object scope. Default 15 s. */
  readonly objectTimeout?: Duration.Input | undefined;
  /** RPC methods: schemas plus handler, exposed as instance methods returning `RpcExit`. */
  readonly rpc?: RpcMethods<P, A, E, NoInfer<I> | NoInfer<O> | DurableObjectServices> | undefined;
  /** HTTP handler (`Http.serve(...)` or `(request) => Effect<Response>`), invocation kind `"fetch"`. */
  readonly fetch?: FetchHandler<NoInfer<I> | NoInfer<O> | DurableObjectServices> | undefined;
  /** WebSocket Hibernation handlers (`Hibernation.handlers(...)`). */
  readonly hibernation?: HibernationHandlers<any, any, NoInfer<I> | NoInfer<O> | DurableObjectServices> | undefined;
  /** Named alarms (`Alarms.handlers(...)`), invocation kind `"alarm"`. Mutually exclusive with `alarm`. */
  readonly alarms?: AlarmHandlers<any, NoInfer<I> | NoInfer<O> | DurableObjectServices> | undefined;
  /** Raw single-handler `alarm()` (no SQLite alarm table), invocation kind `"alarm"`. Mutually exclusive with `alarms`. */
  readonly alarm?: (() => Effect.Effect<void, unknown, NoInfer<I> | NoInfer<O> | DurableObjectServices>) | undefined;
  /** Response for a `fetch` that died or failed unhandled. Default: plain `500`. */
  readonly onDefect?: ((cause: Cause.Cause<unknown>, request: Request) => Response) | undefined;
}

/** Options of `DurableObject.make` (with any combination of `isolate` and `object` layers). */
export interface DurableObjectOptions<I = never, IE = never, O = never, OE = never, P = {}, A = {}, E = {}>
  extends DurableObjectBaseOptions<I, O, P, A, E>
{
  /** Isolate-scoped services, built synchronously once per class at module load. */
  readonly isolate?: Layer.Layer<I, IE, never> | undefined;
  /** Object-scoped services, built once per instance inside `blockConcurrencyWhile`. */
  readonly object?: Layer.Layer<O, OE, NoInfer<I> | ObjectScopeServices> | undefined;
}

/** Instance of a `DurableObject.make` class (structurally compatible with Cloudflare's `Rpc.DurableObjectBranded`). */
export type DurableObjectInstance<P, I = never, O = never> = RpcInstanceMethods<P> & {
  /** Cloudflare `Rpc.DurableObjectBranded` structural brand so `DurableObjectNamespace<MyDO>` typechecks without `cloudflare:workers`. */
  readonly __DURABLE_OBJECT_BRAND: never;
  readonly ctx: any;
  readonly env: any;
  fetch(request: Request): Promise<Response>;
  alarm(): Promise<void>;
  webSocketMessage(ws: WebSocketLike, message: string | ArrayBuffer): Promise<void>;
  webSocketClose(ws: WebSocketLike, code: number, reason: string, wasClean: boolean): Promise<void>;
  webSocketError(ws: WebSocketLike, error: unknown): Promise<void>;
  /**
   * Execute an Effect as a fresh `"rpc"` invocation on top of the isolate and object scopes,
   * returning its value directly (or throwing the squashed cause). Useful when subclassing
   * `DurableObject.make(...)` to preserve existing plain multi-arg Cloudflare DO RPC contracts.
   */
  runRpc<A, E>(effect: Effect.Effect<A, E, I | O | DurableObjectServices>): Promise<A>;
  /**
   * Execute an Effect as a fresh `"fetch"` invocation on top of the isolate and object scopes,
   * applying `request.signal` abort handling and `onDefect`. Useful when subclassing
   * `DurableObject.make(...)` with custom `fetch(request)` overrides.
   */
  runFetch<E = never>(request: Request, effect: Effect.Effect<Response, E, I | O | DurableObjectServices>): Promise<Response>;
  /**
   * Execute an Effect as a fresh `"alarm"` invocation on top of the isolate and object scopes,
   * rethrowing failures so workerd retries with backoff. Useful when subclassing `DurableObject.make(...)`.
   */
  runAlarm<E = never>(effect: Effect.Effect<void, E, I | O | DurableObjectServices>): Promise<void>;
};

/** Constructor returned by `DurableObject.make` (export it under the binding's `class_name`). */
export interface DurableObjectClass<P, A, E, I = never, O = never> {
  new (ctx?: any, env?: any): DurableObjectInstance<P, I, O>;
  /** The RPC declaration, for `DurableObject.stub(namespace, Class.rpc, name)`. */
  readonly rpc: RpcSchemas<P, A, E>;
  /** The built isolate. */
  readonly runtime: IsolateRuntime<any>;
}

const noStore = (status: number, body: string): Response =>
  new Response(body, {
    status,
    headers: { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" },
  });

const logUnhandled = (cause: Cause.Cause<unknown>, kind: string): void => {
  console.error({ level: "ERROR", message: `Unhandled Durable Object ${kind} failure`, cause: Cause.pretty(cause) });
};

/**
 * Build a Durable Object class. Call once at module scope.
 *
 * ```ts
 * export class Counter extends DurableObject.make({
 *   object: CounterStore.layer,
 *   rpc: {
 *     increment: {
 *       payload: Schema.Struct({ by: Schema.Number }),
 *       success: Schema.Number,
 *       handler: ({ by }) => CounterStore.use((s) => s.add(by)),
 *     },
 *   },
 * }) {}
 * ```
 */
export function make<I, IE, O, OE, P = {}, A = {}, E = {}>(
  options: DurableObjectBaseOptions<I, O, P, A, E> & {
    readonly isolate: Layer.Layer<I, IE, never>;
    readonly object: Layer.Layer<O, OE, NoInfer<I> | ObjectScopeServices>;
  },
): DurableObjectClass<P, A, E, I, O>;
export function make<I, IE, P = {}, A = {}, E = {}>(
  options: DurableObjectBaseOptions<I, never, P, A, E> & {
    readonly isolate: Layer.Layer<I, IE, never>;
    readonly object?: undefined;
  },
): DurableObjectClass<P, A, E, I, never>;
export function make<O, OE, P = {}, A = {}, E = {}>(
  options: DurableObjectBaseOptions<never, O, P, A, E> & {
    readonly isolate?: undefined;
    readonly object: Layer.Layer<O, OE, ObjectScopeServices>;
  },
): DurableObjectClass<P, A, E, never, O>;
export function make<P = {}, A = {}, E = {}>(
  options: DurableObjectBaseOptions<never, never, P, A, E> & {
    readonly isolate?: undefined;
    readonly object?: undefined;
  },
): DurableObjectClass<P, A, E, never, never>;
export function make<
  I = never,
  IE = never,
  O = never,
  OE = never,
  P = {},
  A = {},
  E = {},
>(options: DurableObjectOptions<I, IE, O, OE, P, A, E>): DurableObjectClass<P, A, E, I, O> {
  const name = options.name ?? "durable-object";
  const envSpec = options.env === undefined ? undefined : envSpecOf(options.env);
  const runtime = buildIsolate(options.isolate, { ...options, name, envSpec });
  const objectTimeout = Duration.fromInputUnsafe(options.objectTimeout ?? "15 seconds");

  const fetchFn: FetchFunction<any> | undefined = options.fetch === undefined
    ? undefined
    : isCompilableFetch(options.fetch)
    ? options.fetch[FetchCompileId](runtime.context)
    : options.fetch;

  const rpc = (options.rpc ?? {}) as Record<string, RpcMethodSchemas & { readonly handler: (payload: unknown) => Effect.Effect<unknown, unknown, any> }>;
  for (const method of Object.keys(rpc)) {
    if (reservedNames.has(method)) throw new RangeError(`DurableObject.make: "${method}" cannot be an RPC method name`);
  }

  /** Build the object scope for one instance; resolves with its context (never rejects). */
  const buildObject = (state: DurableObjectStateLike, rawEnv: object): Promise<Exit.Exit<Context.Context<never>, unknown>> => {
    if (envSpec !== undefined) {
      const checked = validateVars(rawEnv, envSpec);
      if (!checked.ok) return Promise.resolve(Exit.die(checked.error));
    }
    let base: Context.Context<any> = runtime.context;
    const fromCtx = (state as { readonly [ExtraContext]?: Context.Context<never> } | undefined)?.[ExtraContext];
    if (fromCtx !== undefined) base = Context.merge(base, fromCtx);
    base = base.pipe(
      Context.add(EnvTag, rawEnv as Record<string, unknown>),
      Context.add(ConfigProvider.ConfigProvider, ConfigProvider.fromUnknown(rawEnv)),
      Context.add(DurableObjectState, state),
    );
    const scope = Scope.makeUnsafe();
    const layer = options.object as Layer.Layer<unknown, unknown, any>;
    const build = Layer.buildWithScope(layer, scope).pipe(
      Effect.timeoutOrElse({
        duration: objectTimeout,
        orElse: () => Effect.fail(new ObjectScopeTimeout({ object: name, millis: Duration.toMillis(objectTimeout) })),
      }),
      Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))),
      Effect.map((context) => Context.add(context, DurableObjectState, state) as Context.Context<never>),
    );
    return new Promise((resolve) => {
      const fiber = Effect.runForkWith(base)(build, { scheduler });
      const exit = fiber.pollUnsafe();
      if (exit !== undefined) resolve(exit);
      else fiber.addObserver(resolve);
    });
  };

  const ready = new WeakMap<object, Promise<Exit.Exit<Context.Context<never>, unknown>>>();

  const run = <A, E>(
    self: DurableObjectBase,
    kind: InvocationKind,
    effect: Effect.Effect<A, E, any>,
    request?: Request,
  ): Promise<Exit.Exit<A, unknown>> => {
    const init = ready.get(self) ?? Promise.resolve(Exit.die(new Error("DurableObject: not constructed")));
    return init.then((objectScope): Promise<Exit.Exit<A, unknown>> | Exit.Exit<A, unknown> =>
      Exit.isFailure(objectScope)
        ? (objectScope as Exit.Exit<never, unknown>)
        : runInvocation(runtime, { kind, env: self.env, ctx: self.ctx, request, extra: objectScope.value }, effect)
    );
  };

  const hibernation = options.hibernation as HibernationHandlers<unknown, unknown, any> | undefined;
  const alarms = options.alarms as AlarmHandlers<any, any> | undefined;
  const rawAlarm = options.alarm;
  if (alarms !== undefined && rawAlarm !== undefined) {
    throw new RangeError("DurableObject.make: pass either `alarms` or `alarm`, not both");
  }

  class DurableObjectImpl extends DurableObjectBase {
    static readonly rpc = options.rpc ?? {};
    static readonly runtime = runtime;

    constructor(ctx?: any, env?: any) {
      const state = (ctx ?? {}) as DurableObjectStateLike;
      const rawEnv = (typeof env === "object" && env !== null ? env : {}) as object;
      super(state, rawEnv);
      const auto = hibernation?.options.autoResponse;
      if (auto !== undefined && typeof state?.setWebSocketAutoResponse === "function") {
        const Pair = (globalThis as { readonly WebSocketRequestResponsePair?: new (request: string, response: string) => unknown })
          .WebSocketRequestResponsePair;
        state.setWebSocketAutoResponse(Pair === undefined ? { request: auto.request, response: auto.response } : new Pair(auto.request, auto.response));
      }
      if (options.object === undefined) {
        ready.set(this, Promise.resolve(Exit.succeed(Context.make(DurableObjectState, state) as Context.Context<never>)));
        return;
      }
      let failure: Exit.Exit<never, unknown> | undefined;
      const initObject = async (): Promise<Context.Context<never>> => {
        const exit = await buildObject(state, rawEnv);
        if (Exit.isSuccess(exit)) return exit.value;
        failure = exit as Exit.Exit<never, unknown>;
        // Throwing resets the object in workerd, so the next request gets a fresh build.
        throw Cause.squash(exit.cause);
      };
      let blocked: Promise<Context.Context<never>>;
      try {
        blocked = typeof state?.blockConcurrencyWhile === "function"
          ? state.blockConcurrencyWhile(initObject)
          : initObject();
      } catch (error) {
        blocked = Promise.reject(error);
      }
      ready.set(
        this,
        blocked.then(
          (context) => Exit.succeed(context),
          (error) => {
            const exit: Exit.Exit<never, unknown> = failure ?? Exit.die(error);
            if (Exit.isFailure(exit)) {
              console.error({
                level: "ERROR",
                message: `Durable Object "${name}" object scope initialization failed`,
                cause: Cause.pretty(exit.cause),
              });
            }
            return exit;
          },
        ),
      );
    }

    async fetch(request: Request): Promise<Response> {
      if (fetchFn === undefined) return noStore(404, "Not Found");
      return this.runFetch(request, fetchFn(request));
    }

    async alarm(): Promise<void> {
      if (alarms !== undefined) return this.runAlarm(runDueAlarms(alarms));
      if (rawAlarm !== undefined) return this.runAlarm(rawAlarm());
    }

    async webSocketMessage(ws: WebSocketLike, message: string | ArrayBuffer): Promise<void> {
      if (hibernation === undefined) return;
      const { options: h } = hibernation;
      const hCtx = makeHibernationContext(hibernation, this.ctx as DurableObjectStateLike, ws);
      const effect = Schema.decodeUnknownEffect(h.message)(message).pipe(
        Effect.matchEffect({
          onFailure: (error) => {
            const invalid = new HibernationMessageError({ message: error.message });
            return h.onInvalid !== undefined
              ? h.onInvalid(ws, invalid, hCtx)
              : Effect.sync(() => ws.close(1007, "Invalid message"));
          },
          onSuccess: (decoded) => h.onMessage(ws, decoded, hCtx),
        }),
      );
      const exit = await run(this, "websocket", effect);
      if (Exit.isFailure(exit)) logUnhandled(exit.cause, "webSocketMessage");
    }

    async webSocketClose(ws: WebSocketLike, code: number, reason: string, wasClean: boolean): Promise<void> {
      if (hibernation === undefined) return;
      const onClose = hibernation.options.onClose;
      if (onClose === undefined) return;
      const hCtx = makeHibernationContext(hibernation, this.ctx as DurableObjectStateLike, ws);
      const exit = await run(this, "websocket", onClose(ws, { code, reason, wasClean }, hCtx));
      if (Exit.isFailure(exit)) logUnhandled(exit.cause, "webSocketClose");
    }

    async webSocketError(ws: WebSocketLike, error: unknown): Promise<void> {
      if (hibernation === undefined) return;
      const onError = hibernation.options.onError;
      if (onError === undefined) return;
      const hCtx = makeHibernationContext(hibernation, this.ctx as DurableObjectStateLike, ws);
      const exit = await run(this, "websocket", onError(ws, error, hCtx));
      if (Exit.isFailure(exit)) logUnhandled(exit.cause, "webSocketError");
    }

    async runRpc<RA, RE>(effect: Effect.Effect<RA, RE, I | O | DurableObjectServices>): Promise<RA> {
      const exit = await run(this, "rpc", effect);
      if (Exit.isSuccess(exit)) return exit.value;
      throw Cause.squash(exit.cause);
    }

    async runFetch<RE = never>(
      request: Request,
      effect: Effect.Effect<Response, RE, I | O | DurableObjectServices>,
    ): Promise<Response> {
      const exit = await run(this, "fetch", effect, request);
      if (Exit.isSuccess(exit)) return exit.value;
      if (Cause.hasInterruptsOnly(exit.cause)) return new Response(null, { status: 499 });
      if (options.onDefect !== undefined) return options.onDefect(exit.cause, request);
      logUnhandled(exit.cause, "fetch");
      return noStore(500, "Internal Server Error");
    }

    async runAlarm<RE = never>(effect: Effect.Effect<void, RE, I | O | DurableObjectServices>): Promise<void> {
      const exit = await run(this, "alarm", effect);
      // Rethrow so workerd retries the alarm with its own backoff.
      if (Exit.isFailure(exit)) throw Cause.squash(exit.cause);
    }
  }

  for (const [method, spec] of Object.entries(rpc)) {
    const schemas = { success: spec.success, error: spec.error };
    Object.defineProperty(DurableObjectImpl.prototype, method, {
      configurable: true,
      writable: true,
      enumerable: false,
      value: async function(this: DurableObjectImpl, payload?: unknown): Promise<RpcExit> {
        const effect = decodeWith(spec.payload, payload).pipe(
          Effect.catch(() => Effect.die("RpcExit: failed to decode payload")),
          Effect.flatMap((decoded) => spec.handler(decoded)),
        );
        const exit = await run(this, "rpc", RpcExit.run(effect, schemas));
        return Exit.isSuccess(exit) ? exit.value : defectEnvelope(exit.cause);
      },
    });
  }

  return DurableObjectImpl as unknown as DurableObjectClass<P, A, E, I, O>;
}

const resolveJurisdiction = <T extends { jurisdiction?(name: string): T }>(
  namespace: T,
  jurisdiction: string | undefined,
): T => {
  if (jurisdiction === undefined) return namespace;
  if (typeof namespace.jurisdiction !== "function") {
    throw new TypeError(`DurableObject: namespace does not support jurisdiction("${jurisdiction}")`);
  }
  return namespace.jurisdiction(jurisdiction);
};

/** Structural `DurableObjectNamespace` supporting `idFromName`, `get`, and optional `jurisdiction`. */
export interface NamedDurableObjectNamespace<Stub, Id = unknown> {
  idFromName(name: string): Id;
  get(id: Id, options?: { readonly locationHint?: any }): Stub;
  jurisdiction?(name: string): NamedDurableObjectNamespace<Stub, Id>;
}

/** Resolve a named Durable Object stub (`ns.jurisdiction?(...).get(idFromName(name), { locationHint })`). */
export const namedStub = <Stub, Id = unknown>(
  namespace: NamedDurableObjectNamespace<Stub, Id>,
  name: string,
  options?: DurableObjectStubOptions,
): Stub => {
  const scoped = resolveJurisdiction(namespace, options?.jurisdiction);
  const id = scoped.idFromName(name);
  return options?.locationHint !== undefined
    ? scoped.get(id, { locationHint: options.locationHint })
    : scoped.get(id);
};

/** Durable Objects: `DurableObject.make` builds the class, `DurableObject.stub` calls it. */
export const DurableObject = {
  make,
  stub,
  namedStub,
} as const;
