// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * `RpcExit`: a structured-clone-safe envelope for an Effect `Exit` crossing Workers RPC
 * (Service Bindings, Durable Object stubs, `ctx.exports`).
 *
 * Successes and typed failures are encoded with their Schemas, so `Date`s, branded values and
 * tagged errors survive the hop; defects and interruptions travel as a message only, never a
 * stack or cause that could leak internals to the caller.
 */

import { Cause, Effect, Exit, Schema } from "effect";

/** Wire shape of an `Exit` crossing Workers RPC. */
export type RpcExit =
  | { readonly _tag: "Success"; readonly value: unknown }
  | { readonly _tag: "Failure"; readonly error: unknown }
  | { readonly _tag: "Defect"; readonly message: string };

/** The callee died, was interrupted, or returned an envelope that failed to decode. */
export class RpcDefect extends Schema.TaggedError<RpcDefect>()("@miraicloud/effect-workers/RpcDefect", {
  message: Schema.String,
}) {}

/** Schemas describing one RPC method's success and typed failure. */
export interface RpcSchemas<A, E> {
  readonly success?: Schema.Codec<A, any> | undefined;
  readonly error?: Schema.Codec<E, any> | undefined;
}

const messageOf = (u: unknown): string =>
  u instanceof Error ? `${u.name}: ${u.message}` : typeof u === "string" ? u : "Unknown defect";

const encodeWith = (schema: Schema.Codec<any, any> | undefined, value: unknown): Effect.Effect<unknown, unknown> =>
  schema === undefined ? Effect.succeed(value) : (Schema.encodeUnknownEffect(schema as any)(value) as Effect.Effect<unknown, unknown>);

const decodeWith = (schema: Schema.Codec<any, any> | undefined, value: unknown): Effect.Effect<unknown, unknown> =>
  schema === undefined ? Effect.succeed(value) : (Schema.decodeUnknownEffect(schema as any)(value) as Effect.Effect<unknown, unknown>);

/** Encode an `Exit` into an `RpcExit` envelope. Never fails: encoding problems become defects. */
export const fromExit = <A, E>(exit: Exit.Exit<A, E>, schemas: RpcSchemas<A, E> = {}): Effect.Effect<RpcExit> => {
  if (Exit.isSuccess(exit)) {
    return encodeWith(schemas.success, exit.value).pipe(
      Effect.map((value): RpcExit => ({ _tag: "Success", value })),
      Effect.catchCause(() => Effect.succeed<RpcExit>({ _tag: "Defect", message: "RpcExit: failed to encode success" })),
    );
  }
  const error = Cause.findErrorOption(exit.cause);
  if (error._tag === "Some") {
    return encodeWith(schemas.error, error.value).pipe(
      Effect.map((encoded): RpcExit => ({ _tag: "Failure", error: encoded })),
      Effect.catchCause(() => Effect.succeed<RpcExit>({ _tag: "Defect", message: "RpcExit: failed to encode error" })),
    );
  }
  if (Cause.hasInterruptsOnly(exit.cause)) {
    return Effect.succeed({ _tag: "Defect", message: "Interrupted" });
  }
  return Effect.succeed({ _tag: "Defect", message: messageOf(Cause.squash(exit.cause)) });
};

/** Run an effect and encode its outcome as an `RpcExit`. */
export const run = <A, E, R>(effect: Effect.Effect<A, E, R>, schemas: RpcSchemas<A, E> = {}): Effect.Effect<RpcExit, never, R> =>
  Effect.flatMap(Effect.exit(effect), (exit) => fromExit(exit, schemas));

const isRpcExit = (u: unknown): u is RpcExit => {
  if (typeof u !== "object" || u === null) return false;
  const tag = (u as { readonly _tag?: unknown })._tag;
  return tag === "Success" || tag === "Failure" || tag === "Defect";
};

/** Decode an `RpcExit` envelope back into the typed effect it describes. */
export const toEffect = <A, E>(envelope: unknown, schemas: RpcSchemas<A, E> = {}): Effect.Effect<A, E | RpcDefect> => {
  if (!isRpcExit(envelope)) {
    return Effect.fail(new RpcDefect({ message: "RpcExit: malformed envelope" }));
  }
  switch (envelope._tag) {
    case "Success":
      return decodeWith(schemas.success, envelope.value).pipe(
        Effect.mapError(() => new RpcDefect({ message: "RpcExit: failed to decode success" })),
      ) as Effect.Effect<A, RpcDefect>;
    case "Failure":
      return decodeWith(schemas.error, envelope.error).pipe(
        Effect.matchEffect({
          onFailure: () => Effect.fail(new RpcDefect({ message: "RpcExit: failed to decode error" })),
          onSuccess: (error) => Effect.fail(error as E),
        }),
      );
    case "Defect":
      return Effect.fail(new RpcDefect({ message: envelope.message }));
  }
};

/** Structured-clone-safe `Exit` envelope for Workers RPC. */
export const RpcExit = {
  fromExit,
  run,
  toEffect,
  is: isRpcExit,
} as const;
