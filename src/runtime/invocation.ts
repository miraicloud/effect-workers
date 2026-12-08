// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { Context, type Option } from "effect";

/** What woke the Worker up. */
export type InvocationKind =
  | "fetch"
  | "queue"
  | "cron"
  | "email"
  | "tail"
  | "rpc"
  | "alarm"
  | "websocket"
  | "cache";

/** Identity of the current invocation, shared by every fiber it starts. */
export interface InvocationInfo {
  /** Isolate-unique, monotonically increasing id. */
  readonly id: number;
  readonly kind: InvocationKind;
  /** Epoch milliseconds (from `Clock`) when the invocation started. */
  readonly startedAt: number;
  /** Epoch milliseconds after which the invocation should stop starting new work. */
  readonly deadline: Option.Option<number>;
  /** `cf-ray` of the inbound request, when there is one. */
  readonly ray?: string;
}

/**
 * The current invocation (`fetch`, `queue`, `cron`, ...).
 *
 * Request-scoped services require `Invocation`, so a layer that needs one can never be passed
 * as the `isolate` layer (`Layer<I, E, never>`): the leak is a compile error, not a runtime bug.
 */
export class Invocation extends Context.Service<Invocation, InvocationInfo>()(
  "@miraicloud/effect-workers/Invocation",
) {}

let lastId = 0;

/** Allocate the next invocation id. */
export const nextInvocationId = (): number => ++lastId;
