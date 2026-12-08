// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * The one scheduler every fiber in the isolate runs on.
 *
 * `MixedScheduler("sync")` never defers work to a request-owned timer, so a fiber started by
 * one request cannot be left suspended when `workerd` discards that request's timers. The
 * dispatcher's deferral hook is ours, which lets `runSyncDraining` flush queued work
 * synchronously (isolate build, router compilation) and detect real async suspension.
 */

import { Context, Effect, type Exit, type Fiber, Scheduler, Tracer } from "effect";

let syncQueue: Array<() => void> | undefined;

const defer = (f: () => void): (() => void) => {
  let cancelled = false;
  const task = (): void => {
    if (!cancelled) f();
  };
  if (syncQueue !== undefined) {
    syncQueue.push(task);
  } else {
    queueMicrotask(task);
  }
  return () => {
    cancelled = true;
  };
};

/** Module-level `MixedScheduler("sync")` shared by the isolate build and every invocation. */
export const scheduler: Scheduler.Scheduler = new Scheduler.MixedScheduler("sync", defer);

/** Outcome of `runSyncDraining`: `exit` is undefined when the fiber suspended on async work. */
export interface SyncRun<A, E> {
  readonly fiber: Fiber.Fiber<A, E>;
  readonly exit: Exit.Exit<A, E> | undefined;
  /** Name of the innermost span active when the fiber suspended, if any. */
  readonly suspendedIn: string | undefined;
}

/**
 * Run `effect` on the shared scheduler, flushing all queued work synchronously. Returns the exit
 * when the fiber completed without waiting on the event loop, or `undefined` if it suspended.
 */
export const runSyncDraining = <A, E, R>(
  effect: Effect.Effect<A, E, R>,
  context: Context.Context<R>,
): SyncRun<A, E> => {
  const previous = syncQueue;
  syncQueue = [];
  try {
    const fiber = Effect.runForkWith(context)(effect, { scheduler });
    let exit = fiber.pollUnsafe();
    while (exit === undefined && syncQueue.length > 0) {
      const tasks = syncQueue;
      syncQueue = [];
      for (const task of tasks) task();
      exit = fiber.pollUnsafe();
    }
    let suspendedIn: string | undefined;
    if (exit === undefined) {
      const span = Context.getOption(fiber.context, Tracer.ParentSpan);
      if (span._tag === "Some" && span.value._tag === "Span") suspendedIn = span.value.name;
    }
    return { fiber, exit, suspendedIn };
  } finally {
    syncQueue = previous;
  }
};
