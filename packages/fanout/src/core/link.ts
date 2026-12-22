// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * Supervisor for one upstream connection.
 *
 * In a fan-out tree the downstream object dials the upstream one and keeps that connection
 * only while it has consumers of its own. `Link` owns the decisions around that: when to dial,
 * how long to wait before a retry, how long to keep the upstream after demand drops to zero,
 * and when to stop trying. It performs no I/O. The owner supplies `dial`, reports a lost
 * connection with `lost`, and is told what to open and what to dispose of.
 *
 * The resume cursor is the owner's: read it inside `dial`, so every attempt resumes from the
 * position held at that moment.
 */

import { Backoff, type BackoffOptions } from "./backoff.ts";

/** Timer source. The default uses `setTimeout`; tests pass a fake. */
export interface Timers {
  set(callback: () => void, delayMs: number): unknown;
  clear(handle: unknown): void;
}

export const systemTimers: Timers = {
  set: (callback, delayMs) => setTimeout(callback, delayMs),
  clear: (handle) => clearTimeout(handle as ReturnType<typeof setTimeout>),
};

/**
 * Why a connection, or an attempt to open one, ended.
 *
 * `Link` itself reports `refused` (dial resolved with nothing), `dial` (dial threw) and
 * `timeout`. The owner chooses the cause for a connection that was open: `close` and `error`
 * for a transport loss, or its own verdict such as `gap` or `invalid-frame`.
 */
export interface LinkLoss {
  readonly cause: string;
  /** WebSocket close code, when there was one. */
  readonly code?: number | undefined;
}

export type LinkState = "idle" | "dialing" | "open" | "lingering" | "backoff" | "stopped";

export interface LinkOptions<C extends object> {
  /**
   * Open the upstream. Resolve with the connection, or with `undefined` when the upstream
   * refused. `attempt` is 1 for the first try since the link was idle or last open.
   */
  readonly dial: (attempt: number) => Promise<C | undefined>;
  /** A connection is now the link's current one. */
  readonly onOpen: (connection: C) => void;
  /**
   * The link no longer wants this connection and the owner must close it. `idle`: demand went
   * away. `late`: a dial finished after the link had moved on. `stopped`: `stop` was called.
   */
  readonly dispose: (connection: C, why: "idle" | "late" | "stopped") => void;
  /** The current connection was lost. `willRetry` says whether a dial will follow. */
  readonly onDown?: ((loss: LinkLoss, willRetry: boolean) => void) | undefined;
  /** The link stopped trying. It is idle and unwanted until `want(true)` is called again. */
  readonly onGiveUp?: ((loss: LinkLoss) => void) | undefined;
  readonly backoff: BackoffOptions;
  /** Keep an open connection this long after `want(false)`. Default: 0, dispose at once. */
  readonly lingerMs?: number | undefined;
  /** Treat a dial still pending after this long as failed. Default: no limit. */
  readonly dialTimeoutMs?: number | undefined;
  /** Give up after this many failed dials in a row. Default: never. */
  readonly maxAttempts?: number | undefined;
  /** Whether to dial again after this loss. Default: always. */
  readonly retry?: ((loss: LinkLoss) => boolean) | undefined;
  readonly timers?: Timers | undefined;
  /** Source of jitter in `[0, 1)`. Default: `Math.random`. */
  readonly random?: (() => number) | undefined;
}

export class Link<C extends object> {
  private phase: LinkState = "idle";
  private desired = false;
  private current: C | undefined;
  private generation = 0;
  private failures = 0;
  private timer: unknown;
  private dialTimer: unknown;
  private readonly early = new WeakMap<C, LinkLoss>();
  private readonly timers: Timers;
  private readonly backoff: Backoff;
  private readonly lingerMs: number;
  private readonly maxAttempts: number;

  constructor(private readonly options: LinkOptions<C>) {
    this.timers = options.timers ?? systemTimers;
    this.backoff = new Backoff(options.backoff, options.random);
    this.lingerMs = options.lingerMs ?? 0;
    this.maxAttempts = options.maxAttempts ?? Infinity;
    if (!(this.maxAttempts >= 1)) throw new RangeError("Link maxAttempts must be at least 1");
  }

  get state(): LinkState {
    return this.phase;
  }

  /** The open connection, if any. */
  get connection(): C | undefined {
    return this.current;
  }

  /** Whether the owner currently wants the upstream. */
  get wanted(): boolean {
    return this.desired;
  }

  /** Say whether the upstream is needed. Call with the owner's consumer count crossing zero. */
  want(on: boolean): void {
    if (this.phase === "stopped") return;
    this.desired = on;
    if (on) {
      if (this.phase === "idle") {
        this.failures = 0;
        this.backoff.reset();
        this.dial();
      } else if (this.phase === "lingering") {
        this.clearTimer();
        this.phase = "open";
      }
      return;
    }
    switch (this.phase) {
      case "dialing":
        // The pending dial is abandoned. Its connection, if one arrives, is disposed as late.
        this.generation++;
        this.clearDialTimer();
        this.phase = "idle";
        break;
      case "backoff":
        this.clearTimer();
        this.phase = "idle";
        break;
      case "open":
        if (this.lingerMs > 0) {
          this.phase = "lingering";
          this.timer = this.timers.set(() => {
            this.timer = undefined;
            this.release("idle");
          }, this.lingerMs);
        } else {
          this.release("idle");
        }
        break;
      default:
        break;
    }
  }

  /**
   * Report that `connection` ended. Safe to call from every close and error listener: a stale
   * connection cannot disturb a newer one, and a connection that ends before its dial has
   * resolved makes that dial count as failed. The link never calls `dispose` for a connection
   * reported here: the owner has already closed it, or it closed itself.
   */
  lost(connection: C, loss: LinkLoss): void {
    if (this.phase === "stopped") return;
    if (connection !== this.current) {
      this.early.set(connection, loss);
      return;
    }
    this.current = undefined;
    this.clearTimer();
    const retry = this.desired && this.retryable(loss);
    this.options.onDown?.(loss, retry);
    if (!this.desired) {
      this.phase = "idle";
    } else if (retry) {
      this.scheduleRetry();
    } else {
      this.giveUp(loss);
    }
  }

  /** Stop for good: cancel timers, abandon any pending dial and dispose of the open connection. */
  stop(): void {
    if (this.phase === "stopped") return;
    this.generation++;
    this.clearTimer();
    this.clearDialTimer();
    this.desired = false;
    this.phase = "stopped";
    const connection = this.current;
    this.current = undefined;
    if (connection !== undefined) this.options.dispose(connection, "stopped");
  }

  private dial(): void {
    const generation = ++this.generation;
    this.phase = "dialing";
    if (this.options.dialTimeoutMs !== undefined) {
      this.dialTimer = this.timers.set(() => {
        this.dialTimer = undefined;
        if (this.generation !== generation) return;
        this.generation++;
        this.failed({ cause: "timeout" });
      }, this.options.dialTimeoutMs);
    }
    let pending: Promise<C | undefined>;
    try {
      pending = this.options.dial(this.failures + 1);
    } catch (error) {
      pending = Promise.reject(error);
    }
    void pending.then(
      (connection) => {
        const ended = connection === undefined ? undefined : this.early.get(connection);
        if (this.generation !== generation) {
          if (connection !== undefined && ended === undefined) this.options.dispose(connection, "late");
          return;
        }
        this.clearDialTimer();
        if (connection === undefined) {
          this.failed({ cause: "refused" });
          return;
        }
        if (ended !== undefined) {
          this.failed(ended);
          return;
        }
        this.failures = 0;
        this.backoff.reset();
        this.current = connection;
        this.phase = "open";
        this.options.onOpen(connection);
      },
      () => {
        if (this.generation !== generation) return;
        this.clearDialTimer();
        this.failed({ cause: "dial" });
      },
    );
  }

  private failed(loss: LinkLoss): void {
    this.failures++;
    if (this.failures >= this.maxAttempts || !this.retryable(loss)) {
      this.giveUp(loss);
      return;
    }
    this.scheduleRetry();
  }

  private scheduleRetry(): void {
    this.phase = "backoff";
    this.timer = this.timers.set(() => {
      this.timer = undefined;
      this.dial();
    }, this.backoff.next());
  }

  private giveUp(loss: LinkLoss): void {
    this.phase = "idle";
    this.desired = false;
    this.options.onGiveUp?.(loss);
  }

  private release(why: "idle"): void {
    const connection = this.current;
    this.current = undefined;
    this.phase = "idle";
    if (connection !== undefined) this.options.dispose(connection, why);
  }

  private retryable(loss: LinkLoss): boolean {
    return this.options.retry?.(loss) ?? true;
  }

  private clearTimer(): void {
    if (this.timer === undefined) return;
    this.timers.clear(this.timer);
    this.timer = undefined;
  }

  private clearDialTimer(): void {
    if (this.dialTimer === undefined) return;
    this.timers.clear(this.dialTimer);
    this.dialTimer = undefined;
  }
}
