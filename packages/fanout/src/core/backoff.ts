// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/** Retry delays for a link: exponential from `baseMs` to `maxMs`, with optional additive jitter. */

export interface BackoffOptions {
  /** Delay before the first retry. `0` retries at once every time, so pair it with a retry limit. */
  readonly baseMs: number;
  /** Ceiling for the delay, before jitter. */
  readonly maxMs: number;
  /** Multiplier applied after each retry. Default: 2. */
  readonly factor?: number | undefined;
  /** Adds a uniform random delay in `[0, jitterMs)` to every retry. Default: 0. */
  readonly jitterMs?: number | undefined;
}

export class Backoff {
  private current: number;
  private readonly factor: number;
  private readonly jitterMs: number;

  constructor(
    private readonly options: BackoffOptions,
    private readonly random: () => number = Math.random,
  ) {
    this.factor = options.factor ?? 2;
    this.jitterMs = options.jitterMs ?? 0;
    if (!(options.baseMs >= 0)) throw new RangeError("Backoff baseMs must not be negative");
    if (!(options.maxMs >= options.baseMs)) throw new RangeError("Backoff maxMs must be at least baseMs");
    if (!(this.factor >= 1)) throw new RangeError("Backoff factor must be at least 1");
    if (!(this.jitterMs >= 0)) throw new RangeError("Backoff jitterMs must not be negative");
    this.current = options.baseMs;
  }

  /** The delay to wait now. Each call moves on to the next, longer delay. */
  next(): number {
    const delay = this.current;
    this.current = Math.min(this.options.maxMs, delay * this.factor);
    return this.jitterMs > 0 ? delay + this.random() * this.jitterMs : delay;
  }

  /** Go back to `baseMs`. Call when a connection opens. */
  reset(): void {
    this.current = this.options.baseMs;
  }
}
