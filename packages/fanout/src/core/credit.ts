// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * Flow control for one consumer of a `Ring`.
 *
 * A Workers WebSocket gives the sender no dependable view of how much the peer has yet to
 * read, so the receiver acknowledges what it has processed and the sender keeps at most one
 * window unacknowledged. Nothing is queued per consumer: the sender holds a cursor into the
 * ring and reads each frame when the window opens. A consumer that falls behind the ring, or
 * further behind than its lag budget, is dropped so it can reconnect and resume.
 *
 * The sender never sends a frame that does not follow the consumer's cursor unless told to:
 * `continuity: "strict"` drops the consumer instead, `"loose"` sends and lets the receiver see
 * the jump.
 */

import type { Ring, Sized } from "./ring.ts";

/**
 * Why a consumer was dropped.
 *
 * - `evicted`: its next frame left the ring before the window opened.
 * - `lag`: queued plus unacknowledged frames or bytes passed the budget.
 * - `gap`: the next frame does not follow its cursor (strict continuity only).
 * - `send-failed`: the socket threw.
 */
export type DropReason = "evicted" | "lag" | "gap" | "send-failed";

export interface CreditOptions {
  /** Send while fewer unacknowledged bytes than this are in flight. One frame always goes when none is. Default: unbounded. */
  readonly windowBytes?: number | undefined;
  /** Send while fewer unacknowledged frames than this are in flight. Default: unbounded. */
  readonly windowFrames?: number | undefined;
  /** Drop the consumer when queued plus unacknowledged bytes exceed this. Default: bounded only by the ring. */
  readonly maxLagBytes?: number | undefined;
  /** Drop the consumer when queued plus unacknowledged frames exceed this. Default: bounded only by the ring. */
  readonly maxLagFrames?: number | undefined;
  /** `strict` (default) never sends across a gap. `loose` sends and leaves the jump to the receiver. */
  readonly continuity?: "strict" | "loose" | undefined;
  /**
   * What `open` does when the ring no longer holds every frame after the consumer's cursor.
   * `refuse` (default) returns `"lost"`. `oldest` starts from the oldest frame held: bridge the
   * missing frames with `direct` first, or use loose continuity and let the receiver see the jump.
   */
  readonly ifLost?: "refuse" | "oldest" | undefined;
  /** Checked before every send. While it returns `false` nothing is sent, and the cursor does not move. */
  readonly canSend?: (() => boolean) | undefined;
}

export interface CreditHooks<F extends Sized> {
  /** Write one frame to the consumer. A throw drops the consumer with `send-failed`. */
  readonly send: (frame: F, key: number) => void;
  /** Called once, when the sender gives up on the consumer. Not called by `close`. */
  readonly onDrop: (reason: DropReason) => void;
}

interface InFlight {
  readonly key: number;
  readonly bytes: number;
}

const COMPACT_AFTER = 1024;

export class CreditSender<F extends Sized = Uint8Array> {
  /**
   * Attach a consumer to `ring`.
   *
   * `after` is the last key the consumer already holds; leave it out to start with the next
   * frame pushed. Returns `"lost"` when the ring no longer holds every frame after `after`,
   * unless `ifLost` is `"oldest"`.
   *
   * A cursor ahead of the ring is accepted: frames at or below it are skipped. Check
   * `ring.position(after)` first to refuse such a consumer instead.
   */
  static open<F extends Sized>(
    ring: Ring<F>,
    after: number | undefined,
    hooks: CreditHooks<F>,
    options: CreditOptions = {},
  ): CreditSender<F> | "lost" {
    if (after === undefined) return new CreditSender(ring, ring.end, undefined, hooks, options);
    switch (ring.position(after)) {
      case "lost":
        if (options.ifLost !== "oldest") return "lost";
        return new CreditSender(ring, ring.start, after, hooks, options);
      case "covered":
        return new CreditSender(ring, ring.ordinalAfter(after), after, hooks, options);
      default:
        return new CreditSender(ring, ring.end, after, hooks, options);
    }
  }

  private inflight: Array<InFlight> = [];
  private inflightHead = 0;
  private inflightBytes = 0;
  private closed = false;
  private readonly windowBytes: number;
  private readonly windowFrames: number;
  private readonly maxLagBytes: number;
  private readonly maxLagFrames: number;
  private readonly strict: boolean;
  private readonly canSend: (() => boolean) | undefined;

  /** Frames sent. */
  sent = 0;
  /** Bytes sent. */
  sentBytes = 0;
  /** Acknowledgements accepted. */
  acks = 0;

  private constructor(
    private readonly ring: Ring<F>,
    private next: number,
    private cursor: number | undefined,
    private readonly hooks: CreditHooks<F>,
    options: CreditOptions,
  ) {
    this.windowBytes = options.windowBytes ?? Infinity;
    this.windowFrames = options.windowFrames ?? Infinity;
    this.maxLagBytes = options.maxLagBytes ?? Infinity;
    this.maxLagFrames = options.maxLagFrames ?? Infinity;
    this.strict = options.continuity !== "loose";
    this.canSend = options.canSend;
    if (!(this.windowBytes > 0)) throw new RangeError("CreditSender windowBytes must be positive");
    if (!(this.windowFrames >= 1)) throw new RangeError("CreditSender windowFrames must be at least 1");
  }

  /** True once the consumer was dropped or `close` was called. Nothing more is sent. */
  get dead(): boolean {
    return this.closed;
  }

  /** Key of the last frame sent, or the cursor the consumer joined with. */
  get position(): number | undefined {
    return this.cursor;
  }

  get inFlightFrames(): number {
    return this.inflight.length - this.inflightHead;
  }

  get inFlightBytes(): number {
    return this.inflightBytes;
  }

  /** Frames in the ring not yet sent, plus frames in flight. */
  get lagFrames(): number {
    return Math.max(0, this.ring.end - this.next) + this.inFlightFrames;
  }

  /** Bytes in the ring not yet sent, plus bytes in flight. */
  get lagBytes(): number {
    return this.ring.endOffset - this.ring.offsetAt(this.next) + this.inflightBytes;
  }

  /**
   * Send whatever the window allows. Call after pushing to the ring, and whenever `canSend`
   * may have changed. Returns `false` if the consumer is, or just became, dead.
   */
  pump(): boolean {
    if (this.closed) return false;
    if (this.lagFrames > this.maxLagFrames || this.lagBytes > this.maxLagBytes) return this.drop("lag");
    for (;;) {
      if (this.canSend !== undefined && !this.canSend()) break;
      const entry = this.ring.at(this.next);
      if (entry === undefined) {
        if (this.next < this.ring.start) return this.drop("evicted");
        break;
      }
      if (this.cursor !== undefined && entry.key <= this.cursor) {
        this.next++;
        continue;
      }
      const inFlight = this.inFlightFrames;
      if (inFlight > 0 && (this.inflightBytes >= this.windowBytes || inFlight >= this.windowFrames)) break;
      if (this.strict && this.cursor !== undefined && entry.prev > this.cursor) return this.drop("gap");
      this.next++;
      if (!this.transmit(entry.key, entry.frame)) return false;
    }
    return true;
  }

  /**
   * Send a frame that is not in the ring, such as catch-up fetched from further upstream
   * before the consumer joins the ring. It moves the cursor, so ring frames at or below `key`
   * are skipped afterwards. The window is not applied. The lag budget is, counted over the
   * frames in flight, and one frame always goes when none is.
   */
  direct(key: number, frame: F, prev: number = key - 1): boolean {
    if (this.closed) return false;
    if (this.cursor !== undefined && key <= this.cursor) return true;
    if (this.strict && this.cursor !== undefined && prev > this.cursor) return this.drop("gap");
    const inFlight = this.inFlightFrames;
    if (inFlight > 0 && (inFlight + 1 > this.maxLagFrames || this.inflightBytes + frame.byteLength > this.maxLagBytes)) {
      return this.drop("lag");
    }
    return this.transmit(key, frame);
  }

  /**
   * The consumer processed every frame up to and including `key`. Returns `false`, changing
   * nothing, when no frame with that key is in flight: the caller decides whether to ignore it
   * or treat it as a protocol fault.
   */
  ack(key: number): boolean {
    if (this.closed) return false;
    for (let i = this.inflightHead; i < this.inflight.length; i++) {
      const candidate = this.inflight[i]!.key;
      if (candidate > key) return false;
      if (candidate === key) {
        this.release(i - this.inflightHead + 1);
        return true;
      }
    }
    return false;
  }

  /** The consumer processed the `count` oldest frames in flight. Returns `false` when fewer are in flight. */
  ackOldest(count = 1): boolean {
    if (this.closed || count < 1 || count > this.inFlightFrames) return false;
    this.release(count);
    return true;
  }

  /** Stop sending without reporting a drop. */
  close(): void {
    this.closed = true;
    this.inflight = [];
    this.inflightHead = 0;
    this.inflightBytes = 0;
  }

  private release(count: number): void {
    for (let i = 0; i < count; i++) this.inflightBytes -= this.inflight[this.inflightHead++]!.bytes;
    this.acks++;
    if (this.inflightHead > COMPACT_AFTER && this.inflightHead * 2 > this.inflight.length) {
      this.inflight = this.inflight.slice(this.inflightHead);
      this.inflightHead = 0;
    }
    this.pump();
  }

  private transmit(key: number, frame: F): boolean {
    this.inflight.push({ key, bytes: frame.byteLength });
    this.inflightBytes += frame.byteLength;
    this.cursor = key;
    try {
      this.hooks.send(frame, key);
    } catch {
      return this.drop("send-failed");
    }
    this.sent++;
    this.sentBytes += frame.byteLength;
    return true;
  }

  private drop(reason: DropReason): false {
    if (!this.closed) {
      this.close();
      this.hooks.onDrop(reason);
    }
    return false;
  }
}
