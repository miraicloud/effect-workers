// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

/**
 * Append-only replay ring for one ordered stream of frames.
 *
 * A hub, relay or edge keeps the frames it forwarded so that a consumer which reconnects can
 * resume after the last key it holds. The ring never looks inside a frame: the caller supplies
 * the ordering key, and frames are stored by reference and handed back untouched.
 *
 * Keys are safe integers and strictly increasing. They may be dense (a sequence number) or
 * sparse (a block height that skips inactive heights). Each entry records the key it follows,
 * so the ring can say whether it still holds everything after a given cursor.
 */

/** Anything with a byte length. `Uint8Array` and `ArrayBuffer` both qualify. */
export interface Sized {
  readonly byteLength: number;
}

export interface RingOptions {
  /** Evict from the oldest end while retained bytes exceed this. Default: unbounded. */
  readonly maxBytes?: number | undefined;
  /** Evict from the oldest end while more entries than this are retained. Default: unbounded. */
  readonly maxEntries?: number | undefined;
  /** Evict entries older than this, measured against the `now` the caller passes in. Default: unbounded. */
  readonly maxAgeMs?: number | undefined;
}

export interface RingEntry<F extends Sized = Uint8Array> {
  readonly key: number;
  /** Key of the frame this one follows. `key - 1` unless the caller said otherwise. */
  readonly prev: number;
  readonly frame: F;
  /** The `now` passed to `push`. */
  readonly at: number;
  /** How many frames were pushed before this one over the ring's lifetime. */
  readonly ordinal: number;
  /** How many bytes were pushed before this one over the ring's lifetime. */
  readonly offset: number;
}

/**
 * Where a resume cursor stands relative to the ring.
 *
 * - `empty`: the ring holds nothing, so it cannot tell.
 * - `ahead`: the cursor is newer than anything held.
 * - `live`: the cursor is the newest key; there is nothing to replay.
 * - `covered`: every frame after the cursor is still held.
 * - `lost`: at least one frame after the cursor was evicted.
 */
export type RingPosition = "empty" | "ahead" | "live" | "covered" | "lost";

export interface RingStats {
  readonly size: number;
  readonly bytes: number;
  readonly oldest: number | null;
  readonly newest: number | null;
}

const COMPACT_AFTER = 1024;

export class Ring<F extends Sized = Uint8Array> {
  private entries: Array<RingEntry<F> | undefined> = [];
  private head = 0;
  private nextOrdinal = 0;
  private nextOffset = 0;
  private readonly maxBytes: number;
  private readonly maxEntries: number;
  private readonly maxAgeMs: number;

  constructor(options: RingOptions = {}) {
    this.maxBytes = options.maxBytes ?? Infinity;
    this.maxEntries = options.maxEntries ?? Infinity;
    this.maxAgeMs = options.maxAgeMs ?? Infinity;
    if (!(this.maxBytes > 0)) throw new RangeError("Ring maxBytes must be positive");
    if (!(this.maxEntries >= 1)) throw new RangeError("Ring maxEntries must be at least 1");
    if (!(this.maxAgeMs > 0)) throw new RangeError("Ring maxAgeMs must be positive");
  }

  /** Entries currently held. */
  get size(): number {
    return this.entries.length - this.head;
  }

  /** Bytes currently held. */
  get bytes(): number {
    const first = this.entries[this.head];
    return first === undefined ? 0 : this.nextOffset - first.offset;
  }

  /** Ordinal of the oldest entry held. Equals `end` when the ring is empty. */
  get start(): number {
    return this.entries[this.head]?.ordinal ?? this.nextOrdinal;
  }

  /** Ordinal the next pushed entry will get. */
  get end(): number {
    return this.nextOrdinal;
  }

  /** Total bytes pushed over the ring's lifetime. */
  get endOffset(): number {
    return this.nextOffset;
  }

  get oldest(): number | undefined {
    return this.entries[this.head]?.key;
  }

  get newest(): number | undefined {
    return this.entries[this.entries.length - 1]?.key;
  }

  /** The oldest cursor that can still resume without loss: the `prev` of the oldest entry held. */
  get floor(): number | undefined {
    return this.entries[this.head]?.prev;
  }

  /**
   * Append a frame. Returns `false`, changing nothing, when `key` is not newer than the newest
   * key held: the caller decides whether that is a harmless duplicate or a fault.
   *
   * `prev` is the key this frame follows. Leave it out for dense keys.
   */
  push(key: number, frame: F, now: number, prev: number = key - 1): boolean {
    if (!Number.isSafeInteger(key)) throw new RangeError(`Ring key must be a safe integer, got ${key}`);
    if (!Number.isSafeInteger(prev) || prev >= key) {
      throw new RangeError(`Ring prev must be a safe integer below key ${key}, got ${prev}`);
    }
    const newest = this.newest;
    if (newest !== undefined && key <= newest) return false;
    this.entries.push({ key, prev, frame, at: now, ordinal: this.nextOrdinal, offset: this.nextOffset });
    this.nextOrdinal++;
    this.nextOffset += frame.byteLength;
    this.evict(now);
    return true;
  }

  /** The entry with this ordinal, or `undefined` if it was evicted or not pushed yet. */
  at(ordinal: number): RingEntry<F> | undefined {
    const first = this.entries[this.head];
    if (first === undefined) return undefined;
    const index = this.head + (ordinal - first.ordinal);
    return index < this.head ? undefined : this.entries[index];
  }

  /** Lifetime byte offset of this ordinal. Ordinals at or past `end` give `endOffset`. */
  offsetAt(ordinal: number): number {
    if (ordinal >= this.nextOrdinal) return this.nextOffset;
    return this.at(ordinal)?.offset ?? this.entries[this.head]?.offset ?? this.nextOffset;
  }

  /** Ordinal of the first entry held whose key is greater than `after`. `end` when there is none. */
  ordinalAfter(after: number): number {
    return this.entries[this.lowerBound(after + 1)]?.ordinal ?? this.nextOrdinal;
  }

  entry(key: number): RingEntry<F> | undefined {
    const found = this.entries[this.lowerBound(key)];
    return found?.key === key ? found : undefined;
  }

  get(key: number): F | undefined {
    return this.entry(key)?.frame;
  }

  has(key: number): boolean {
    return this.entry(key) !== undefined;
  }

  position(after: number): RingPosition {
    const first = this.entries[this.head];
    const last = this.entries[this.entries.length - 1];
    if (first === undefined || last === undefined) return "empty";
    if (after > last.key) return "ahead";
    if (after === last.key) return "live";
    return after >= first.prev ? "covered" : "lost";
  }

  /** Entries with a key greater than `after`, oldest first. All entries when `after` is omitted. */
  *after(after?: number): IterableIterator<RingEntry<F>> {
    const from = after === undefined ? this.head : this.lowerBound(after + 1);
    for (let i = from; i < this.entries.length; i++) yield this.entries[i]!;
  }

  /**
   * Frames with `after < key < before`, oldest first, stopping once `maxBytes` would be
   * exceeded. Always returns the first matching frame, however large.
   */
  range(after: number, before: number, maxBytes = Infinity): Array<F> {
    const out: Array<F> = [];
    let total = 0;
    for (let i = this.lowerBound(after + 1); i < this.entries.length; i++) {
      const entry = this.entries[i]!;
      if (entry.key >= before) break;
      if (out.length > 0 && total + entry.frame.byteLength > maxBytes) break;
      out.push(entry.frame);
      total += entry.frame.byteLength;
    }
    return out;
  }

  /**
   * Apply the bounds. `push` does this itself; call it from a timer to enforce `maxAgeMs` on a
   * quiet stream. The newest entry is always kept. Returns how many entries were evicted.
   */
  evict(now: number): number {
    const last = this.entries.length - 1;
    let index = this.head;
    while (index < last) {
      const entry = this.entries[index]!;
      const overBytes = this.nextOffset - entry.offset > this.maxBytes;
      const overCount = this.entries.length - index > this.maxEntries;
      const tooOld = now - entry.at > this.maxAgeMs;
      if (!overBytes && !overCount && !tooOld) break;
      // Drop the reference now. The slot itself is reclaimed by the next compaction.
      this.entries[index] = undefined;
      index++;
    }
    const evicted = index - this.head;
    this.head = index;
    if (this.head > COMPACT_AFTER && this.head * 2 > this.entries.length) {
      this.entries = this.entries.slice(this.head);
      this.head = 0;
    }
    return evicted;
  }

  /**
   * Forget every entry. Ordinals and offsets keep counting, so a sender that still had frames
   * to read is dropped as evicted on its next pump. A sender that had read everything stays
   * attached: close it yourself if the keys are about to start over.
   */
  clear(): void {
    this.entries = [];
    this.head = 0;
  }

  stats(): RingStats {
    return { size: this.size, bytes: this.bytes, oldest: this.oldest ?? null, newest: this.newest ?? null };
  }

  private lowerBound(key: number): number {
    let lo = this.head;
    let hi = this.entries.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.entries[mid]!.key < key) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }
}
