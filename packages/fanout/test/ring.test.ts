// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Ring } from "../src/core/index.ts";

const frame = (bytes: number): Uint8Array => new Uint8Array(bytes);
const keys = (ring: Ring<Uint8Array>, after?: number): Array<number> => [...ring.after(after)].map((entry) => entry.key);

describe("Ring", () => {
  test("appends ascending keys and refuses a duplicate or stale key without changing anything", () => {
    const ring = new Ring();
    expect(ring.push(1, frame(10), 0)).toBe(true);
    expect(ring.push(2, frame(10), 0)).toBe(true);
    expect(ring.push(2, frame(99), 0)).toBe(false);
    expect(ring.push(1, frame(99), 0)).toBe(false);
    expect(ring.stats()).toEqual({ size: 2, bytes: 20, oldest: 1, newest: 2 });
    expect(ring.end).toBe(2);
  });

  test("rejects a key that is not a safe integer and a prev that is not below the key", () => {
    const ring = new Ring();
    expect(() => ring.push(1.5, frame(1), 0)).toThrow(RangeError);
    expect(() => ring.push(Number.MAX_SAFE_INTEGER + 1, frame(1), 0)).toThrow(RangeError);
    expect(() => ring.push(5, frame(1), 0, 5)).toThrow(RangeError);
    expect(() => ring.push(5, frame(1), 0, 9)).toThrow(RangeError);
    expect(ring.size).toBe(0);
  });

  test("rejects bounds that could never hold a frame", () => {
    expect(() => new Ring({ maxBytes: 0 })).toThrow(RangeError);
    expect(() => new Ring({ maxEntries: 0 })).toThrow(RangeError);
    expect(() => new Ring({ maxAgeMs: 0 })).toThrow(RangeError);
  });

  test("stores frames by reference, Uint8Array and ArrayBuffer alike", () => {
    const view = frame(8);
    const views = new Ring();
    views.push(1, view, 0);
    expect(views.get(1)).toBe(view);

    const buffer = new ArrayBuffer(8);
    const buffers = new Ring<ArrayBuffer>();
    buffers.push(1, buffer, 0);
    expect(buffers.get(1)).toBe(buffer);
    expect(buffers.bytes).toBe(8);
  });

  test("evicts by bytes from the oldest end and always keeps the newest frame", () => {
    const ring = new Ring({ maxBytes: 100 });
    for (const key of [1, 2, 3, 4]) ring.push(key, frame(40), 0);
    expect(keys(ring)).toEqual([3, 4]);
    expect(ring.bytes).toBe(80);

    ring.push(5, frame(500), 0);
    expect(keys(ring)).toEqual([5]);
    expect(ring.bytes).toBe(500);
  });

  test("evicts by entry count", () => {
    const ring = new Ring({ maxEntries: 3 });
    for (let key = 1; key <= 5; key++) ring.push(key, frame(1), 0);
    expect(keys(ring)).toEqual([3, 4, 5]);
    expect(ring.has(2)).toBe(false);
    expect(ring.has(3)).toBe(true);
  });

  test("evicts by age on push and from a timer, keeping the newest frame", () => {
    const ring = new Ring({ maxAgeMs: 1000 });
    ring.push(1, frame(1), 0);
    ring.push(2, frame(1), 500);
    ring.push(3, frame(1), 1600);
    expect(keys(ring)).toEqual([3]);

    const quiet = new Ring({ maxAgeMs: 1000 });
    quiet.push(1, frame(1), 0);
    quiet.push(2, frame(1), 100);
    expect(quiet.evict(1050)).toBe(1);
    expect(keys(quiet)).toEqual([2]);
    expect(quiet.evict(60_000)).toBe(0);
    expect(keys(quiet)).toEqual([2]);
  });

  test("position() with dense keys", () => {
    const ring = new Ring();
    expect(ring.position(0)).toBe("empty");
    for (const key of [5, 6, 7]) ring.push(key, frame(1), 0);
    expect(ring.floor).toBe(4);
    expect(ring.position(8)).toBe("ahead");
    expect(ring.position(7)).toBe("live");
    expect(ring.position(6)).toBe("covered");
    expect(ring.position(4)).toBe("covered");
    expect(ring.position(3)).toBe("lost");
  });

  test("position() with sparse keys follows prev, not key - 1", () => {
    const ring = new Ring();
    ring.push(100, frame(1), 0, 90);
    ring.push(140, frame(1), 0, 100);
    ring.push(141, frame(1), 0, 140);
    expect(ring.floor).toBe(90);
    expect(ring.position(90)).toBe("covered");
    expect(ring.position(89)).toBe("lost");
    expect(ring.position(100)).toBe("covered");
    expect(ring.position(141)).toBe("live");
    expect(ring.position(150)).toBe("ahead");
    expect(ring.entry(140)?.prev).toBe(100);
  });

  test("eviction moves the floor to the prev of the oldest frame still held", () => {
    const ring = new Ring({ maxEntries: 2 });
    ring.push(100, frame(1), 0, 90);
    ring.push(140, frame(1), 0, 100);
    ring.push(141, frame(1), 0, 140);
    expect(ring.floor).toBe(100);
    expect(ring.position(100)).toBe("covered");
    expect(ring.position(90)).toBe("lost");
  });

  test("after(), range() and ordinalAfter()", () => {
    const ring = new Ring();
    for (let key = 1; key <= 6; key++) ring.push(key, frame(10), 0);
    expect(keys(ring)).toEqual([1, 2, 3, 4, 5, 6]);
    expect(keys(ring, 4)).toEqual([5, 6]);
    expect(keys(ring, 6)).toEqual([]);

    expect(ring.range(1, 5).length).toBe(3);
    expect(ring.range(1, 5, 25).length).toBe(2);
    expect(ring.range(1, 5, 1).length).toBe(1);
    expect(ring.range(6, 9)).toEqual([]);

    expect(ring.ordinalAfter(0)).toBe(0);
    expect(ring.ordinalAfter(3)).toBe(3);
    expect(ring.ordinalAfter(6)).toBe(ring.end);
    expect(ring.at(3)?.key).toBe(4);
  });

  test("ordinals and offsets keep counting across eviction and clear()", () => {
    const ring = new Ring({ maxEntries: 2 });
    ring.push(1, frame(10), 0);
    ring.push(2, frame(20), 0);
    ring.push(3, frame(30), 0);
    expect(ring.at(0)).toBeUndefined();
    expect(ring.start).toBe(1);
    expect(ring.end).toBe(3);
    expect(ring.at(1)?.offset).toBe(10);
    expect(ring.offsetAt(2)).toBe(30);
    expect(ring.offsetAt(3)).toBe(60);
    expect(ring.endOffset).toBe(60);

    ring.clear();
    expect(ring.size).toBe(0);
    expect(ring.bytes).toBe(0);
    expect(ring.start).toBe(3);
    expect(ring.end).toBe(3);
    expect(ring.position(3)).toBe("empty");

    ring.push(9, frame(5), 0);
    expect(ring.at(3)?.key).toBe(9);
    expect(ring.at(3)?.offset).toBe(60);
  });

  test("lookups stay correct after the backing array is compacted", () => {
    const ring = new Ring({ maxEntries: 10 });
    for (let key = 1; key <= 5000; key++) ring.push(key, frame(3), key);
    expect(ring.size).toBe(10);
    expect(ring.bytes).toBe(30);
    expect(ring.oldest).toBe(4991);
    expect(ring.newest).toBe(5000);
    expect(ring.get(4995)).toBeDefined();
    expect(ring.get(4990)).toBeUndefined();
    expect(ring.at(ring.end - 1)?.key).toBe(5000);
    expect(ring.at(ring.start)?.key).toBe(4991);
    expect(ring.position(4990)).toBe("covered");
    expect(ring.position(4989)).toBe("lost");
    expect(keys(ring, 4998)).toEqual([4999, 5000]);
  });
});
