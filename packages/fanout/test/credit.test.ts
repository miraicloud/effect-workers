// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { type CreditOptions, CreditSender, type DropReason, Ring, type RingOptions } from "../src/core/index.ts";

const frame = (bytes: number): Uint8Array => new Uint8Array(bytes);

/** A ring pre-filled with dense keys `1..count`, plus a consumer attached after `after`. */
const attach = (
  setup: { readonly count?: number; readonly size?: number; readonly ring?: RingOptions; readonly after?: number },
  options: CreditOptions = {},
) => {
  const ring = new Ring(setup.ring);
  const size = setup.size ?? 10;
  for (let key = 1; key <= (setup.count ?? 0); key++) ring.push(key, frame(size), 0);
  const sent: Array<number> = [];
  const drops: Array<DropReason> = [];
  const opened = CreditSender.open(
    ring,
    setup.after,
    { send: (_frame, key) => void sent.push(key), onDrop: (reason) => void drops.push(reason) },
    options,
  );
  if (opened === "lost") throw new Error("consumer cursor is lost");
  const push = (key: number, bytes = size, prev?: number): boolean => {
    ring.push(key, frame(bytes), 0, prev);
    return opened.pump();
  };
  return { ring, sender: opened, sent, drops, push };
};

describe("CreditSender", () => {
  test("a consumer that joins live receives only frames pushed afterwards, in order", () => {
    const { sender, sent, push } = attach({ count: 2 });
    expect(sender.pump()).toBe(true);
    expect(sent).toEqual([]);
    push(3);
    push(4);
    expect(sent).toEqual([3, 4]);
    expect(sender.position).toBe(4);
  });

  test("a consumer that resumes after a covered cursor is replayed from the ring", () => {
    const { sender, sent } = attach({ count: 5, after: 2 });
    sender.pump();
    expect(sent).toEqual([3, 4, 5]);
  });

  test("a lost cursor is refused by default", () => {
    const ring = new Ring({ maxEntries: 3 });
    for (let key = 1; key <= 5; key++) ring.push(key, frame(1), 0);
    const hooks = { send: () => {}, onDrop: () => {} };
    expect(CreditSender.open(ring, 1, hooks)).toBe("lost");
    expect(CreditSender.open(ring, 1, hooks, { continuity: "loose" })).toBe("lost");
    expect(CreditSender.open(ring, 2, hooks)).not.toBe("lost");
  });

  test("ifLost oldest with loose continuity sends from the oldest frame and lets the jump through", () => {
    const { sender, sent, drops } = attach(
      { count: 5, ring: { maxEntries: 3 }, after: 1 },
      { continuity: "loose", ifLost: "oldest" },
    );
    sender.pump();
    expect(sent).toEqual([3, 4, 5]);
    expect(drops).toEqual([]);
  });

  test("ifLost oldest with strict continuity drops on the gap unless direct() bridges it", () => {
    const unbridged = attach({ count: 5, ring: { maxEntries: 3 }, after: 0 }, { ifLost: "oldest" });
    expect(unbridged.sender.pump()).toBe(false);
    expect(unbridged.sent).toEqual([]);
    expect(unbridged.drops).toEqual(["gap"]);

    const bridged = attach({ count: 5, ring: { maxEntries: 3 }, after: 0 }, { ifLost: "oldest" });
    expect(bridged.sender.direct(1, frame(10))).toBe(true);
    expect(bridged.sender.direct(2, frame(10))).toBe(true);
    // A catch-up frame that overlaps the ring is sent once: the ring copy is skipped.
    expect(bridged.sender.direct(3, frame(10))).toBe(true);
    expect(bridged.sender.pump()).toBe(true);
    expect(bridged.sent).toEqual([1, 2, 3, 4, 5]);
    expect(bridged.drops).toEqual([]);
  });

  test("direct() is bounded by the lag budget over frames in flight", () => {
    const frames = attach({}, { maxLagFrames: 3 });
    for (const key of [1, 2, 3]) expect(frames.sender.direct(key, frame(10))).toBe(true);
    expect(frames.sender.direct(4, frame(10))).toBe(false);
    expect(frames.sent).toEqual([1, 2, 3]);
    expect(frames.drops).toEqual(["lag"]);

    const bytes = attach({}, { maxLagBytes: 100 });
    expect(bytes.sender.direct(1, frame(5000))).toBe(true);
    expect(bytes.sender.ack(1)).toBe(true);
    expect(bytes.sender.direct(2, frame(60))).toBe(true);
    expect(bytes.sender.direct(3, frame(60))).toBe(false);
    expect(bytes.drops).toEqual(["lag"]);
  });

  test("direct() refuses a frame that does not follow the cursor under strict continuity", () => {
    const { sender, sent, drops } = attach({ after: 10 });
    expect(sender.direct(11, frame(1))).toBe(true);
    expect(sender.direct(11, frame(1))).toBe(true);
    expect(sender.direct(13, frame(1))).toBe(false);
    expect(sent).toEqual([11]);
    expect(drops).toEqual(["gap"]);
  });

  test("byte window: stops once a window is unacknowledged and resumes on ack", () => {
    const { sender, sent } = attach({ count: 4, size: 60, after: 0 }, { windowBytes: 100 });
    sender.pump();
    expect(sent).toEqual([1, 2]);
    expect(sender.inFlightBytes).toBe(120);
    expect(sender.ack(1)).toBe(true);
    expect(sent).toEqual([1, 2, 3]);
    expect(sender.ack(3)).toBe(true);
    expect(sent).toEqual([1, 2, 3, 4]);
    expect(sender.inFlightFrames).toBe(1);
  });

  test("byte window: a frame larger than the window still goes when nothing is in flight", () => {
    const { sent, push } = attach({ after: 0 }, { windowBytes: 100 });
    push(1, 5000);
    push(2, 10);
    expect(sent).toEqual([1]);
  });

  test("frame window of 16 with cumulative acks", () => {
    const { sender, sent } = attach({ count: 40, after: 0 }, { windowFrames: 16 });
    sender.pump();
    expect(sent.length).toBe(16);
    expect(sender.ack(16)).toBe(true);
    expect(sent.length).toBe(32);
    expect(sent.at(-1)).toBe(32);
    expect(sender.ack(20)).toBe(true);
    expect(sent.at(-1)).toBe(36);
    expect(sender.inFlightFrames).toBe(16);
    expect(sender.acks).toBe(2);
  });

  test("an ack for a key that is not in flight is refused and changes nothing", () => {
    const { sender, sent } = attach({ count: 3, after: 0 }, { windowFrames: 2 });
    sender.pump();
    expect(sent).toEqual([1, 2]);
    expect(sender.ack(3)).toBe(false);
    expect(sender.ack(0)).toBe(false);
    expect(sender.ack(1)).toBe(true);
    expect(sender.ack(1)).toBe(false);
    expect(sender.inFlightFrames).toBe(2);
    expect(sent).toEqual([1, 2, 3]);
  });

  test("ackOldest releases the oldest frames in flight, one acknowledgement per frame", () => {
    const { sender, sent } = attach({ count: 5, after: 0 }, { windowFrames: 2 });
    sender.pump();
    expect(sender.ackOldest()).toBe(true);
    expect(sent).toEqual([1, 2, 3]);
    expect(sender.ackOldest(2)).toBe(true);
    expect(sent).toEqual([1, 2, 3, 4, 5]);
    expect(sender.ackOldest(3)).toBe(false);
    expect(sender.inFlightFrames).toBe(2);
  });

  test("drops a consumer that falls more than its frame budget behind", () => {
    const { sent, drops, push } = attach({ after: 0 }, { windowFrames: 16, maxLagFrames: 512 });
    for (let key = 1; key <= 512; key++) expect(push(key)).toBe(true);
    expect(sent.length).toBe(16);
    expect(drops).toEqual([]);
    expect(push(513)).toBe(false);
    expect(drops).toEqual(["lag"]);
    expect(push(514)).toBe(false);
    expect(drops).toEqual(["lag"]);
    expect(sent.length).toBe(16);
  });

  test("drops a consumer that falls more than its byte budget behind", () => {
    const { sender, drops, push } = attach({ after: 0, size: 100 }, { windowBytes: 100, maxLagBytes: 1000 });
    for (let key = 1; key <= 10; key++) expect(push(key)).toBe(true);
    expect(sender.lagBytes).toBe(1000);
    expect(push(11)).toBe(false);
    expect(drops).toEqual(["lag"]);
    expect(sender.dead).toBe(true);
  });

  test("drops a consumer whose next frame left the ring before the window opened", () => {
    const { sent, drops, push } = attach({ after: 0, ring: { maxEntries: 4 } }, { windowFrames: 1 });
    expect(push(1)).toBe(true);
    for (let key = 2; key <= 5; key++) expect(push(key)).toBe(true);
    expect(push(6)).toBe(false);
    expect(sent).toEqual([1]);
    expect(drops).toEqual(["evicted"]);
  });

  test("clearing the ring drops consumers that still had frames to read", () => {
    const { ring, sender, drops } = attach({ count: 3, after: 0 }, { windowFrames: 1 });
    sender.pump();
    ring.clear();
    expect(sender.pump()).toBe(false);
    expect(drops).toEqual(["evicted"]);
  });

  test("strict continuity never sends across a gap; loose does", () => {
    const strict = attach({ after: 0 });
    strict.push(1);
    strict.push(2);
    expect(strict.push(5)).toBe(false);
    expect(strict.sent).toEqual([1, 2]);
    expect(strict.drops).toEqual(["gap"]);

    const loose = attach({ after: 0 }, { continuity: "loose" });
    loose.push(1);
    loose.push(2);
    expect(loose.push(5)).toBe(true);
    expect(loose.sent).toEqual([1, 2, 5]);
    expect(loose.drops).toEqual([]);
  });

  test("strict continuity follows prev for sparse keys", () => {
    const { sent, drops, push } = attach({ after: 90 });
    expect(push(100, 10, 90)).toBe(true);
    expect(push(140, 10, 100)).toBe(true);
    expect(push(200, 10, 150)).toBe(false);
    expect(sent).toEqual([100, 140]);
    expect(drops).toEqual(["gap"]);
  });

  test("a consumer ahead of the ring skips what it already holds", () => {
    const { ring, sent, drops, push } = attach({ count: 3, after: 5 });
    expect(ring.position(5)).toBe("ahead");
    for (const key of [4, 5, 6, 7]) push(key);
    expect(sent).toEqual([6, 7]);
    expect(drops).toEqual([]);
  });

  test("canSend holds frames back without moving the cursor", () => {
    let open = false;
    const { sender, sent } = attach({ count: 3, after: 0 }, { canSend: () => open });
    expect(sender.pump()).toBe(true);
    expect(sent).toEqual([]);
    expect(sender.position).toBe(0);
    open = true;
    sender.pump();
    expect(sent).toEqual([1, 2, 3]);
  });

  test("a throwing send drops the consumer once and stops everything after", () => {
    const ring = new Ring();
    for (let key = 1; key <= 3; key++) ring.push(key, frame(1), 0);
    const drops: Array<DropReason> = [];
    let calls = 0;
    const sender = CreditSender.open(
      ring,
      0,
      {
        send: () => {
          calls++;
          throw new Error("socket closed");
        },
        onDrop: (reason) => void drops.push(reason),
      },
    );
    if (sender === "lost") throw new Error("unexpected");
    expect(sender.pump()).toBe(false);
    expect(sender.pump()).toBe(false);
    expect(calls).toBe(1);
    expect(drops).toEqual(["send-failed"]);
    expect(sender.ack(1)).toBe(false);
    expect(sender.direct(9, frame(1))).toBe(false);
  });

  test("close() stops sending without reporting a drop", () => {
    const { sender, sent, drops, push } = attach({ count: 2, after: 0 }, { windowFrames: 1 });
    sender.pump();
    sender.close();
    expect(push(3)).toBe(false);
    expect(sent).toEqual([1]);
    expect(drops).toEqual([]);
    expect(sender.inFlightFrames).toBe(0);
  });

  test("counts frames, bytes and lag", () => {
    const { sender } = attach({ count: 4, size: 25, after: 0 }, { windowFrames: 2 });
    sender.pump();
    expect(sender.sent).toBe(2);
    expect(sender.sentBytes).toBe(50);
    expect(sender.lagFrames).toBe(4);
    expect(sender.lagBytes).toBe(100);
    sender.ack(2);
    expect(sender.lagFrames).toBe(2);
    expect(sender.lagBytes).toBe(50);
  });

  test("rejects a window that could never send", () => {
    const ring = new Ring();
    const hooks = { send: () => {}, onDrop: () => {} };
    expect(() => CreditSender.open(ring, undefined, hooks, { windowBytes: 0 })).toThrow(RangeError);
    expect(() => CreditSender.open(ring, undefined, hooks, { windowFrames: 0 })).toThrow(RangeError);
  });
});
