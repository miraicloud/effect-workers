// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Backoff, Link, type LinkOptions, type Timers } from "../src/core/index.ts";

/** Manual clock: timers fire only when the test advances time. */
class FakeTimers implements Timers {
  now = 0;
  private ids = 0;
  private tasks = new Map<number, { readonly at: number; readonly run: () => void }>();

  set(callback: () => void, delayMs: number): unknown {
    const id = ++this.ids;
    this.tasks.set(id, { at: this.now + delayMs, run: callback });
    return id;
  }

  clear(handle: unknown): void {
    this.tasks.delete(handle as number);
  }

  get pending(): number {
    return this.tasks.size;
  }

  advance(ms: number): void {
    const target = this.now + ms;
    for (;;) {
      let due: number | undefined;
      let dueAt = Infinity;
      for (const [id, task] of this.tasks) {
        if (task.at <= target && task.at < dueAt) {
          due = id;
          dueAt = task.at;
        }
      }
      if (due === undefined) break;
      const task = this.tasks.get(due)!;
      this.tasks.delete(due);
      this.now = task.at;
      task.run();
    }
    this.now = target;
  }
}

interface Conn {
  readonly id: number;
}

interface PendingDial {
  readonly attempt: number;
  readonly resolve: (connection: Conn | undefined) => void;
  readonly reject: (error: unknown) => void;
}

const harness = (overrides: Partial<LinkOptions<Conn>> = {}) => {
  const timers = new FakeTimers();
  const dials: Array<PendingDial> = [];
  const events: Array<string> = [];
  const link = new Link<Conn>({
    dial: (attempt) =>
      new Promise<Conn | undefined>((resolve, reject) => {
        dials.push({ attempt, resolve, reject });
      }),
    onOpen: (connection) => void events.push(`open:${connection.id}`),
    dispose: (connection, why) => void events.push(`dispose:${connection.id}:${why}`),
    onDown: (loss, willRetry) => void events.push(`down:${loss.cause}:${willRetry}`),
    onGiveUp: (loss) => void events.push(`giveup:${loss.cause}`),
    backoff: { baseMs: 250, maxMs: 4000 },
    timers,
    ...overrides,
  });
  return { link, timers, dials, events };
};

/** Let promise callbacks run. */
const settle = async (): Promise<void> => {
  for (let i = 0; i < 5; i++) await Promise.resolve();
};

/** Bring a link to `open` on a fresh connection. */
const open = async (h: ReturnType<typeof harness>, id: number): Promise<Conn> => {
  const connection: Conn = { id };
  h.dials.at(-1)!.resolve(connection);
  await settle();
  return connection;
};

describe("Link", () => {
  test("dials when wanted and adopts the connection", async () => {
    const h = harness();
    expect(h.link.state).toBe("idle");
    h.link.want(true);
    expect(h.link.state).toBe("dialing");
    expect(h.dials.map((dial) => dial.attempt)).toEqual([1]);
    const connection = await open(h, 1);
    expect(h.link.state).toBe("open");
    expect(h.link.connection).toBe(connection);
    expect(h.events).toEqual(["open:1"]);
    h.link.want(true);
    expect(h.dials.length).toBe(1);
  });

  test("retries a refused or failed dial with a doubling delay up to the ceiling", async () => {
    const h = harness();
    h.link.want(true);
    for (const delay of [250, 500, 1000, 2000, 4000, 4000]) {
      const before = h.dials.length;
      if (before % 2 === 1) h.dials.at(-1)!.resolve(undefined);
      else h.dials.at(-1)!.reject(new Error("unreachable"));
      await settle();
      expect(h.link.state).toBe("backoff");
      h.timers.advance(delay - 1);
      expect(h.dials.length).toBe(before);
      h.timers.advance(1);
      expect(h.dials.length).toBe(before + 1);
      expect(h.dials.at(-1)!.attempt).toBe(before + 1);
    }
    expect(h.events).toEqual([]);
  });

  test("an open connection resets the delay, and a lost one is redialled from attempt 1", async () => {
    const h = harness();
    h.link.want(true);
    h.dials.at(-1)!.resolve(undefined);
    await settle();
    h.timers.advance(250);
    h.dials.at(-1)!.resolve(undefined);
    await settle();
    h.timers.advance(500);
    const first = await open(h, 1);

    h.link.lost(first, { cause: "close", code: 1006 });
    expect(h.link.state).toBe("backoff");
    expect(h.link.connection).toBeUndefined();
    h.timers.advance(249);
    expect(h.dials.length).toBe(3);
    h.timers.advance(1);
    expect(h.dials.length).toBe(4);
    expect(h.dials.at(-1)!.attempt).toBe(1);
    await open(h, 2);
    expect(h.events).toEqual(["open:1", "down:close:true", "open:2"]);
  });

  test("without linger, dropping demand disposes of the connection at once", async () => {
    const h = harness();
    h.link.want(true);
    await open(h, 1);
    h.link.want(false);
    expect(h.link.state).toBe("idle");
    expect(h.link.connection).toBeUndefined();
    expect(h.events).toEqual(["open:1", "dispose:1:idle"]);
    expect(h.timers.pending).toBe(0);
  });

  test("linger keeps the upstream, and returning demand cancels the teardown", async () => {
    const h = harness({ lingerMs: 60_000 });
    h.link.want(true);
    const connection = await open(h, 1);
    h.link.want(false);
    expect(h.link.state).toBe("lingering");
    expect(h.link.connection).toBe(connection);
    h.timers.advance(30_000);
    h.link.want(true);
    expect(h.link.state).toBe("open");
    h.timers.advance(120_000);
    expect(h.events).toEqual(["open:1"]);

    h.link.want(false);
    h.timers.advance(59_999);
    expect(h.link.state).toBe("lingering");
    h.timers.advance(1);
    expect(h.link.state).toBe("idle");
    expect(h.events).toEqual(["open:1", "dispose:1:idle"]);
    expect(h.dials.length).toBe(1);
  });

  test("a connection lost while lingering is not redialled", async () => {
    const h = harness({ lingerMs: 60_000 });
    h.link.want(true);
    const connection = await open(h, 1);
    h.link.want(false);
    h.link.lost(connection, { cause: "close" });
    expect(h.link.state).toBe("idle");
    h.timers.advance(120_000);
    expect(h.dials.length).toBe(1);
    expect(h.events).toEqual(["open:1", "down:close:false"]);
    expect(h.timers.pending).toBe(0);
  });

  test("dropping demand during a dial abandons it and disposes of the late connection", async () => {
    const h = harness();
    h.link.want(true);
    h.link.want(false);
    expect(h.link.state).toBe("idle");
    await open(h, 1);
    expect(h.link.state).toBe("idle");
    expect(h.link.connection).toBeUndefined();
    expect(h.events).toEqual(["dispose:1:late"]);
  });

  test("demand that returns during an abandoned dial starts a new dial and ignores the old result", async () => {
    const h = harness();
    h.link.want(true);
    h.link.want(false);
    h.link.want(true);
    expect(h.dials.length).toBe(2);
    h.dials[0]!.resolve({ id: 1 });
    await settle();
    expect(h.link.state).toBe("dialing");
    h.dials[1]!.resolve({ id: 2 });
    await settle();
    expect(h.link.connection?.id).toBe(2);
    expect(h.events).toEqual(["dispose:1:late", "open:2"]);
  });

  test("dropping demand during a backoff cancels the retry", async () => {
    const h = harness();
    h.link.want(true);
    h.dials.at(-1)!.resolve(undefined);
    await settle();
    expect(h.link.state).toBe("backoff");
    h.link.want(false);
    expect(h.link.state).toBe("idle");
    h.timers.advance(60_000);
    expect(h.dials.length).toBe(1);
    expect(h.timers.pending).toBe(0);
  });

  test("a loss the owner will not retry makes the link give up", async () => {
    const h = harness({ retry: (loss) => loss.cause === "close" || loss.cause === "error" });
    h.link.want(true);
    const connection = await open(h, 1);
    h.link.lost(connection, { cause: "gap" });
    expect(h.link.state).toBe("idle");
    expect(h.link.wanted).toBe(false);
    h.timers.advance(60_000);
    expect(h.dials.length).toBe(1);
    expect(h.events).toEqual(["open:1", "down:gap:false", "giveup:gap"]);

    h.link.want(true);
    expect(h.dials.length).toBe(2);
    expect(h.dials.at(-1)!.attempt).toBe(1);
  });

  test("one immediate repair attempt, then give up", async () => {
    const h = harness({ backoff: { baseMs: 0, maxMs: 0 }, maxAttempts: 1 });
    h.link.want(true);
    const first = await open(h, 1);
    h.link.lost(first, { cause: "close" });
    h.timers.advance(0);
    expect(h.dials.length).toBe(2);
    h.dials.at(-1)!.resolve(undefined);
    await settle();
    expect(h.link.state).toBe("idle");
    expect(h.events).toEqual(["open:1", "down:close:true", "giveup:refused"]);
    h.timers.advance(60_000);
    expect(h.dials.length).toBe(2);

    const repaired = harness({ backoff: { baseMs: 0, maxMs: 0 }, maxAttempts: 1 });
    repaired.link.want(true);
    const lost = await open(repaired, 1);
    repaired.link.lost(lost, { cause: "error" });
    repaired.timers.advance(0);
    await open(repaired, 2);
    expect(repaired.link.state).toBe("open");
    expect(repaired.events).toEqual(["open:1", "down:error:true", "open:2"]);
  });

  test("a dial that outlives its timeout fails, and its late connection is disposed of", async () => {
    const h = harness({ dialTimeoutMs: 1500 });
    h.link.want(true);
    h.timers.advance(1499);
    expect(h.link.state).toBe("dialing");
    h.timers.advance(1);
    expect(h.link.state).toBe("backoff");
    await open(h, 1);
    expect(h.link.state).toBe("backoff");
    expect(h.events).toEqual(["dispose:1:late"]);
    h.timers.advance(250);
    expect(h.dials.length).toBe(2);
    expect(h.dials.at(-1)!.attempt).toBe(2);
    await open(h, 2);
    expect(h.link.state).toBe("open");
    expect(h.timers.pending).toBe(0);
  });

  test("a stale connection reported lost is ignored", async () => {
    const h = harness();
    h.link.want(true);
    const first = await open(h, 1);
    h.link.lost(first, { cause: "close" });
    h.timers.advance(250);
    const second = await open(h, 2);
    h.link.lost(first, { cause: "error" });
    expect(h.link.state).toBe("open");
    expect(h.link.connection).toBe(second);
    expect(h.events).toEqual(["open:1", "down:close:true", "open:2"]);
  });

  test("a connection that ends before its dial resolves counts as a failed dial", async () => {
    const h = harness();
    h.link.want(true);
    const dead: Conn = { id: 1 };
    h.link.lost(dead, { cause: "close", code: 1006 });
    h.dials.at(-1)!.resolve(dead);
    await settle();
    expect(h.link.state).toBe("backoff");
    expect(h.link.connection).toBeUndefined();
    expect(h.events).toEqual([]);
    h.timers.advance(250);
    expect(h.dials.at(-1)!.attempt).toBe(2);
    await open(h, 2);
    expect(h.events).toEqual(["open:2"]);
  });

  test("a late connection that already ended is not disposed of again", async () => {
    const h = harness();
    h.link.want(true);
    h.link.want(false);
    const dead: Conn = { id: 1 };
    h.link.lost(dead, { cause: "close" });
    h.dials.at(-1)!.resolve(dead);
    await settle();
    expect(h.link.state).toBe("idle");
    expect(h.events).toEqual([]);
  });

  test("stop() disposes of the connection and nothing happens afterwards", async () => {
    const h = harness();
    h.link.want(true);
    const connection = await open(h, 1);
    h.link.stop();
    expect(h.link.state).toBe("stopped");
    expect(h.events).toEqual(["open:1", "dispose:1:stopped"]);
    h.link.want(true);
    h.link.lost(connection, { cause: "close" });
    h.link.stop();
    h.timers.advance(60_000);
    expect(h.dials.length).toBe(1);
    expect(h.events).toEqual(["open:1", "dispose:1:stopped"]);
  });

  test("stop() during a dial disposes of the late connection", async () => {
    const h = harness({ dialTimeoutMs: 1500 });
    h.link.want(true);
    h.link.stop();
    expect(h.timers.pending).toBe(0);
    await open(h, 1);
    expect(h.link.state).toBe("stopped");
    expect(h.events).toEqual(["dispose:1:late"]);
  });

  test("a dial that throws synchronously counts as a failed dial", async () => {
    let calls = 0;
    const h = harness({
      dial: () => {
        calls++;
        throw new Error("no binding");
      },
      maxAttempts: 2,
    });
    h.link.want(true);
    await settle();
    expect(h.link.state).toBe("backoff");
    h.timers.advance(250);
    await settle();
    expect(calls).toBe(2);
    expect(h.link.state).toBe("idle");
    expect(h.events).toEqual(["giveup:dial"]);
  });

  test("rejects a retry limit below one", () => {
    expect(() => harness({ maxAttempts: 0 })).toThrow(RangeError);
  });
});

describe("Backoff", () => {
  test("doubles from the base to the ceiling and resets", () => {
    const backoff = new Backoff({ baseMs: 500, maxMs: 10_000 });
    expect([1, 2, 3, 4, 5, 6, 7].map(() => backoff.next())).toEqual([500, 1000, 2000, 4000, 8000, 10_000, 10_000]);
    backoff.reset();
    expect(backoff.next()).toBe(500);
  });

  test("adds jitter on top of the delay, and honours the factor", () => {
    const backoff = new Backoff({ baseMs: 500, maxMs: 10_000, factor: 3, jitterMs: 250 }, () => 0.5);
    expect(backoff.next()).toBe(625);
    expect(backoff.next()).toBe(1625);
    expect(backoff.next()).toBe(4625);
  });

  test("a base of zero retries at once every time", () => {
    const backoff = new Backoff({ baseMs: 0, maxMs: 4000 });
    expect([backoff.next(), backoff.next(), backoff.next()]).toEqual([0, 0, 0]);
  });

  test("rejects options that make no sense", () => {
    expect(() => new Backoff({ baseMs: -1, maxMs: 10 })).toThrow(RangeError);
    expect(() => new Backoff({ baseMs: 100, maxMs: 10 })).toThrow(RangeError);
    expect(() => new Backoff({ baseMs: 1, maxMs: 10, factor: 0.5 })).toThrow(RangeError);
    expect(() => new Backoff({ baseMs: 1, maxMs: 10, jitterMs: -1 })).toThrow(RangeError);
  });
});
