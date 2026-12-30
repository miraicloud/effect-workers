// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Effect, Exit, Logger } from "effect";
import { RateLimit, RateLimited, type RateLimiterLike } from "../src/rate-limit.ts";
import { TestRateLimiter } from "../src/testing.ts";

const failing: RateLimiterLike = { limit: () => Promise.reject(new Error("limiter down")) };
const throwing: RateLimiterLike = {
  limit: () => {
    throw new Error("limiter missing");
  },
};
const quiet = <A, E>(effect: Effect.Effect<A, E>) => {
  const lines: Array<string> = [];
  const logger = Logger.make((options) => void lines.push(JSON.stringify(options.message)));
  return Effect.runPromise(effect.pipe(Effect.provide(Logger.layer([logger])))).then((value) => ({ value, lines }));
};

describe("RateLimit.check", () => {
  test("allows up to the limit, for each key apart, and again in the next period", async () => {
    const limiter = new TestRateLimiter({ limit: 2 });
    const ask = (key: string) => Effect.runPromise(RateLimit.check(limiter, { key }));
    expect([await ask("a"), await ask("a"), await ask("a"), await ask("b")]).toEqual([true, true, false, true]);
    limiter.nextPeriod();
    expect(await ask("a")).toBe(true);
    expect(limiter.keys).toEqual(["a", "a", "a", "b", "a"]);
  });

  test("sends a delta only when there is one, and the binding's `this` is kept", async () => {
    const seen: Array<unknown> = [];
    class Binding {
      readonly #answer = { success: true };
      async limit(options: { readonly key: string; readonly delta?: number }) {
        seen.push(options);
        return this.#answer;
      }
    }
    const limiter = new Binding();
    await Effect.runPromise(RateLimit.check(limiter, { key: "a" }));
    await Effect.runPromise(RateLimit.check(limiter, { key: "a", delta: 10 }));
    expect(seen).toEqual([{ key: "a" }, { key: "a", delta: 10 }]);
  });

  test("a limiter that fails is logged and allows, or refuses when asked to", async () => {
    for (const limiter of [failing, throwing]) {
      const allowed = await quiet(RateLimit.check(limiter, { key: "secret-key" }));
      expect(allowed.value).toBe(true);
      expect(allowed.lines.join()).toContain("allowing");
      expect(allowed.lines.join()).not.toContain("secret-key");
      const denied = await quiet(RateLimit.check(limiter, { key: "secret-key", onFailure: "deny" }));
      expect(denied.value).toBe(false);
      expect(denied.lines.join()).toContain("refusing");
    }
  });
});

describe("RateLimit.enforce", () => {
  test("fails with RateLimited over the limit, saying when to try again", async () => {
    const limiter = new TestRateLimiter({ limit: 1 });
    const enforce = RateLimit.enforce(limiter, { key: "a", periodSeconds: 60 });
    expect(await Effect.runPromise(enforce)).toBeUndefined();
    const error = await Effect.runPromise(Effect.flip(enforce));
    expect(error).toBeInstanceOf(RateLimited);
    expect(error.retryAfterSeconds).toBe(60);
    expect(error.message).toBe("Too many requests; retry after 60 seconds.");
    const caught = await Effect.runPromise(enforce.pipe(Effect.catchTag("@miraicloud/effect-workers/RateLimited", () => Effect.succeed("caught"))));
    expect(caught).toBe("caught");
  });

  test("without a period it says only that there were too many", async () => {
    const limiter = new TestRateLimiter({ limit: 0 });
    const error = await Effect.runPromise(Effect.flip(RateLimit.enforce(limiter, { key: "a" })));
    expect(error.retryAfterSeconds).toBeUndefined();
    expect(error.message).toBe("Too many requests.");
  });
});

describe("TestRateLimiter", () => {
  test("decides on the count before the call, as the platform does", async () => {
    const limiter = new TestRateLimiter({ limit: 5 });
    expect(await limiter.limit({ key: "a", delta: 4 })).toEqual({ success: true });
    expect(await limiter.limit({ key: "a", delta: 4 })).toEqual({ success: true });
    expect(await limiter.limit({ key: "a" })).toEqual({ success: false });
    expect(Exit.isFailure(await Effect.runPromiseExit(Effect.tryPromise(() => limiter.limit({ key: "a", delta: 0 }))))).toBe(true);
  });
});
