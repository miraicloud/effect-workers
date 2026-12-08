// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Data, Effect, Fiber, Logger, Option, Schedule, Schema } from "effect";
import { TestClock } from "effect/testing";
import { Invocation, Worker } from "../src/index.ts";
import { EnvTag } from "../src/runtime/env.ts";
import {
  type MessageBatchLike,
  type MessageLike,
  Queue,
  QueueSendError,
  type QueueSendRequest,
  type QueueRetryOptions,
} from "../src/queue.ts";

// -----------------------------------------------------------------------------
// Fakes
// -----------------------------------------------------------------------------

type Call = { readonly type: "ack" } | { readonly type: "retry"; readonly options: QueueRetryOptions | undefined };

interface FakeMessage extends MessageLike {
  readonly calls: Array<Call>;
}

const message = (id: string, body: unknown, attempts = 1): FakeMessage => {
  const calls: Array<Call> = [];
  return {
    id,
    timestamp: new Date(0),
    body,
    attempts,
    calls,
    ack: () => void calls.push({ type: "ack" }),
    retry: (options?: QueueRetryOptions) => void calls.push({ type: "retry", options }),
  };
};

const batchOf = (...messages: Array<FakeMessage>): MessageBatchLike => ({ queue: "orders", messages });

interface FakeProducer {
  readonly sent: Array<unknown>;
  readonly batches: Array<Array<QueueSendRequest>>;
  readonly batchOptions: Array<unknown>;
  send(body: unknown): Promise<void>;
  sendBatch(messages: Iterable<QueueSendRequest>, options?: unknown): Promise<void>;
}

const producer = (options: { readonly failSend?: boolean; readonly failBatchAt?: number } = {}): FakeProducer => {
  const sent: Array<unknown> = [];
  const batches: Array<Array<QueueSendRequest>> = [];
  const batchOptions: Array<unknown> = [];
  return {
    sent,
    batches,
    batchOptions,
    send: (body) => (options.failSend ? Promise.reject(new Error("dlq down")) : (sent.push(body), Promise.resolve())),
    sendBatch: (messages, opts) => {
      if (options.failBatchAt === batches.length) return Promise.reject(new Error("queue down"));
      batches.push([...messages]);
      batchOptions.push(opts);
      return Promise.resolve();
    },
  };
};

interface LogLine {
  readonly level: string;
  readonly message: unknown;
}

/** Run with a TestClock and a capturing logger. */
const run = async <A, E>(effect: Effect.Effect<A, E>, logs: Array<LogLine> = []): Promise<A> => {
  const logger = Logger.make((o) => void logs.push({ level: o.logLevel, message: o.message }));
  return Effect.runPromise(
    effect.pipe(
      Effect.provideService(Logger.CurrentLoggers, new Set([logger])),
      Effect.provide(TestClock.layer()),
    ),
  );
};

const Order = Schema.Struct({ id: Schema.String, qty: Schema.Number });

class Transient extends Data.TaggedError("Transient")<{}> {}
class Fatal extends Data.TaggedError("Fatal")<{}> {}

// -----------------------------------------------------------------------------
// Queue.consumer
// -----------------------------------------------------------------------------

describe("Queue.consumer", () => {
  test("decodes bodies, acks successes, and acks-and-logs undecodable (poison) messages", async () => {
    const seen: Array<unknown> = [];
    const good = message("m1", { id: "a", qty: 2 });
    const bad = message("m2", { id: 42 });
    const logs: Array<LogLine> = [];
    const handler = Queue.consumer({
      schema: Order,
      handler: (body) => Effect.sync(() => void seen.push(body)),
    });
    await run(handler(batchOf(good, bad)), logs);
    expect(seen).toEqual([{ id: "a", qty: 2 }]);
    expect(good.calls).toEqual([{ type: "ack" }]);
    expect(bad.calls).toEqual([{ type: "ack" }]);
    const poisonLog = logs.find((l) => l.level === "Error");
    expect(JSON.stringify(poisonLog?.message)).toContain("decode");
    expect(JSON.stringify(poisonLog?.message)).toContain("m2");
  });

  test("poison messages go to a dead-letter queue (raw body) and are then acked", async () => {
    const dlq = producer();
    const bad = message("m1", "not an order");
    await run(Queue.consumer({ schema: Order, onPoison: { deadLetter: dlq }, handler: () => Effect.void })(batchOf(bad)));
    expect(dlq.sent).toEqual(["not an order"]);
    expect(bad.calls).toEqual([{ type: "ack" }]);
  });

  test("dead-letter binding by env name; a failed dead-letter send retries instead of losing the message", async () => {
    const dlq = producer({ failSend: true });
    const bad = message("m1", null);
    const consumer = Queue.consumer({ schema: Order, onPoison: { deadLetter: "DLQ" }, handler: () => Effect.void });
    await run(consumer(batchOf(bad)).pipe(Effect.provideService(EnvTag, { DLQ: dlq })));
    expect(dlq.sent).toEqual([]);
    expect(bad.calls).toEqual([{ type: "retry", options: undefined }]);

    const ok = producer();
    const bad2 = message("m2", null);
    await run(consumer(batchOf(bad2)).pipe(Effect.provideService(EnvTag, { DLQ: ok })));
    expect(ok.sent).toEqual([null]);
    expect(bad2.calls).toEqual([{ type: "ack" }]);
  });

  test("retry delaySeconds is computed from the Schedule for message.attempts", async () => {
    const msgs = [1, 2, 3, 4].map((n) => message(`m${n}`, { id: "a", qty: n }, n));
    await run(
      Queue.consumer({
        schema: Order,
        retry: { delay: Schedule.exponential("1 second") },
        handler: () => Effect.fail(new Transient()),
      })(batchOf(...msgs)),
    );
    expect(msgs.map((m) => m.calls)).toEqual([
      [{ type: "retry", options: { delaySeconds: 1 } }],
      [{ type: "retry", options: { delaySeconds: 2 } }],
      [{ type: "retry", options: { delaySeconds: 4 } }],
      [{ type: "retry", options: { delaySeconds: 8 } }],
    ]);
  });

  test("delays round up to whole seconds and clamp to 12 h; no schedule means platform default", async () => {
    const rounded = await run(Queue.retryDelaySeconds(Schedule.spaced("1500 millis"), 1, undefined));
    expect(Option.getOrUndefined(rounded)).toBe(2);
    const clamped = await run(Queue.retryDelaySeconds(Schedule.exponential("1 hour"), 10, undefined));
    expect(clamped._tag === "Some" && clamped.value).toBe(43_200);

    const m = message("m1", { id: "a", qty: 1 }, 5);
    await run(Queue.consumer({ schema: Order, handler: () => Effect.fail(new Transient()) })(batchOf(m)));
    expect(m.calls).toEqual([{ type: "retry", options: undefined }]);
  });

  test("an exhausted schedule or a non-retryable error is poison", async () => {
    const dlq = producer();
    const exhausted = message("m1", { id: "x", qty: 1 }, 3);
    const early = message("m2", { id: "y", qty: 1 }, 2);
    const fatal = message("m3", { id: "fatal", qty: 1 }, 1);
    await run(
      Queue.consumer({
        schema: Order,
        handler: (body): Effect.Effect<void, Transient | Fatal> =>
          body.id === "fatal" ? Effect.fail(new Fatal()) : Effect.fail(new Transient()),
        retry: {
          when: (e) => e._tag === "Transient",
          delay: Schedule.exponential("1 second").pipe(Schedule.upTo({ times: 2 })),
        },
        onPoison: { deadLetter: dlq },
      })(batchOf(exhausted, early, fatal)),
    );
    expect(early.calls).toEqual([{ type: "retry", options: { delaySeconds: 2 } }]);
    expect(exhausted.calls).toEqual([{ type: "ack" }]);
    expect(fatal.calls).toEqual([{ type: "ack" }]);
    expect(dlq.sent).toEqual([{ id: "x", qty: 1 }, { id: "fatal", qty: 1 }]);
  });

  test("a defect retries the message with the platform default delay", async () => {
    const m = message("m1", { id: "a", qty: 1 });
    const logs: Array<LogLine> = [];
    await run(
      Queue.consumer({
        schema: Order,
        retry: { delay: Schedule.spaced("10 seconds") },
        handler: () => Effect.die(new Error("boom")),
      })(batchOf(m)),
      logs,
    );
    expect(m.calls).toEqual([{ type: "retry", options: undefined }]);
    expect(logs.some((l) => l.level === "Error" && JSON.stringify(l.message).includes("boom"))).toBe(true);
  });

  test("concurrency is bounded (TestClock-driven)", async () => {
    let inFlight = 0;
    let maxInFlight = 0;
    const msgs = Array.from({ length: 6 }, (_, i) => message(`m${i}`, { id: String(i), qty: i }));
    const consumer = Queue.consumer({
      schema: Order,
      concurrency: 2,
      handler: () =>
        Effect.gen(function* () {
          inFlight++;
          maxInFlight = Math.max(maxInFlight, inFlight);
          yield* Effect.sleep("1 second");
          inFlight--;
        }),
    });
    const elapsed = await run(Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(consumer(batchOf(...msgs)));
      let steps = 0;
      while (fiber.pollUnsafe() === undefined) {
        yield* TestClock.adjust("1 second");
        steps++;
      }
      yield* Fiber.join(fiber);
      return steps;
    }));
    expect(maxInFlight).toBe(2);
    expect(elapsed).toBe(3);
    expect(msgs.every((m) => m.calls.length === 1 && m.calls[0]?.type === "ack")).toBe(true);
  });

  test("first call wins: handlers cannot double-ack or ack-then-retry", async () => {
    const results: Array<boolean> = [];
    const a = message("m1", { id: "a", qty: 1 });
    const b = message("m2", { id: "b", qty: 1 });
    await run(
      Queue.consumer({
        schema: Order,
        handler: (body, msg) =>
          Effect.gen(function* () {
            if (body.id === "a") {
              results.push(yield* msg.ack, yield* msg.ack, yield* msg.retry({ delaySeconds: 5 }));
              expect(msg.settlement()).toBe("ack");
              return yield* Effect.fail(new Transient());
            }
            results.push(yield* msg.retry({ delaySeconds: 7 }));
          }),
      })(batchOf(a, b)),
    );
    expect(results).toEqual([true, false, false, true]);
    expect(a.calls).toEqual([{ type: "ack" }]);
    expect(b.calls).toEqual([{ type: "retry", options: { delaySeconds: 7 } }]);
  });

  test("Worker.make({ queue }) runs the consumer as a \"queue\" invocation with env-resolved DLQ", async () => {
    const kinds: Array<string> = [];
    const dlq = producer();
    const logs: Array<unknown> = [];
    const app = Worker.make({
      logger: Logger.make((o) => void logs.push(o.message)),
      queue: Queue.consumer({
        schema: Order,
        onPoison: { deadLetter: "DLQ" },
        handler: () => Effect.map(Effect.service(Invocation), (inv) => void kinds.push(inv.kind)),
      }),
    });
    const good = message("m1", { id: "a", qty: 1 });
    const bad = message("m2", "garbage");
    await app.queue!(batchOf(good, bad), { DLQ: dlq }, { waitUntil: () => {} });
    expect(kinds).toEqual(["queue"]);
    expect(good.calls).toEqual([{ type: "ack" }]);
    expect(bad.calls).toEqual([{ type: "ack" }]);
    expect(dlq.sent).toEqual(["garbage"]);
    expect(logs.length).toBe(1);
  });
});

// -----------------------------------------------------------------------------
// Queue.batchConsumer
// -----------------------------------------------------------------------------

describe("Queue.batchConsumer", () => {
  test("handler sees decoded messages only; unsettled ones are acked on success", async () => {
    const good1 = message("m1", { id: "a", qty: 1 });
    const bad = message("m2", { qty: "x" });
    const good2 = message("m3", { id: "c", qty: 3 });
    let seen: Array<unknown> = [];
    await run(
      Queue.batchConsumer({
        schema: Order,
        handler: (messages, batch) =>
          Effect.gen(function* () {
            expect(batch.queue).toBe("orders");
            seen = messages.map((m) => m.body);
            yield* messages[1]!.retry({ delaySeconds: 30 });
          }),
      })(batchOf(good1, bad, good2)),
    );
    expect(seen).toEqual([{ id: "a", qty: 1 }, { id: "c", qty: 3 }]);
    expect(good1.calls).toEqual([{ type: "ack" }]);
    expect(bad.calls).toEqual([{ type: "ack" }]);
    expect(good2.calls).toEqual([{ type: "retry", options: { delaySeconds: 30 } }]);
  });

  test("failure retries each unsettled message with its own attempts-based delay", async () => {
    const m1 = message("m1", { id: "a", qty: 1 }, 1);
    const m2 = message("m2", { id: "b", qty: 1 }, 3);
    const m3 = message("m3", { id: "c", qty: 1 }, 1);
    await run(
      Queue.batchConsumer({
        schema: Order,
        retry: { delay: Schedule.exponential("10 seconds") },
        handler: (messages) => Effect.andThen(messages[2]!.ack, Effect.fail(new Transient())),
      })(batchOf(m1, m2, m3)),
    );
    expect(m1.calls).toEqual([{ type: "retry", options: { delaySeconds: 10 } }]);
    expect(m2.calls).toEqual([{ type: "retry", options: { delaySeconds: 40 } }]);
    expect(m3.calls).toEqual([{ type: "ack" }]);
  });
});

// -----------------------------------------------------------------------------
// Queue.sendBatch
// -----------------------------------------------------------------------------

describe("Queue.sendBatch", () => {
  test("chunks by message count (≤ 100 per call)", async () => {
    const q = producer();
    const result = await run(Queue.sendBatch(q, Array.from({ length: 250 }, (_, i) => ({ i })), { delaySeconds: 5 }));
    expect(result).toEqual({ messages: 250, batches: 3 });
    expect(q.batches.map((b) => b.length)).toEqual([100, 100, 50]);
    expect(q.batchOptions).toEqual([{ delaySeconds: 5 }, { delaySeconds: 5 }, { delaySeconds: 5 }]);
    expect(q.batches[2]![49]).toEqual({ body: { i: 249 } });
  });

  test("chunks by JSON-encoded bytes (≤ 256 KB per call), counting UTF-8 bytes", async () => {
    const q = producer();
    const big = "x".repeat(99_998); // JSON: 100 000 bytes
    const result = await run(Queue.sendBatch(q, [big, big, big, big, big]));
    expect(result).toEqual({ messages: 5, batches: 3 });
    expect(q.batches.map((b) => b.length)).toEqual([2, 2, 1]);

    const small = producer();
    const emoji = "😀".repeat(10); // 40 UTF-8 bytes + 2 quotes
    await run(Queue.sendBatch(small, [emoji, emoji, emoji], { maxBytes: 90, contentType: "json" }));
    expect(small.batches.map((b) => b.length)).toEqual([2, 1]);
    expect(small.batches[0]![0]).toEqual({ body: emoji, contentType: "json" });
  });

  test("Schema-encodes bodies before measuring and sending", async () => {
    const q = producer();
    const Event = Schema.Struct({ at: Schema.DateFromString, n: Schema.Number });
    await run(Queue.sendBatch(q, [{ at: new Date("2026-01-02T03:04:05.000Z"), n: 1 }], { schema: Event }));
    expect(q.batches[0]).toEqual([{ body: { at: "2026-01-02T03:04:05.000Z", n: 1 } }]);
  });

  test("oversized messages and producer failures are typed QueueSendErrors (with sent count)", async () => {
    const q = producer();
    const tooBig = await run(Effect.flip(Queue.sendBatch(q, ["ok", "y".repeat(130_000)])));
    expect(tooBig).toBeInstanceOf(QueueSendError);
    expect((tooBig as QueueSendError).sent).toBe(0);
    expect(q.batches).toEqual([]);

    const failing = producer({ failBatchAt: 1 });
    const err = await run(Effect.flip(Queue.sendBatch(failing, Array.from({ length: 150 }, (_, i) => i))));
    expect(err).toBeInstanceOf(QueueSendError);
    expect((err as QueueSendError).sent).toBe(100);
    expect(failing.batches.length).toBe(1);
  });
});
