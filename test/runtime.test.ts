// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { Config, Context, Effect, Exit, Layer, Option, Redacted, Schema, Scope } from "effect";
import { WorkerEntrypoint } from "#cloudflare-workers";
import {
  Budget,
  BudgetExceeded,
  Colo,
  CrossRequestIoError,
  EnvValidationError,
  Invocation,
  IsolateLayerAsyncError,
  MemoryBudget,
  RpcDefect,
  RpcExit,
  ServerTiming,
  WaitUntil,
  Worker,
  type WorkersLogRecord,
} from "../src/index.ts";
import { TestExecutionContext, WorkerTest } from "../src/testing.ts";

class Greeter extends Context.Service<Greeter, { readonly greet: (name: string) => string }>()("test/Greeter") {}
class Counter extends Context.Service<Counter, { n: number }>()("test/Counter") {}

interface TestEnv {
  readonly ADMIN_TOKEN: string;
  readonly PORT: string;
  readonly KV: { get(key: string): string };
  readonly FN: (x: number) => number;
}
const Env = Worker.env<TestEnv>({ ADMIN_TOKEN: Schema.String, PORT: Schema.FiniteFromString });
const env: TestEnv = { ADMIN_TOKEN: "s3cr3t-value", PORT: "8080", KV: { get: (k) => `v:${k}` }, FN: (x) => x * 2 };

let logs: unknown[] = [];
const originalLog = console.log;
const originalError = console.error;
beforeEach(() => {
  logs = [];
  console.log = (...args: unknown[]) => logs.push(args[0]);
  console.error = (...args: unknown[]) => logs.push(args[0]);
});
afterEach(() => {
  console.log = originalLog;
  console.error = originalError;
});

const text = (body: string) => Effect.succeed(new Response(body));

describe("isolate scope", () => {
  test("is built synchronously once, at Worker.make, and shared by every invocation", async () => {
    let builds = 0;
    const app = Worker.make({
      isolate: Layer.mergeAll(
        Layer.sync(Greeter, () => {
          builds++;
          return { greet: (name) => `hi ${name}` };
        }),
        Layer.sync(Counter, () => ({ n: 0 })),
      ),
      fetch: () =>
        Effect.gen(function* () {
          const counter = yield* Counter;
          counter.n++;
          return new Response(`${(yield* Greeter).greet("ada")} ${counter.n}`);
        }),
    });
    expect(builds).toBe(1);
    const w = WorkerTest.make(app);
    expect(await (await w.fetch("https://w.test/")).text()).toBe("hi ada 1");
    expect(await (await w.fetch("https://w.test/")).text()).toBe("hi ada 2");
    expect(builds).toBe(1);
  });

  test("an isolate layer that suspends throws IsolateLayerAsyncError naming the operation", () => {
    const Async = Layer.effect(Greeter)(
      Effect.promise(() => Promise.resolve({ greet: (n: string) => n })).pipe(Effect.withSpan("connect-to-db")),
    );
    let error: unknown;
    try {
      Worker.make({ name: "api", isolate: Async });
    } catch (e) {
      error = e;
    }
    expect(error).toBeInstanceOf(IsolateLayerAsyncError);
    expect(error).toMatchObject({ layer: "api", operation: "connect-to-db" });
    expect((error as Error).message).toContain("suspended on asynchronous work");
  });

  test("an isolate layer failure is thrown at module load", () => {
    class Boom extends Schema.TaggedError<Boom>()("Boom", {}) {}
    expect(() => Worker.make({ isolate: Layer.effect(Greeter)(Effect.fail(new Boom())) })).toThrow();
  });

  test("request-scoped layers cannot be isolate layers (compile-time)", () => {
    const RequestScoped = Layer.effect(Greeter)(Effect.map(Effect.service(Invocation), (inv) => ({ greet: () => String(inv.id) })));
    // @ts-expect-error Layer<Greeter, never, Invocation> is not Layer<Greeter, never, never>
    const make = () => Worker.make({ isolate: RequestScoped });
    expect(make).toBeDefined();
  });

  test("handlers may only require isolate or invocation services (compile-time)", () => {
    const make = () =>
      // @ts-expect-error Greeter is not provided by any isolate layer
      Worker.make({
        fetch: () => Effect.map(Effect.service(Greeter), () => new Response("x")),
      });
    expect(make).toBeDefined();
  });
});

describe("Env", () => {
  test("validates vars once per isolate and exposes bindings + ConfigProvider", async () => {
    const app = Worker.make({
      env: Env,
      fetch: () =>
        Effect.gen(function* () {
          const { KV, FN } = yield* Env;
          const token = yield* Config.Redacted("ADMIN_TOKEN");
          const port = yield* Config.Number("PORT");
          return new Response(`${KV.get("a")} ${FN(21)} ${Redacted.value(token).length} ${port}`);
        }),
    });
    const w = WorkerTest.make(app, { env: { ADMIN_TOKEN: env.ADMIN_TOKEN, PORT: env.PORT }, bindings: { KV: env.KV, FN: env.FN } });
    expect(await (await w.fetch("https://w.test/")).text()).toBe("v:a 42 12 8080");
  });

  test("validation failure names keys, never values", async () => {
    const app = Worker.make({ env: Env, fetch: () => text("unreachable") });
    const bad = { ...env, PORT: "not-a-number-s3cr3t", ADMIN_TOKEN: undefined };
    const res = await app.fetch(new Request("https://w.test/"), bad, new TestExecutionContext());
    expect(res.status).toBe(500);
    const record = logs.find((l) => (l as WorkersLogRecord).message === "Unhandled fetch failure") as WorkersLogRecord;
    expect(record.cause).toContain("missing: ADMIN_TOKEN");
    expect(record.cause).toContain("invalid: PORT");
    expect(record.cause).not.toContain("s3cr3t");
    expect(new EnvValidationError({ missing: ["A"], invalid: [] }).message).toBe("Worker env failed validation (missing: A)");
  });

  test("a binding leaked across invocations throws CrossRequestIoError (property, method, callable)", async () => {
    let leakedKv: TestEnv["KV"] | undefined;
    let leakedFn: TestEnv["FN"] | undefined;
    const errors: unknown[] = [];
    const app = Worker.make({
      env: Env,
      logger: false,
      fetch: (request) =>
        Effect.gen(function* () {
          const e = yield* Env;
          const path = new URL(request.url).pathname;
          if (path === "/leak") {
            leakedKv = e.KV;
            leakedFn = e.FN;
            return new Response(e.KV.get("own")); // same invocation: fine
          }
          for (const use of [() => leakedKv!.get("x"), () => leakedFn!(1), () => (leakedKv as any).get]) {
            try {
              use();
            } catch (err) {
              errors.push(err);
            }
          }
          return new Response("used");
        }),
    });
    const w = WorkerTest.make(app, { env: { ADMIN_TOKEN: "t", PORT: "1" }, bindings: { KV: env.KV, FN: env.FN } });
    expect(await (await w.fetch("https://w.test/leak")).text()).toBe("v:own");
    await w.fetch("https://w.test/use");
    expect(errors).toHaveLength(3);
    for (const err of errors) expect(err).toBeInstanceOf(CrossRequestIoError);
    const first = errors[0] as CrossRequestIoError;
    expect(first.binding).toBe("KV");
    expect(first.usedIn).toBe(first.builtFor + 1);
    expect(first.message).toContain(`invocation #${first.builtFor}`);
  });

  test("background work forked by the same invocation keeps using its bindings", async () => {
    const seen: string[] = [];
    const app = Worker.make({
      env: Env,
      fetch: () =>
        Effect.gen(function* () {
          const { KV } = yield* Env;
          yield* WaitUntil.fork(Effect.sync(() => seen.push(KV.get("bg"))));
          return new Response("ok");
        }),
    });
    const w = WorkerTest.make(app, { env: { ADMIN_TOKEN: "t", PORT: "1" }, bindings: { KV: env.KV, FN: env.FN } });
    await w.fetch("https://w.test/");
    await w.drainWaitUntil();
    expect(seen).toEqual(["v:bg"]);
  });
});

describe("invocation services", () => {
  test("Invocation ids increase; kind, ray, colo and startedAt come from the invocation", async () => {
    const infos: Array<{ id: number; kind: string; ray?: string; colo: string; startedAt: number }> = [];
    const app = Worker.make({
      fetch: () =>
        Effect.gen(function* () {
          const inv = yield* Invocation;
          const colo = yield* Colo;
          infos.push({
            id: inv.id,
            kind: inv.kind,
            ...(inv.ray !== undefined ? { ray: inv.ray } : {}),
            colo: colo._tag === "Some" ? colo.value : "none",
            startedAt: inv.startedAt,
          });
          return new Response("ok");
        }),
    });
    const w = WorkerTest.make(app, { now: 1_000 });
    await w.fetch("https://w.test/", { headers: { "cf-ray": "8abc-NRT" }, cf: { colo: "NRT" } });
    await w.adjust("5 seconds");
    await w.fetch("https://w.test/");
    expect(infos[0]).toMatchObject({ kind: "fetch", ray: "8abc-NRT", colo: "NRT", startedAt: 1_000 });
    expect(infos[1]).toMatchObject({ kind: "fetch", colo: "none", startedAt: 6_000 });
    expect(infos[1]!.id).toBe(infos[0]!.id + 1);
  });

  test("WaitUntil: drained after the response, timeout-bounded, failures isolated and logged", async () => {
    const events: string[] = [];
    const app = Worker.make({
      waitUntilTimeout: "10 seconds",
      fetch: () =>
        Effect.gen(function* () {
          yield* WaitUntil.fork(Effect.sync(() => events.push("quick")));
          yield* WaitUntil.fork(Effect.die(new Error("bg defect")));
          yield* WaitUntil.fork(
            Effect.never.pipe(Effect.onInterrupt(() => Effect.sync(() => events.push("slow interrupted")))),
          );
          return new Response("ok");
        }),
    });
    const w = WorkerTest.make(app);
    const res = await w.fetch("https://w.test/");
    expect(res.status).toBe(200);
    expect(events).toEqual(["quick"]);
    await w.adjust("10 seconds");
    await w.drainWaitUntil();
    expect(events).toEqual(["quick", "slow interrupted"]);
    const failures = logs.filter((l) => (l as WorkersLogRecord).message === "waitUntil task failed") as WorkersLogRecord[];
    expect(failures).toHaveLength(2); // the defect and the timeout
    expect(failures.some((f) => f.cause?.includes("bg defect"))).toBe(true);
    expect(failures[0]!.invocation?.kind).toBe("fetch");
  });

  test("Budget: subrequest limit and wall-clock deadline", async () => {
    let outcome: unknown;
    const app = Worker.make({
      subrequests: 2,
      wallClock: "1 second",
      fetch: () =>
        Effect.gen(function* () {
          const budget = yield* Budget;
          yield* budget.subrequest();
          yield* budget.subrequest();
          const over = yield* Effect.flip(budget.subrequest());
          const left = yield* budget.remainingMillis;
          outcome = { over, used: budget.used(), left, deadline: budget.deadline };
          return new Response("ok");
        }),
    });
    await WorkerTest.make(app, { now: 0 }).fetch("https://w.test/");
    expect(outcome).toMatchObject({ used: 2, left: { _tag: "Some", value: 1000 }, deadline: { _tag: "Some", value: 1000 } });
    expect((outcome as { over: unknown }).over).toBeInstanceOf(BudgetExceeded);

    let late: unknown;
    const slow = Worker.make({
      wallClock: "1 second",
      fetch: () =>
        Effect.gen(function* () {
          yield* Effect.sleep("2 seconds");
          late = yield* Effect.flip((yield* Budget).checkDeadline);
          return new Response("late");
        }),
    });
    const w = WorkerTest.make(slow);
    const pending = w.fetch("https://w.test/");
    await w.adjust("2 seconds");
    await pending;
    expect(late).toMatchObject({ resource: "wall-clock", limit: 1000 });
  });

  test("MemoryBudget.tryAdmit never queues, releases with the scope, and has a time-boxed backstop", async () => {
    const results: unknown[] = [];
    let leakedScope: Scope.Closeable | undefined;
    const app = Worker.make({
      memory: { totalBytes: 100, maxHold: "1 minute" },
      fetch: (request) =>
        Effect.gen(function* () {
          const budget = yield* MemoryBudget;
          const path = new URL(request.url).pathname;
          if (path === "/hold") {
            leakedScope = yield* Scope.make();
            results.push(yield* Effect.provideService(budget.tryAdmit(70), Scope.Scope, leakedScope));
          } else {
            results.push(yield* Effect.scoped(budget.tryAdmit(50)));
            results.push(yield* Effect.scoped(budget.tryAdmit(30)));
            results.push(budget.stats());
          }
          return new Response("ok");
        }),
    });
    const w = WorkerTest.make(app);
    await w.fetch("https://w.test/hold"); // 70 held, scope never closed
    await w.fetch("https://w.test/try"); // 50 rejected immediately, 30 admitted (and released)
    expect(results.slice(0, 3)).toEqual([true, false, true]);
    expect(results[3]).toMatchObject({ inFlightBytes: 70, rejected: 1, admitted: 2 });
    await w.adjust("1 minute");
    await w.fetch("https://w.test/try"); // backstop released the leaked 70
    expect(results.slice(4, 6)).toEqual([true, true]);
    expect(results[6]).toMatchObject({ inFlightBytes: 0, backstopReleases: 1 });
    expect(leakedScope).toBeDefined();
  });

  test("L1 cache reservations shrink what tryAdmit can hand out", async () => {
    const budget = MemoryBudget.make({ totalBytes: 100 });
    budget.caches.create("l1", { maxBytes: 60, sizeOf: () => 1 });
    expect(await Effect.runPromise(Effect.scoped(budget.tryAdmit(50)))).toBe(false);
    expect(await Effect.runPromise(Effect.scoped(budget.tryAdmit(40)))).toBe(true);
  });
});

describe("WorkersLogger", () => {
  test("emits JSON objects with invocation id, kind, cf-ray, colo and annotations", async () => {
    const app = Worker.make({
      fetch: () => Effect.as(Effect.annotateLogs(Effect.logInfo("hello"), { user: "ada" }), new Response("ok")),
    });
    await WorkerTest.make(app).fetch("https://w.test/", { headers: { "cf-ray": "ray-1" }, cf: { colo: "SJC" } });
    const record = logs.find((l) => (l as WorkersLogRecord).message === "hello") as WorkersLogRecord;
    expect(record).toMatchObject({
      level: "INFO",
      message: "hello",
      invocation: { kind: "fetch" },
      ray: "ray-1",
      colo: "SJC",
      annotations: { user: "ada" },
    });
    expect(typeof record.invocation?.id).toBe("number");
  });
});

describe("other handlers", () => {
  test("queue, scheduled, email and tail run as their own invocation kinds; failures rethrow", async () => {
    const kinds: string[] = [];
    const record = Effect.flatMap(Effect.service(Invocation), (inv) => Effect.sync(() => kinds.push(inv.kind)));
    const app = Worker.make({
      queue: () => record,
      scheduled: (controller) => controller.cron === "fail" ? Effect.die(new Error("cron failed")) : record,
      email: () => record,
      tail: () => record,
      logger: false,
    });
    const w = WorkerTest.make(app);
    await w.queue({ messages: [] });
    await w.scheduled();
    await w.email({});
    await w.tail([]);
    expect(kinds).toEqual(["queue", "cron", "email", "tail"]);
    await expect(w.scheduled({ cron: "fail" })).rejects.toThrow("cron failed");
    expect((await w.fetch("https://w.test/")).status).toBe(404); // no fetch handler
  });

  test("app.Cached extends WorkerEntrypoint and rejects unknown routes and methods", async () => {
    const app = Worker.make({});
    expect(Object.keys(app)).toEqual(["fetch"]); // Cached and runtime are non-enumerable
    const cached = new app.Cached(new TestExecutionContext(), {});
    expect(cached).toBeInstanceOf(WorkerEntrypoint);
    expect((await cached.fetch(new Request("https://c/c/v1/nope/k"))).status).toBe(404);
    expect((await cached.fetch(new Request("https://c/c/v1/nope/k", { method: "POST" }))).status).toBe(405);
  });

  test("Worker.make({ cached }) serves custom Cached routes with stamped Env and JSG-style this-binding", async () => {
    const TestEnv = Worker.env<{
      readonly BUCKET: { get(key: string): Promise<string> };
      readonly FROZEN: { readonly fn: () => string };
    }>();
    class FakeHostBucket {
      #secret = "r2-ok";
      async get(key: string): Promise<string> {
        return `${this.#secret}:${key}`;
      }
    }
    const frozenTarget = {};
    Object.defineProperty(frozenTarget, "fn", { value: () => "frozen-ok", configurable: false, writable: false });
    const rawEnv: Record<string, unknown> = { BUCKET: new FakeHostBucket() };
    Object.defineProperty(rawEnv, "FROZEN", { value: frozenTarget, configurable: false, writable: false });

    const app = Worker.make({
      env: TestEnv,
      cached: (req) =>
        Effect.gen(function* () {
          const env = yield* TestEnv;
          const got = yield* Effect.promise(() => env.BUCKET.get(new URL(req.url).pathname));
          return new Response(`${got}|${env.FROZEN.fn()}`);
        }),
    });
    const cached = new app.Cached(new TestExecutionContext(), rawEnv);
    const res = await cached.fetch(new Request("https://c/c/v2/manifest"));
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("r2-ok:/c/v2/manifest|frozen-ok");
  });

  test("WorkerApp handlers work when ctx is omitted (direct 2-arg fetch/scheduled calls)", async () => {
    const TestEnv = Worker.env<{ readonly TAG: string }>();
    const app = Worker.make({
      env: TestEnv,
      fetch: () => Effect.map(TestEnv, (e) => new Response(e.TAG)),
      passThroughOnException: false,
    });
    const res = await app.fetch(new Request("https://x.test/"), { TAG: "ok-no-ctx" });
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("ok-no-ctx");
  });
});

describe("RpcExit", () => {
  const Event = Schema.Struct({ at: Schema.DateTimeUtcFromMillis });
  class Nope extends Schema.TaggedError<Nope>()("Nope", { reason: Schema.String }) {}

  test("round-trips successes and typed failures through their Schemas", async () => {
    const value = { at: (await import("effect")).DateTime.makeUnsafe(1_700_000_000_000) };
    const ok = await Effect.runPromise(RpcExit.run(Effect.succeed(value), { success: Event }));
    expect(ok).toEqual({ _tag: "Success", value: { at: 1_700_000_000_000 } });
    expect(structuredClone(ok)).toEqual(ok);
    const back = await Effect.runPromise(RpcExit.toEffect(ok, { success: Event }));
    expect(back).toEqual(value);

    const failed = await Effect.runPromise(RpcExit.run(Effect.fail(new Nope({ reason: "x" })), { error: Nope }));
    expect(failed).toEqual({ _tag: "Failure", error: { _tag: "Nope", reason: "x" } });
    const exit = await Effect.runPromise(Effect.exit(RpcExit.toEffect(failed, { error: Nope })));
    expect(Exit.isFailure(exit) && exit.cause.reasons[0]?._tag === "Fail" && exit.cause.reasons[0].error).toBeInstanceOf(Nope);
  });

  test("defects and interruptions carry a message only; bad envelopes become RpcDefect", async () => {
    const died = await Effect.runPromise(RpcExit.run(Effect.die(new TypeError("bad input"))));
    expect(died).toEqual({ _tag: "Defect", message: "TypeError: bad input" });
    expect(await Effect.runPromise(RpcExit.run(Effect.interrupt))).toEqual({ _tag: "Defect", message: "Interrupted" });
    const e1 = await Effect.runPromise(Effect.flip(RpcExit.toEffect(died)));
    expect(e1).toBeInstanceOf(RpcDefect);
    const e2 = await Effect.runPromise(Effect.flip(RpcExit.toEffect({ nope: true })));
    expect(e2).toMatchObject({ message: "RpcExit: malformed envelope" });
    const e3 = await Effect.runPromise(Effect.flip(RpcExit.toEffect({ _tag: "Success", value: "x" }, { success: Event })));
    expect(e3).toMatchObject({ message: "RpcExit: failed to decode success" });
  });
});

describe("Entrypoint.runFetch & ServerTiming.timed", () => {
  test("worker.Entrypoint.runFetch provides fetch invocation metadata (ray, colo, stamped env) and ServerTiming.timed measures elapsed ms", async () => {
    interface MyEnv {
      readonly LABEL: string;
    }
    const MyEnv = Worker.env<MyEnv>();
    const app = Worker.make({
      name: "entrypoint-runfetch-test",
      env: MyEnv,
      fetch: () => Effect.succeed(new Response("default")),
    });

    class Internal extends app.Entrypoint {
      override fetch(request: Request): Promise<Response> {
        return this.runFetch(
          request,
          Effect.gen(function* () {
            const env = yield* MyEnv;
            const inv = yield* Invocation;
            const colo = yield* Colo;
            const [val, dur] = yield* ServerTiming.timed(Effect.succeed(`${env.LABEL}:${inv.kind}:${inv.ray}:${Option.getOrElse(colo, () => "none")}`));
            const headers = new Headers({ "content-type": "text/plain" });
            ServerTiming.append(headers, [{ name: "work", dur, desc: "ok" }]);
            return new Response(val, { headers });
          }),
        );
      }
    }

    const req = new Request("https://internal.test/check", { headers: { "cf-ray": "ray-123" } });
    (req as { cf?: { colo?: string } }).cf = { colo: "IAD" };
    const ep = new Internal({ waitUntil() {}, props: { key: "mcb1_test" } }, { LABEL: "v1" });
    const res = await ep.fetch(req);
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("v1:fetch:ray-123:IAD");
    expect(res.headers.get("server-timing")).toMatch(/^work;dur=[\d.]+;desc="ok"$/);
  });
});
