// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Clock, Context, Effect, Layer, Schema } from "effect";
import { TestClock } from "effect/testing";
import { Invocation, RpcDefect } from "../src/index.ts";
import {
  Entrypoint,
  EntrypointProps,
  Rpc,
  Step,
  StepError,
  Workflow,
  type WorkflowStepConfigLike,
  type WorkflowStepLike,
} from "../src/entrypoint.ts";
import { ExtraContext } from "../src/runtime/engine.ts";

// -----------------------------------------------------------------------------
// Fakes
// -----------------------------------------------------------------------------

/** Clock-only context from a TestClock (time starts at 0 and never moves on its own). */
const testClock = Effect.runSync(Effect.scoped(TestClock.make()));
const testContext = Context.make(Clock.Clock, testClock) as Context.Context<never>;

const ctxWith = (props?: unknown) => ({
  waitUntil: (_: Promise<unknown>) => {},
  ...(props === undefined ? {} : { props }),
  [ExtraContext]: testContext,
});

const run = <A, E>(effect: Effect.Effect<A, E>): Promise<A> => Effect.runPromise(effect);

// -----------------------------------------------------------------------------
// Entrypoint.make + Rpc.stub
// -----------------------------------------------------------------------------

const AccountId = Schema.String.pipe(Schema.brand("AccountId"));
type AccountId = typeof AccountId.Type;
const Balance = Schema.Struct({ tenant: Schema.String, amount: Schema.Number, asOf: Schema.Date });

class NotFound extends Schema.TaggedError<NotFound>()("NotFound", { id: Schema.String }) {}

const Props = Entrypoint.props(Schema.Struct({ tenant: Schema.String }));

const AccountsApi = Rpc.define({
  balance: { payload: AccountId, success: Balance, error: NotFound },
  boom: {},
});

class Accounts extends Entrypoint.make({
  props: Props,
  rpc: {
    ...Rpc.implement(AccountsApi, {
      balance: (id) =>
        Effect.gen(function* () {
          const { tenant } = yield* Props;
          if (id === "missing") return yield* new NotFound({ id });
          return { tenant, amount: 100, asOf: new Date("2026-01-01T00:00:00.000Z") };
        }),
      boom: () => Effect.die(new Error("kaboom")),
    }),
    whoami: Rpc.method({
      success: Schema.Struct({ id: Schema.Number, kind: Schema.String, startedAt: Schema.Number }),
      handler: () =>
        Effect.map(Effect.service(Invocation), (inv) => ({ id: inv.id, kind: inv.kind, startedAt: inv.startedAt })),
    }),
  },
  fetch: (request) =>
    Effect.map(Effect.service(EntrypointProps), (props) =>
      new Response(`${new URL(request.url).pathname} for ${(props as { tenant: string }).tenant}`)),
}) {}

describe("Entrypoint.make + Rpc.stub", () => {
  test("success: props decoded from ctx.props, Schema-encoded RpcExit, decoded by the stub", async () => {
    const instance = new Accounts(ctxWith({ tenant: "acme" }), {});
    const envelope = await instance.balance("a1" as AccountId);
    expect(envelope).toEqual({
      _tag: "Success",
      value: { tenant: "acme", amount: 100, asOf: new Date("2026-01-01T00:00:00.000Z") },
    });

    const client = Rpc.stub(instance, Accounts);
    const balance = await run(client.balance("a1" as AccountId));
    expect(balance.tenant).toBe("acme");
    expect(balance.asOf).toBeInstanceOf(Date);
    expect(balance.asOf.toISOString()).toBe("2026-01-01T00:00:00.000Z");
  });

  test("typed failure crosses as the tagged error; defects become RpcDefect", async () => {
    const client = Rpc.stub(new Accounts(ctxWith({ tenant: "acme" }), {}), AccountsApi);
    const error = await run(Effect.flip(client.balance("missing" as AccountId)));
    expect(error).toBeInstanceOf(NotFound);
    expect(error._tag).toBe("NotFound");
    expect((error as NotFound).id).toBe("missing");

    const defect = await run(Effect.flip(client.boom()));
    expect(defect).toBeInstanceOf(RpcDefect);
    expect(defect.message).toContain("kaboom");
  });

  test("invalid ctx.props or payload is a defect envelope, never a handler call", async () => {
    const badProps = Rpc.stub(new Accounts(ctxWith({ tenant: 1 }), {}), Accounts);
    const defect = await run(Effect.flip(badProps.balance("a1" as AccountId)));
    expect(defect).toBeInstanceOf(RpcDefect);
    expect(defect.message).toBe("Entrypoint: invalid ctx.props");

    const instance = new Accounts(ctxWith({ tenant: "acme" }), {});
    expect(await instance.balance(42 as never)).toEqual({
      _tag: "Defect",
      message: "Entrypoint: invalid payload for \"balance\"",
    });
  });

  test("each call is a fresh \"rpc\" invocation (TestClock time)", async () => {
    const client = Rpc.stub(new Accounts(ctxWith({ tenant: "acme" }), {}), Accounts);
    const first = await run(client.whoami());
    const second = await run(client.whoami());
    expect(first.kind).toBe("rpc");
    expect(first.startedAt).toBe(0);
    expect(second.id).toBeGreaterThan(first.id);
  });

  test("Rpc.method infers types; transport failures and missing methods are RpcDefect", async () => {
    const spec = {
      double: Rpc.method({ payload: Schema.Number, success: Schema.Number, handler: (n) => Effect.succeed(n * 2) }),
    };
    class Doubler extends Entrypoint.make({ rpc: spec }) {}
    const ok = Rpc.stub(new Doubler(ctxWith(), {}), spec);
    expect(await run(ok.double(21))).toBe(42);

    const rejecting = Rpc.stub({ double: () => Promise.reject(new Error("binding gone")) }, spec);
    const e1 = await run(Effect.flip(rejecting.double(1)));
    expect(e1).toBeInstanceOf(RpcDefect);
    expect(e1.message).toContain("binding gone");

    const missing = Rpc.stub({}, spec);
    const e2 = await run(Effect.flip(missing.double(1)));
    expect(e2.message).toContain("not found");

    const malformed = Rpc.stub({ double: () => "nope" }, spec);
    const e3 = await run(Effect.flip(malformed.double(1)));
    expect(e3.message).toBe("RpcExit: malformed envelope");
  });

  test("fetch runs with EntrypointProps; reserved names are rejected", async () => {
    const instance = new Accounts(ctxWith({ tenant: "acme" }), {});
    const response = await instance.fetch(new Request("https://svc.internal/hello"));
    expect(await response.text()).toBe("/hello for acme");

    expect(() =>
      Entrypoint.make({ rpc: { fetch: Rpc.method({ handler: () => Effect.void }) } })
    ).toThrow(TypeError);
  });

  test("Entrypoint.cached returns Worker.make(...).Cached", async () => {
    const Cached = Entrypoint.cached({});
    const response = await new Cached(ctxWith(), {}).fetch(new Request("https://cache.internal/c/v1/none/key"));
    expect(response.status).toBe(404);
  });

  test("Entrypoint.make supports an isolate layer and a plain Schema for props", async () => {
    class Prefix extends Context.Service<Prefix, { readonly value: string }>()("Prefix") {}
    class Tagged extends Entrypoint.make({
      isolate: Layer.succeed(Prefix, { value: "v1:" }),
      props: Schema.Struct({ org: Schema.String }),
      rpc: {
        label: Rpc.method({
          payload: Schema.String,
          success: Schema.String,
          handler: (name) =>
            Effect.gen(function* () {
              const prefix = yield* Effect.service(Prefix);
              const rawProps = (yield* Effect.service(EntrypointProps)) as { readonly org: string };
              return `${prefix.value}${rawProps.org}/${name}`;
            }),
        }),
      },
    }) {}
    const client = Rpc.stub(new Tagged(ctxWith({ org: "mirai" }), {}), Tagged);
    expect(await run(client.label("edge"))).toBe("v1:mirai/edge");
  });
});

// -----------------------------------------------------------------------------
// Workflow.make
// -----------------------------------------------------------------------------

interface FakeStep extends WorkflowStepLike {
  readonly log: Array<string>;
  readonly store: Map<string, string>;
}

/**
 * A recording / replaying platform `step`: `do` results are persisted as JSON text (as the
 * platform persists them) and replayed without calling the callback; failed callbacks are
 * retried up to `retries.limit` times.
 */
const fakeStep = (store: Map<string, string>, events: Record<string, unknown> = {}): FakeStep => {
  const log: Array<string> = [];
  return {
    log,
    store,
    async do(name, ...args) {
      const [config, callback] = args.length === 1 ? [undefined, args[0]] : args as [WorkflowStepConfigLike, () => Promise<unknown>];
      const stored = store.get(name);
      if (stored !== undefined) {
        log.push(`replay:${name}`);
        return JSON.parse(stored);
      }
      let lastError: unknown;
      for (let attempt = 0; attempt <= (config?.retries?.limit ?? 0); attempt++) {
        log.push(`do:${name}#${attempt}`);
        try {
          const value = await callback();
          store.set(name, JSON.stringify(value));
          return JSON.parse(JSON.stringify(value));
        } catch (error) {
          lastError = error;
        }
      }
      throw lastError;
    },
    async sleep(name, duration) {
      log.push(`sleep:${name}:${duration}`);
    },
    async sleepUntil(name, timestamp) {
      log.push(`sleepUntil:${name}:${new Date(timestamp).toISOString()}`);
    },
    async waitForEvent(name, options) {
      log.push(`wait:${name}:${options.type}:${options.timeout ?? "-"}`);
      if (!(options.type in events)) throw new Error("waitForEvent timed out");
      return { payload: events[options.type], timestamp: new Date(0), type: options.type };
    },
  };
};

const OrderId = Schema.String.pipe(Schema.brand("OrderId"));
const Approval = Schema.Struct({ by: Schema.String, at: Schema.Date });

class PaymentDeclined extends Schema.TaggedError<PaymentDeclined>()("PaymentDeclined", {}) {}

let charges = 0;
let attempts = 0;

class Pipeline extends Workflow.make({
  params: Schema.Struct({ order: OrderId, placedAt: Schema.Date, decline: Schema.Boolean }),
  result: Schema.Struct({ order: OrderId, chargedAt: Schema.Date, approvedBy: Schema.String }),
  run: (event, step) =>
    Effect.gen(function* () {
      expect(event.payload.placedAt).toBeInstanceOf(Date);
      const chargedAt = yield* step.do(
        "charge",
        { schema: Schema.Date, retries: { limit: 2, delay: "1 second" } },
        Effect.suspend(() => {
          attempts++;
          if (event.payload.decline) return Effect.fail(new PaymentDeclined());
          charges++;
          return Effect.succeed(new Date(event.payload.placedAt.getTime() + 60_000));
        }),
      );
      const order = yield* Step.do("normalize", { schema: OrderId }, Effect.succeed(event.payload.order));
      yield* Step.sleep("cool-off", "1 minute");
      yield* Step.sleepUntil("until", chargedAt);
      const approval = yield* Step.waitForEvent("approval", { type: "approved", schema: Approval, timeout: "1 hour" });
      expect(approval.payload.at).toBeInstanceOf(Date);
      return { order, chargedAt, approvedBy: approval.payload.by };
    }),
}) {}

const eventOf = (payload: unknown) => ({ payload, timestamp: new Date(0), instanceId: "wf-1" });

describe("Workflow.make + Step", () => {
  test("Step.do encodes results with the Schema (JSON) and decodes them on replay", async () => {
    charges = 0;
    attempts = 0;
    const store = new Map<string, string>();
    const events = { approved: { by: "ops", at: "2026-01-01T00:05:00.000Z" } };
    const params = { order: "o-1", placedAt: "2026-01-01T00:00:00.000Z", decline: false };

    const first = fakeStep(store, events);
    const result1 = await new Pipeline(ctxWith(), {}).run(eventOf(params), first);
    expect(result1).toEqual({ order: "o-1", chargedAt: "2026-01-01T00:01:00.000Z", approvedBy: "ops" });
    expect(store.get("charge")).toBe("\"2026-01-01T00:01:00.000Z\"");
    expect(first.log).toEqual([
      "do:charge#0",
      "do:normalize#0",
      "sleep:cool-off:60000",
      "sleepUntil:until:2026-01-01T00:01:00.000Z",
      "wait:approval:approved:3600000",
    ]);

    const replay = fakeStep(store, events);
    const result2 = await new Pipeline(ctxWith(), {}).run(eventOf(params), replay);
    expect(result2).toEqual(result1);
    expect(replay.log.slice(0, 2)).toEqual(["replay:charge", "replay:normalize"]);
    expect(charges).toBe(1);
    expect(attempts).toBe(1);
  });

  test("a typed failure of the last attempt fails the step (and the instance) with that error", async () => {
    attempts = 0;
    const step = fakeStep(new Map());
    const params = { order: "o-2", placedAt: "2026-01-01T00:00:00.000Z", decline: true };
    const error = await new Pipeline(ctxWith(), {}).run(eventOf(params), step).then(() => undefined, (e: unknown) => e);
    expect(error).toBeInstanceOf(PaymentDeclined);
    expect(attempts).toBe(3);
    expect(step.log).toEqual(["do:charge#0", "do:charge#1", "do:charge#2"]);
  });

  test("invalid params fail the instance", async () => {
    const error = await new Pipeline(ctxWith(), {}).run(eventOf({ order: 1 }), fakeStep(new Map())).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect((error as Error).message).toBe("Workflow: invalid params");
  });

  test("waitForEvent decodes the payload; bad payloads and timeouts are StepErrors", async () => {
    const program = <A>(events: Record<string, unknown>, schema: Schema.Codec<A, any>) => {
      const api = Workflow.makeStep(fakeStep(new Map(), events));
      return run(Effect.flip(api.waitForEvent("w", { type: "t", schema })));
    };
    const ok = await run(Workflow.makeStep(fakeStep(new Map(), { t: { by: "x", at: "2026-02-03T00:00:00.000Z" } }))
      .waitForEvent("w", { type: "t", schema: Approval }));
    expect(ok.payload.at.toISOString()).toBe("2026-02-03T00:00:00.000Z");
    expect(ok.type).toBe("t");

    const bad = await program({ t: { by: 1 } }, Approval);
    expect(bad).toBeInstanceOf(StepError);
    expect(bad.message).toContain("failed to decode");

    const timeout = await program({}, Approval);
    expect(timeout).toBeInstanceOf(StepError);
    expect(timeout.step).toBe("w");
    expect(timeout.message).toContain("timed out");
  });

  test("a stored value that no longer decodes is a StepError", async () => {
    const store = new Map([["s", "\"not a date\""]]);
    const api = Workflow.makeStep(fakeStep(store));
    const error = await run(Effect.flip(api.do("s", { schema: Schema.Date }, Effect.succeed(new Date(0)))));
    expect(error).toBeInstanceOf(StepError);
    expect((error as StepError).message).toBe("stored step result failed to decode");
  });
});
