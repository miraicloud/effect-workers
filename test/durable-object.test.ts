// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Clock, Context, Effect, Exit, Layer, Option, Ref, Schema, Scope } from "effect";
import { TestClock } from "effect/testing";
import {
  Alarms,
  AlarmsSql,
  DurableObject,
  DurableObjectState,
  type DurableObjectStateLike,
  Hibernation,
  type HibernationState,
  HibernationMessageError,
  ObjectScopeTimeout,
  type ScheduledAlarm,
  type WebSocketLike,
} from "../src/durable-object.ts";
import { ExtraContext } from "../src/runtime/engine.ts";
import { env as workerEnv } from "../src/runtime/env.ts";
import { Invocation } from "../src/runtime/invocation.ts";
import { RpcDefect } from "../src/runtime/rpc-exit.ts";

// -----------------------------------------------------------------------------
// Fakes (structural, in-memory, no timers)
// -----------------------------------------------------------------------------

const makeTestClock = () => {
  const context = Effect.runSync(Layer.buildWithScope(TestClock.layer(), Scope.makeUnsafe()));
  const clock = Context.get(context, Clock.Clock) as unknown as TestClock.TestClock;
  return { clock, context: Context.make(Clock.Clock, clock) as Context.Context<never> };
};

interface Row {
  name: string;
  at: number;
  payload: string | null;
  attempts: number;
}

const cursor = (rows: Array<Record<string, unknown>>) => ({ toArray: () => rows });

const makeState = () => {
  const { clock, context } = makeTestClock();
  const rows = new Map<string, Row>();
  let alarm: number | null = null;
  let blockCalls = 0;
  const blocked: Array<Promise<unknown>> = [];
  const accepted: Array<{ ws: WebSocketLike; tags: Array<string> | undefined }> = [];
  let autoResponse: unknown;
  const sql = {
    exec(query: string, ...bindings: Array<unknown>) {
      switch (query) {
        case AlarmsSql.create:
          return cursor([]);
        case AlarmsSql.upsert: {
          const [name, at, payload] = bindings as [string, number, string | null];
          rows.set(name, { name, at, payload, attempts: 0 });
          return cursor([]);
        }
        case AlarmsSql.delete:
          rows.delete(bindings[0] as string);
          return cursor([]);
        case AlarmsSql.deleteIfAt: {
          const row = rows.get(bindings[0] as string);
          if (row !== undefined && row.at === bindings[1]) rows.delete(row.name);
          return cursor([]);
        }
        case AlarmsSql.retry: {
          const [at, attempts, name, oldAt] = bindings as [number, number, string, number];
          const row = rows.get(name);
          if (row !== undefined && row.at === oldAt) rows.set(name, { ...row, at, attempts });
          return cursor([]);
        }
        case AlarmsSql.list:
          return cursor(
            [...rows.values()]
              .sort((a, b) => a.at - b.at || (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
              .map((row) => ({ ...row })),
          );
        default:
          throw new Error(`fake sql: unexpected query ${query}`);
      }
    },
  };
  const state: DurableObjectStateLike & { readonly [ExtraContext]: Context.Context<never> } = {
    id: { toString: () => "object-1", name: "object-1" },
    storage: {
      sql,
      transactionSync: <T>(closure: () => T): T => closure(),
      getAlarm: async () => alarm,
      setAlarm: async (time: number | Date) => {
        alarm = typeof time === "number" ? time : time.getTime();
      },
      deleteAlarm: async () => {
        alarm = null;
      },
    },
    waitUntil: () => {},
    blockConcurrencyWhile: <T>(callback: () => Promise<T>): Promise<T> => {
      blockCalls++;
      const promise = callback();
      blocked.push(promise);
      return promise;
    },
    acceptWebSocket: (ws: WebSocketLike, tags?: Array<string>) => {
      accepted.push({ ws, tags });
    },
    setWebSocketAutoResponse: (pair?: unknown) => {
      autoResponse = pair;
    },
    [ExtraContext]: context,
  };
  return {
    state,
    clock,
    rows,
    blocked,
    accepted,
    get alarm() {
      return alarm;
    },
    get blockCalls() {
      return blockCalls;
    },
    get autoResponse() {
      return autoResponse;
    },
  };
};

const makeSocket = () => {
  let attachment: unknown = null;
  const sent: Array<unknown> = [];
  let closed: { code: number | undefined; reason: string | undefined } | undefined;
  const ws: WebSocketLike = {
    send: (message) => {
      sent.push(message);
    },
    close: (code, reason) => {
      closed = { code, reason };
    },
    serializeAttachment: (value) => {
      attachment = structuredClone(value);
    },
    deserializeAttachment: () => attachment,
  };
  return {
    ws,
    sent,
    get closed() {
      return closed;
    },
  };
};

/** Let queued microtasks (not timers) run. */
const flush = async (): Promise<void> => {
  for (let i = 0; i < 50; i++) await Promise.resolve();
};

const settle = (clock: TestClock.TestClock, millis: number): Promise<void> => Effect.runPromise(clock.setTime(millis));

// -----------------------------------------------------------------------------
// Domain
// -----------------------------------------------------------------------------

class Counter extends Context.Service<Counter, {
  readonly objectId: string;
  readonly next: (by: number) => Effect.Effect<number>;
}>()("test/Counter") {}

let counterBuilds = 0;

const CounterLive = Layer.effect(
  Counter,
  Effect.gen(function*() {
    counterBuilds++;
    const state = yield* DurableObjectState;
    const ref = yield* Ref.make(0);
    // Async work is allowed in the object scope.
    yield* Effect.promise(() => Promise.resolve());
    return {
      objectId: state.id.toString(),
      next: (by: number) => Ref.updateAndGet(ref, (n) => n + by),
    };
  }),
);

class Overflow extends Schema.TaggedError<Overflow>()("test/Overflow", {
  limit: Schema.Number,
}) {}

const Increment = Schema.Struct({ by: Schema.Number });
const Snapshot = Schema.Struct({ value: Schema.Number, objectId: Schema.String, invocation: Schema.Number, kind: Schema.String });

const CounterObject = DurableObject.make({
  name: "counter",
  object: CounterLive,
  rpc: {
    increment: {
      payload: Increment,
      success: Snapshot,
      error: Overflow,
      handler: ({ by }) =>
        Effect.gen(function*() {
          const counter = yield* Counter;
          const invocation = yield* Invocation;
          const value = yield* counter.next(by);
          if (value > 10) return yield* Effect.fail(new Overflow({ limit: 10 }));
          return { value, objectId: counter.objectId, invocation: invocation.id, kind: invocation.kind };
        }),
    },
    explode: {
      handler: () => Effect.die(new Error("boom")),
    },
  },
  fetch: (request) =>
    Effect.gen(function*() {
      const invocation = yield* Invocation;
      const counter = yield* Counter;
      return new Response(`${invocation.kind} ${new URL(request.url).pathname} ${counter.objectId}`);
    }),
});

// -----------------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------------

describe("DurableObject.make: object scope", () => {
  test("built once per instance inside blockConcurrencyWhile and shared across calls; fresh Invocation per call", async () => {
    const fake = makeState();
    const before = counterBuilds;
    const instance = new CounterObject(fake.state, {});
    expect(fake.blockCalls).toBe(1);

    const client = DurableObject.stub(instance, CounterObject.rpc);
    const first = await Effect.runPromise(client.increment({ by: 1 }));
    const second = await Effect.runPromise(client.increment({ by: 2 }));
    const response = await instance.fetch(new Request("https://do.test/hello"));

    expect(counterBuilds - before).toBe(1);
    expect(fake.blockCalls).toBe(1);
    expect(first.value).toBe(1);
    expect(second.value).toBe(3);
    expect(first.objectId).toBe("object-1");
    expect(first.kind).toBe("rpc");
    expect(second.invocation).toBeGreaterThan(first.invocation);
    expect(await response.text()).toBe("fetch /hello object-1");

    // A second instance gets its own object scope.
    const other = new CounterObject(makeState().state, {});
    const fresh = await Effect.runPromise(DurableObject.stub(other, CounterObject.rpc).increment({ by: 5 }));
    expect(fresh.value).toBe(5);
    expect(counterBuilds - before).toBe(2);
  });

  test("object scope exceeding objectTimeout fails with ObjectScopeTimeout (TestClock)", async () => {
    const Slow = DurableObject.make({
      name: "slow",
      object: Layer.effect(Counter, Effect.never),
      rpc: { ping: { success: Schema.String, handler: () => Effect.succeed("pong") } },
    });
    const fake = makeState();
    const instance = new Slow(fake.state, {});
    let outcome: unknown;
    fake.blocked[0]!.then(
      () => (outcome = "resolved"),
      (error) => (outcome = error),
    );
    const call = instance.ping();

    await flush();
    await settle(fake.clock, 14_999);
    await flush();
    expect(outcome).toBeUndefined();

    await settle(fake.clock, 15_000);
    await flush();
    expect(outcome).toBeInstanceOf(ObjectScopeTimeout);
    expect((outcome as ObjectScopeTimeout).millis).toBe(15_000);
    expect((outcome as ObjectScopeTimeout).object).toBe("slow");

    const envelope = await call;
    expect(envelope._tag).toBe("Defect");
    expect(envelope._tag === "Defect" && envelope.message).toContain("did not build within 15000 ms");
  });

  test("custom objectTimeout", async () => {
    const Slow = DurableObject.make({
      object: Layer.effect(Counter, Effect.never),
      objectTimeout: "2 seconds",
      rpc: { ping: { handler: () => Effect.void } },
    });
    const fake = makeState();
    const instance = new Slow(fake.state, {});
    const call = instance.ping();
    await flush();
    await settle(fake.clock, 2_000);
    const envelope = await call;
    expect(envelope).toEqual({ _tag: "Defect", message: expect.stringContaining("2000 ms") });
  });

  test("isolate layer and Worker.env flow into object scope and invocations", async () => {
    class IsolateConfig extends Context.Service<IsolateConfig, { readonly prefix: string }>()("test/IsolateConfig") {}
    class Label extends Context.Service<Label, { readonly tag: string }>()("test/Label") {}
    const Env = workerEnv<{ readonly SITE: string }>({ SITE: Schema.String });

    const Obj = DurableObject.make({
      env: Env,
      isolate: Layer.succeed(IsolateConfig, { prefix: "iso" }),
      object: Layer.effect(
        Label,
        Effect.gen(function*() {
          const iso = yield* IsolateConfig;
          const e = yield* Env;
          const state = yield* DurableObjectState;
          return { tag: `${iso.prefix}:${e.SITE}:${state.id.toString()}` };
        }),
      ),
      rpc: {
        describe: {
          success: Schema.String,
          handler: () =>
            Effect.gen(function*() {
              const label = yield* Label;
              const e = yield* Env;
              return `${label.tag}/${e.SITE}`;
            }),
        },
      },
    });

    const instance = new Obj(makeState().state, { SITE: "prod" });
    const client = DurableObject.stub(instance, Obj.rpc);
    expect(await Effect.runPromise(client.describe())).toBe("iso:prod:object-1/prod");

    // Missing required env var fails validation cleanly.
    const bad = new Obj(makeState().state, {});
    const badExit = await bad.describe();
    expect(badExit._tag).toBe("Defect");
    expect(badExit._tag === "Defect" && badExit.message).toContain("SITE");
  });
});

describe("DurableObject RPC", () => {
  test("success, typed failure and defect round-trip through the stub as RpcExit", async () => {
    const instance = new CounterObject(makeState().state, {});

    // Raw envelopes on the instance methods.
    expect(await instance.increment({ by: 4 })).toMatchObject({ _tag: "Success", value: { value: 4, kind: "rpc" } });
    expect(await instance.increment({ by: 10 })).toEqual({ _tag: "Failure", error: { _tag: "test/Overflow", limit: 10 } });
    expect(await instance.explode()).toEqual({ _tag: "Defect", message: "Error: boom" });

    // Typed caller through a namespace.
    const namespace = { idFromName: (name: string) => name, get: (_id: unknown) => instance };
    const client = DurableObject.stub(namespace, CounterObject.rpc, "counter-a");

    const failure = await Effect.runPromise(Effect.flip(client.increment({ by: 1 })));
    expect(failure).toBeInstanceOf(Overflow);
    expect((failure as Overflow).limit).toBe(10);

    const defect = await Effect.runPromise(Effect.flip(client.explode()));
    expect(defect).toBeInstanceOf(RpcDefect);
    expect(defect.message).toBe("Error: boom");
  });

  test("invalid payloads, malformed envelopes and rejected calls become defects", async () => {
    const instance = new CounterObject(makeState().state, {});
    expect(await (instance.increment as (p: unknown) => Promise<unknown>)({ by: "nope" })).toEqual({
      _tag: "Defect",
      message: "RpcExit: failed to decode payload",
    });

    const broken = {
      increment: async () => ({ hello: "world" }),
      explode: async () => {
        throw new Error("network lost");
      },
    };
    const client = DurableObject.stub(broken, CounterObject.rpc);
    const malformed = await Effect.runPromise(Effect.flip(client.increment({ by: 1 })));
    expect(malformed).toBeInstanceOf(RpcDefect);
    expect(malformed.message).toBe("RpcExit: malformed envelope");
    const rejected = await Effect.runPromise(Effect.flip(client.explode()));
    expect(rejected.message).toBe("Error: network lost");
  });

  test("handlers, schemas and callers are type-checked", () => {
    class Missing extends Context.Service<Missing, { readonly n: number }>()("test/Missing") {}
    const Typed = DurableObject.make({
      rpc: {
        // @ts-expect-error `Missing` is provided by neither the isolate nor the object layer
        needs: { handler: () => Effect.map(Effect.service(Missing), (m) => m.n) },
        // @ts-expect-error the handler must return what the `success` schema describes
        wrong: { success: Schema.Number, handler: () => Effect.succeed("nope") },
        // @ts-expect-error typed failures need an `error` schema
        untyped: { handler: () => Effect.fail("nope") },
        ok: { payload: Increment, success: Schema.Number, handler: ({ by }) => Effect.succeed(by) },
      },
    });
    const client = DurableObject.stub(new Typed(makeState().state, {}), Typed.rpc);
    const ok: Effect.Effect<number, RpcDefect> = client.ok({ by: 1 });
    // @ts-expect-error payload is required and typed
    client.ok({ by: "1" });
    expect(Effect.isEffect(ok)).toBe(true);
  });

  test("reserved method names are rejected", () => {
    expect(() =>
      DurableObject.make({ rpc: { fetch: { handler: () => Effect.void } } as any })
    ).toThrow(RangeError);
  });
});

describe("Hibernation", () => {
  const ChatMessage = Schema.fromJsonString(Schema.Struct({ type: Schema.Literal("chat"), text: Schema.String }));
  const Member = Schema.Struct({ user: Schema.String, joinedAt: Schema.Number });
  const received: Array<string> = [];
  const invalid: Array<HibernationMessageError> = [];
  const closes: Array<number> = [];
  const errors: Array<unknown> = [];
  const member = Hibernation.attachment(Member);

  const chat = Hibernation.handlers({
    message: ChatMessage,
    attachment: Member,
    onMessage: (ws, message) =>
      Effect.gen(function*() {
        const invocation = yield* Invocation;
        const found = yield* member.deserialize(ws);
        const user = Option.match(found, { onNone: () => "anon", onSome: (m) => m.user });
        received.push(`${invocation.kind}:${message.text}`);
        ws.send(`${user}: ${message.text}`);
      }),
    onClose: (_ws, event) => Effect.sync(() => closes.push(event.code)),
    onError: (_ws, err) => Effect.sync(() => errors.push(err)),
    autoResponse: { request: "ping", response: "pong" },
  });

  const Room = DurableObject.make({ hibernation: chat });

  test("decodes messages, round-trips attachments and wires auto-response", async () => {
    const fake = makeState();
    const instance = new Room(fake.state, {});
    expect(fake.autoResponse).toEqual({ request: "ping", response: "pong" });

    const socket = makeSocket();
    await Effect.runPromise(
      chat.accept(socket.ws, { tags: ["room-1"], attachment: { user: "alice", joinedAt: 42 } }).pipe(
        Effect.provideService(DurableObjectState, fake.state),
      ),
    );
    expect(fake.accepted).toEqual([{ ws: socket.ws, tags: ["room-1"] }]);
    expect(await Effect.runPromise(chat.deserialize(socket.ws))).toEqual(
      Option.some({ user: "alice", joinedAt: 42 }),
    );

    await instance.webSocketMessage(socket.ws, JSON.stringify({ type: "chat", text: "hi" }));
    expect(socket.sent).toEqual(["alice: hi"]);
    expect(received).toEqual(["websocket:hi"]);

    await Effect.runPromise(chat.serializeAttachment(socket.ws, { user: "bob", joinedAt: 7 }));
    expect(await Effect.runPromise(Hibernation.deserializeAttachment(socket.ws, Member))).toEqual(
      Option.some({ user: "bob", joinedAt: 7 }),
    );
    await instance.webSocketMessage(socket.ws, JSON.stringify({ type: "chat", text: "yo" }));
    expect(socket.sent).toEqual(["alice: hi", "bob: yo"]);

    await instance.webSocketClose(socket.ws, 1000, "bye", true);
    expect(closes).toEqual([1000]);

    await instance.webSocketError(socket.ws, "reset");
    expect(errors).toEqual(["reset"]);

    // A socket without attachment.
    const anon = makeSocket();
    expect(await Effect.runPromise(chat.deserializeAttachment(anon.ws))).toEqual(Option.none());
    await Effect.runPromise(Hibernation.serializeAttachment(anon.ws, Member, { user: "carol", joinedAt: 9 }));
    expect(await Effect.runPromise(chat.deserialize(anon.ws))).toEqual(Option.some({ user: "carol", joinedAt: 9 }));
  });

  test("invalid messages close with 1007 by default, or go to onInvalid; invalid attachments fail to decode", async () => {
    const fake = makeState();
    const instance = new Room(fake.state, {});
    const socket = makeSocket();
    const before = received.length;

    await instance.webSocketMessage(socket.ws, "not json");
    expect(socket.closed).toEqual({ code: 1007, reason: "Invalid message" });
    await instance.webSocketMessage(makeSocket().ws, JSON.stringify({ type: "shout", text: 1 }));
    expect(received.length).toBe(before);

    const Strict = DurableObject.make({
      hibernation: Hibernation.handlers({
        message: ChatMessage,
        onMessage: () => Effect.void,
        onInvalid: (_ws, error) => Effect.sync(() => invalid.push(error)),
      }),
    });
    const strict = new Strict(makeState().state, {});
    const other = makeSocket();
    await strict.webSocketMessage(other.ws, JSON.stringify({ type: "chat" }));
    expect(other.closed).toBeUndefined();
    expect(invalid).toHaveLength(1);
    expect(invalid[0]).toBeInstanceOf(HibernationMessageError);

    other.ws.serializeAttachment({ user: 1 });
    const exit = await Effect.runPromiseExit(chat.deserialize(other.ws));
    expect(Exit.isFailure(exit)).toBe(true);
  });

  test("Issue #8: 3rd HibernationContext arg avoids TS7022 and provides non-optional getWebSockets / HibernationState", async () => {
    const events: Array<string> = [];

    // No separate Hibernation.attachment(...) needed, no explicit parameter annotations:
    const relay = Hibernation.handlers({
      message: ChatMessage,
      attachment: Member,
      onMessage: (ws, msg, ctx) =>
        Effect.gen(function* () {
          const me: Option.Option<{ readonly user: string; readonly joinedAt: number }> = yield* ctx.attachment;
          const user = Option.match(me, { onNone: () => "anon", onSome: (m) => m.user });
          yield* ctx.setAttachment({ user, joinedAt: 100 });
          // Verify updated attachment is observed on subsequent deserialize()
          const updated = yield* ctx.deserialize();
          const hState: HibernationState = ctx.state;
          const peers = ctx.getWebSockets("room");
          expect(hState.getWebSockets("room")).toEqual(peers);
          for (const peer of peers) {
            const peerMeta = yield* ctx.deserialize(peer);
            const peerName = Option.match(peerMeta, { onNone: () => "anon", onSome: (m) => m.user });
            peer.send(`${user}->${peerName}@${Option.getOrUndefined(updated)?.joinedAt}:${msg.text}`);
          }
          // @ts-expect-error setAttachment enforces the inferred attachment schema type
          void (() => ctx.setAttachment({ user: 123, joinedAt: 0 }));
          // @ts-expect-error serialize enforces the inferred attachment schema type
          void (() => ctx.serialize(ws, { user: "x" }));
        }),
      onClose: (_ws, event, { attachment, getWebSockets }) =>
        Effect.gen(function* () {
          const me = yield* attachment;
          const user = Option.match(me, { onNone: () => "anon", onSome: (m) => m.user });
          events.push(`close:${user}:${event.code}:remaining=${getWebSockets("room").length}`);
        }),
      onError: (_ws, err, { attachment }) =>
        Effect.gen(function* () {
          const me = yield* attachment;
          const user = Option.match(me, { onNone: () => "anon", onSome: (m) => m.user });
          events.push(`error:${user}:${String(err)}`);
        }),
      onInvalid: (_ws, err, { attachment }) =>
        Effect.gen(function* () {
          const me = yield* attachment;
          const user = Option.match(me, { onNone: () => "anon", onSome: (m) => m.user });
          events.push(`invalid:${user}:${err._tag}`);
        }),
    });

    const RelayDO = DurableObject.make({
      hibernation: relay,
      rpc: {
        broadcast: {
          payload: Schema.String,
          success: Schema.Number,
          handler: (text) =>
            Effect.gen(function* () {
              const sockets = yield* Hibernation.getWebSockets("room");
              const same = yield* relay.getWebSockets("room");
              expect(same).toEqual(sockets);
              for (const s of sockets) s.send(`rpc:${text}`);
              return sockets.length;
            }),
        },
      },
    });

    const fake = makeState();
    const roomSockets: Array<WebSocketLike> = [];
    const stateWithWs: DurableObjectStateLike & { readonly [ExtraContext]: Context.Context<never> } = {
      ...fake.state,
      acceptWebSocket: (ws, tags) => {
        fake.state.acceptWebSocket?.(ws, tags);
        if (tags?.includes("room")) roomSockets.push(ws);
      },
      getWebSockets: (tag) => (tag === undefined || tag === "room" ? [...roomSockets] : []),
    };

    const instance = new RelayDO(stateWithWs, {});
    const alice = makeSocket();
    const bob = makeSocket();
    await Effect.runPromise(
      Effect.gen(function* () {
        yield* relay.accept(alice.ws, { tags: ["room"], attachment: { user: "alice", joinedAt: 1 } });
        yield* relay.accept(bob.ws, { tags: ["room"], attachment: { user: "bob", joinedAt: 2 } });
      }).pipe(Effect.provideService(DurableObjectState, stateWithWs)),
    );

    await instance.webSocketMessage(alice.ws, JSON.stringify({ type: "chat", text: "hello" }));
    expect(alice.sent).toEqual(["alice->alice@100:hello"]);
    expect(bob.sent).toEqual(["alice->bob@100:hello"]);

    // RPC can call Hibernation.getWebSockets without optional chaining
    const client = DurableObject.stub(instance, RelayDO.rpc);
    expect(await Effect.runPromise(client.broadcast("ping"))).toBe(2);
    expect(bob.sent).toEqual(["alice->bob@100:hello", "rpc:ping"]);

    // onInvalid, onError, onClose all receive typed HibernationContext
    await instance.webSocketMessage(alice.ws, "bad-json");
    await instance.webSocketError(alice.ws, "boom");
    await instance.webSocketClose(alice.ws, 1000, "bye", true);
    expect(events).toEqual([
      "invalid:alice:@miraicloud/effect-workers/HibernationMessageError",
      "error:alice:boom",
      "close:alice:1000:remaining=2",
    ]);

    // Partial state without getWebSockets safely returns [] in ctx.getWebSockets()
    const partialInstance = new RelayDO(fake.state, {});
    const lone = makeSocket();
    await partialInstance.webSocketMessage(lone.ws, JSON.stringify({ type: "chat", text: "solo" }));
    expect(lone.sent).toEqual([]);
  });

  test("Issue #8: inline Hibernation.handlers inside DurableObject.make infers message and attachment cleanly", async () => {
    const InlineDO = DurableObject.make({
      hibernation: Hibernation.handlers({
        message: Schema.String,
        attachment: Schema.Struct({ nick: Schema.String }),
        onMessage: (ws, msg, { attachment, setAttachment }) =>
          Effect.gen(function* () {
            const current = yield* attachment;
            const nick = Option.match(current, { onNone: () => "guest", onSome: (a) => a.nick });
            yield* setAttachment({ nick: `${nick}!` });
            ws.send(`${nick}:${msg}`);
          }),
      }),
    });

    const instance = new InlineDO(makeState().state, {});
    const s = makeSocket();
    s.ws.serializeAttachment({ nick: "neo" });
    await instance.webSocketMessage(s.ws, "wake up");
    await instance.webSocketMessage(s.ws, "again");
    expect(s.sent).toEqual(["neo:wake up", "neo!:again"]);
  });
});

describe("Alarms", () => {
  const fired: Array<string> = [];
  let flakyAttempts: Array<number> = [];

  const alarms = Alarms.handlers(
    {
      reminder: {
        payload: Schema.Struct({ text: Schema.String }),
        handler: (payload, alarm) =>
          Effect.gen(function*() {
            const invocation = yield* Invocation;
            fired.push(`${invocation.kind}:${alarm.name}:${payload.text}`);
          }),
      },
      cleanup: {
        handler: (_payload, alarm) => Effect.sync(() => fired.push(`cleanup:${alarm.at}`)),
      },
      flaky: {
        handler: (_payload, alarm) =>
          Effect.suspend(() => {
            flakyAttempts.push(alarm.attempt);
            return Effect.fail("flaky failed");
          }),
      },
    },
    { maxAttempts: 2, backoff: () => "1 second" },
  );

  const Scheduler = DurableObject.make({
    alarms,
    rpc: {
      setup: {
        success: Schema.Array(Schema.String),
        handler: () =>
          Effect.gen(function*() {
            yield* alarms.schedule("reminder:a", 3_000, { text: "third" });
            yield* alarms.schedule("cleanup", 1_000);
            yield* alarms.schedule("reminder:b", 2_000, { text: "second" });
            yield* Alarms.schedule("reminder:c", 10_000, { text: "later" });
            yield* Alarms.schedule("cancel-me", 500);
            yield* Alarms.cancel("cancel-me");
            const all = yield* Alarms.list;
            return all.map((a: ScheduledAlarm) => a.name);
          }),
      },
      flaky: {
        handler: () => alarms.schedule("flaky", 100),
      },
    },
  });

  test("multiplexes named alarms over one storage alarm, firing in order and re-arming", async () => {
    fired.length = 0;
    const fake = makeState();
    const instance = new Scheduler(fake.state, {});

    const setup = await instance.setup();
    expect(setup).toEqual({ _tag: "Success", value: ["cleanup", "reminder:b", "reminder:a", "reminder:c"] });
    expect(fake.alarm).toBe(1_000);
    expect(fake.rows.get("reminder:a")?.payload).toBe(JSON.stringify({ text: "third" }));

    await settle(fake.clock, 2_500);
    await instance.alarm();
    expect(fired).toEqual(["cleanup:1000", "alarm:reminder:b:second"]);
    expect(fake.alarm).toBe(3_000);
    expect([...fake.rows.keys()].sort()).toEqual(["reminder:a", "reminder:c"]);

    // Nothing due yet: no handler runs, the alarm stays armed.
    await instance.alarm();
    expect(fired).toHaveLength(2);
    expect(fake.alarm).toBe(3_000);

    await settle(fake.clock, 10_000);
    await instance.alarm();
    expect(fired).toEqual([
      "cleanup:1000",
      "alarm:reminder:b:second",
      "alarm:reminder:a:third",
      "alarm:reminder:c:later",
    ]);
    expect(fake.alarm).toBeNull();
    expect(fake.rows.size).toBe(0);
  });

  test("failing handlers are retried with backoff, then dropped", async () => {
    flakyAttempts = [];
    const fake = makeState();
    const instance = new Scheduler(fake.state, {});
    expect((await instance.flaky())._tag).toBe("Success");
    expect(fake.alarm).toBe(100);

    await settle(fake.clock, 100);
    await instance.alarm();
    expect(flakyAttempts).toEqual([1]);
    expect(fake.rows.get("flaky")).toMatchObject({ at: 1_100, attempts: 1 });
    expect(fake.alarm).toBe(1_100);

    await settle(fake.clock, 1_100);
    await instance.alarm();
    expect(flakyAttempts).toEqual([1, 2]);
    expect(fake.rows.size).toBe(0);
    expect(fake.alarm).toBeNull();
  });

  test("an alarm handler can reschedule itself without being deleted", async () => {
    const ticks: Array<number> = [];
    const repeating = Alarms.handlers({
      tick: {
        handler: (_payload, alarm) =>
          Effect.gen(function*() {
            ticks.push(alarm.at);
            if (ticks.length < 2) yield* Alarms.schedule("tick", alarm.at + 500);
          }),
      },
    });
    const Ticker = DurableObject.make({
      alarms: repeating,
      rpc: { start: { handler: () => repeating.schedule("tick", 1_000) } },
    });
    const fake = makeState();
    const instance = new Ticker(fake.state, {});
    await instance.start();
    expect(fake.alarm).toBe(1_000);

    await settle(fake.clock, 1_000);
    await instance.alarm();
    expect(ticks).toEqual([1_000]);
    expect(fake.alarm).toBe(1_500);

    await settle(fake.clock, 1_500);
    await instance.alarm();
    expect(ticks).toEqual([1_000, 1_500]);
    expect(fake.alarm).toBeNull();
  });

  test("subclassed DurableObject.make exposes runRpc with object scope, KV storage, and invocation services", async () => {
    class Counter extends Context.Service<Counter, { readonly add: (n: number) => Effect.Effect<number> }>()("test/SubCounter") {}
    const kv = new Map<string, unknown>([["count", 10]]);
    const fake = makeState();
    const state: DurableObjectStateLike = {
      ...fake.state,
      storage: {
        ...fake.state.storage,
        get: (async (key: string) => kv.get(key)) as NonNullable<DurableObjectStateLike["storage"]["get"]>,
        put: (async (key: string, value: unknown) => {
          kv.set(key, value);
        }) as NonNullable<DurableObjectStateLike["storage"]["put"]>,
        delete: (async (key: string) => kv.delete(key)) as NonNullable<DurableObjectStateLike["storage"]["delete"]>,
      },
    };

    const objectLayer = Layer.effect(
      Counter,
      Effect.gen(function* () {
        const doState = yield* DurableObjectState;
        let value = (yield* Effect.promise(() => doState.storage.get!<number>("count"))) ?? 0;
        return {
          add: (n: number) =>
            Effect.gen(function* () {
              value += n;
              yield* Effect.promise(() => doState.storage.put!("count", value));
              return value;
            }),
        };
      }),
    );

    class PlainRpcCounter extends DurableObject.make({
      name: "PlainRpcCounter",
      object: objectLayer,
    }) {
      add(a: number, b: number): Promise<number> {
        return this.runRpc(
          Effect.gen(function* () {
            const c = yield* Counter;
            return yield* c.add(a + b);
          }),
        );
      }
      fail(): Promise<never> {
        return this.runRpc(Effect.fail(new Error("boom")));
      }
    }

    const instance = new PlainRpcCounter(state, {});
    expect(await instance.add(2, 3)).toBe(15);
    expect(kv.get("count")).toBe(15);
    await expect(instance.fail()).rejects.toThrow("boom");
  });

  test("raw alarm handler, runFetch, runAlarm, and mutual exclusion with alarms", async () => {
    const fake = makeState();
    const events: string[] = [];

    const Poller = DurableObject.make({
      name: "Poller",
      alarm: () =>
        Effect.gen(function* () {
          const inv = yield* Invocation;
          const doState = yield* DurableObjectState;
          events.push(`alarm:${inv.kind}`);
          yield* Effect.promise(() => doState.storage.setAlarm(500));
        }),
    });

    const instance = new Poller(fake.state, {});
    await instance.alarm();
    expect(events).toEqual(["alarm:alarm"]);
    expect(fake.alarm).toBe(500);

    // Subclass runFetch & runAlarm
    class Subclassed extends DurableObject.make({ name: "Subclassed" }) {
      override fetch(request: Request): Promise<Response> {
        return this.runFetch(
          request,
          Effect.gen(function* () {
            const inv = yield* Invocation;
            return new Response(`${inv.kind}:${new URL(request.url).pathname}`);
          }),
        );
      }
      override alarm(): Promise<void> {
        return this.runAlarm(
          Effect.gen(function* () {
            const inv = yield* Invocation;
            events.push(`sub:${inv.kind}`);
          }),
        );
      }
    }

    const sub = new Subclassed(fake.state, {});
    const res = await sub.fetch(new Request("https://do.test/ping"));
    expect(await res.text()).toBe("fetch:/ping");
    await sub.alarm();
    expect(events).toEqual(["alarm:alarm", "sub:alarm"]);

    // Structural brand check compatible with Cloudflare Rpc.DurableObjectBranded
    const _branded: { readonly __DURABLE_OBJECT_BRAND: never } = sub;
    expect(_branded).toBe(sub);

    // Passing both `alarm` and `alarms` throws RangeError
    expect(() =>
      DurableObject.make({
        alarm: () => Effect.void,
        alarms: Alarms.handlers({ tick: { handler: () => Effect.void } }),
      }),
    ).toThrow(RangeError);
  });
});
