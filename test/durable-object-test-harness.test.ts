// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Clock, Context, Effect, Layer, Schema } from "effect";
import { WaitUntil } from "../src/index.ts";
import { Alarms, DurableObject, DurableObjectState, Hibernation, type WebSocketLike } from "../src/durable-object.ts";
import { Http } from "../src/http.ts";
import { DurableObjectTest } from "../src/testing.ts";

describe("Issue #2: Partial ctx tolerance in DurableObject.make", () => {
  test("tolerates lightweight mock state without blockConcurrencyWhile or waitUntil and builds object scope", async () => {
    class Counter extends Context.Service<Counter, { readonly label: string }>()("test/PartialCounter") {}

    let bgDone = false;
    class PartialDO extends DurableObject.make({
      name: "PartialDO",
      object: Layer.effect(
        Counter,
        Effect.gen(function* () {
          const state = yield* DurableObjectState;
          return { label: state.id?.name ?? "anonymous" };
        }),
      ),
      fetch: () =>
        Effect.gen(function* () {
          const c = yield* Counter;
          yield* WaitUntil.fork(
            Effect.sync(() => {
              bgDone = true;
            }),
          );
          return Http.json({ label: c.label });
        }),
    }) {}

    // Partial ctx fake: no blockConcurrencyWhile, no waitUntil, no setWebSocketAutoResponse
    const partialCtx = { id: { toString: () => "id-1", name: "partial-1" }, storage: {} };
    const instance = new PartialDO(partialCtx, {});
    const res = await instance.fetch(new Request("https://do.internal/"));
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ label: "partial-1" });
    await Promise.resolve();
    expect(bgDone).toBe(true);

    // Zero-arg constructor (pure unit test without ctx/env shims)
    const bare = new PartialDO();
    const resBare = await bare.fetch(new Request("https://do.internal/"));
    expect(resBare.status).toBe(200);
    expect(await resBare.json()).toEqual({ label: "anonymous" });
  });

  test("logs clear diagnostic error when object scope init fails without blockConcurrencyWhile", async () => {
    class Broken extends Context.Service<Broken, { readonly ok: boolean }>()("test/BrokenService") {}

    class FailingDO extends DurableObject.make({
      name: "FailingDO",
      object: Layer.effect(Broken, Effect.fail(new Error("migration failed: missing table"))),
      fetch: () => Effect.succeed(Http.json({ ok: true })),
    }) {}

    const logged: Array<unknown> = [];
    const origError = console.error;
    console.error = (...args: Array<unknown>) => {
      logged.push(args[0]);
    };
    try {
      const instance = new FailingDO({ storage: {} }, {});
      const res = await instance.fetch(new Request("https://do.internal/"));
      expect(res.status).toBe(500);
      expect(
        logged.some(
          (entry) =>
            typeof entry === "object" &&
            entry !== null &&
            String((entry as { message?: unknown }).message).includes("FailingDO") &&
            String((entry as { cause?: unknown }).cause).includes("migration failed: missing table"),
        ),
      ).toBe(true);
    } finally {
      console.error = origError;
    }
  });
});

describe("Issue #2: DurableObjectTest.make harness (SQLite + KV + Alarms + WebSockets + TestClock)", () => {
  test("runs real in-memory SQLite queries, cursors, KV storage, object scope, and RPC", async () => {
    class Store extends Context.Service<
      Store,
      { readonly bootAt: number; readonly insert: (name: string) => number; readonly all: () => Array<{ id: number; name: string }> }
    >()("test/SqliteStore") {}

    class NotesDO extends DurableObject.make({
      name: "NotesDO",
      object: Layer.effect(
        Store,
        Effect.gen(function* () {
          const state = yield* DurableObjectState;
          const bootAt = yield* Clock.currentTimeMillis;
          // Multi-statement DDL
          state.storage.sql.exec(`
            CREATE TABLE IF NOT EXISTS notes (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, meta BLOB);
            CREATE INDEX IF NOT EXISTS idx_notes_name ON notes(name);
          `);
          return {
            bootAt,
            insert: (name: string) => {
              const row = state.storage.sql
                .exec("INSERT INTO notes (name, meta) VALUES (?, ?) RETURNING id, name", name, undefined)
                .toArray()[0]!;
              return Number(row.id);
            },
            all: () =>
              state.storage.sql
                .exec("SELECT id, name FROM notes ORDER BY id ASC")
                .toArray()
                .map((r) => ({ id: Number(r.id), name: String(r.name) })),
          };
        }),
      ),
      rpc: {
        add: {
          payload: Schema.Struct({ name: Schema.String }),
          success: Schema.Number,
          handler: ({ name }) =>
            Effect.gen(function* () {
              const store = yield* Store;
              const state = yield* DurableObjectState;
              const id = store.insert(name);
              yield* Effect.promise(() => state.storage.put!(`note:${id}`, { name }));
              return id;
            }),
        },
        list: {
          success: Schema.Array(Schema.Struct({ id: Schema.Number, name: Schema.String })),
          handler: () => Effect.map(Store, (s) => s.all()),
        },
        bootAt: {
          success: Schema.Number,
          handler: () => Effect.map(Store, (s) => s.bootAt),
        },
      },
      fetch: () =>
        Effect.gen(function* () {
          const store = yield* Store;
          return Http.json({ notes: store.all() });
        }),
    }) {}

    const t = DurableObjectTest.make(NotesDO, {
      id: "notes-1",
      now: 1_700_000_000_000,
      storage: { "seed:a": 1, "seed:b": 2 },
    });

    try {
      const stub = DurableObject.stub(t.instance, NotesDO.rpc);
      expect(await Effect.runPromise(stub.bootAt())).toBe(1_700_000_000_000);
      expect(await Effect.runPromise(stub.add({ name: "first" }))).toBe(1);
      expect(await Effect.runPromise(stub.add({ name: "second" }))).toBe(2);
      expect(await Effect.runPromise(stub.list())).toEqual([
        { id: 1, name: "first" },
        { id: 2, name: "second" },
      ]);

      // Direct HTTP fetch
      const res = await t.fetch("https://do.internal/notes");
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({
        notes: [
          { id: 1, name: "first" },
          { id: 2, name: "second" },
        ],
      });

      // Cursor helpers: one(), raw(), iteration, columnNames, rowsRead, rowsWritten
      const single = t.sql.exec("SELECT id, name FROM notes WHERE id = ?", 1);
      expect(single.columnNames).toEqual(["id", "name"]);
      expect(single.rowsRead).toBe(1);
      expect(single.one()).toEqual({ id: 1, name: "first" });

      const rawCursor = t.sql.exec("SELECT id, name FROM notes ORDER BY id ASC");
      expect([...rawCursor.raw()]).toEqual([
        [1, "first"],
        [2, "second"],
      ]);

      const iterRows = [...t.sql.exec("SELECT name FROM notes ORDER BY id ASC")];
      expect(iterRows).toEqual([{ name: "first" }, { name: "second" }]);

      const updated = t.sql.exec("UPDATE notes SET name = ? WHERE id = ?", "updated", 2);
      expect(updated.rowsWritten).toBe(1);

      // KV storage API: get (single & batch), put (batch), list (prefix/reverse/limit), delete
      expect(await t.storage.get<{ name: string }>("note:1")).toEqual({ name: "first" });
      const batch = await t.storage.get(["seed:a", "seed:b", "missing"]);
      expect([...batch.entries()]).toEqual([
        ["seed:a", 1],
        ["seed:b", 2],
      ]);
      const listed = await t.storage.list({ prefix: "note:", reverse: true, limit: 1 });
      expect([...listed.entries()]).toEqual([["note:2", { name: "second" }]]);
      expect(await t.storage.delete(["seed:a", "missing"])).toBe(1);
      expect(await t.storage.get("seed:a")).toBeUndefined();
    } finally {
      t.dispose();
    }
  });

  test("drives TestClock alarms (Alarms multiplexer), WaitUntil, and Hibernation WebSockets", async () => {
    const fired: Array<{ name: string; at: number; payload: string }> = [];
    const messages: Array<string> = [];
    let bgRan = false;

    const alarms = Alarms.handlers({
      flush: {
        payload: Schema.String,
        handler: (payload, info) =>
          Effect.sync(() => {
            fired.push({ name: info.name, at: info.at, payload });
          }),
      },
    });

    const hibernation = Hibernation.handlers({
      message: Schema.fromJsonString(Schema.Struct({ text: Schema.String })),
      autoResponse: { request: "ping", response: "pong" },
      onMessage: (_ws, msg) =>
        Effect.sync(() => {
          messages.push(msg.text);
        }),
    });

    class ActiveDO extends DurableObject.make({
      alarms,
      hibernation,
      fetch: (req) =>
        Effect.gen(function* () {
          const url = new URL(req.url);
          if (url.pathname === "/schedule") {
            const now = yield* Clock.currentTimeMillis;
            yield* alarms.schedule("flush:1", now + 5000, "batch-a");
            yield* WaitUntil.fork(
              Effect.sync(() => {
                bgRan = true;
              }),
            );
            return Http.json({ scheduled: true });
          }
          return Http.json({ ok: true });
        }),
    }) {}

    const t = DurableObjectTest.make(ActiveDO, { now: 1000 });
    try {
      expect(t.state.getWebSocketAutoResponse()).toEqual({ request: "ping", response: "pong" });

      // Accept WebSocket with tags and deliver frame
      let attachment: unknown;
      const ws: WebSocketLike = {
        send: () => {},
        close: () => {},
        serializeAttachment: (v) => {
          attachment = v;
        },
        deserializeAttachment: () => attachment,
      };
      t.state.acceptWebSocket(ws, ["room:1"]);
      expect(t.state.getWebSockets("room:1")).toEqual([ws]);
      expect(t.state.getTags(ws)).toEqual(["room:1"]);
      await t.instance.webSocketMessage(ws, JSON.stringify({ text: "hello" }));
      expect(messages).toEqual(["hello"]);

      // Schedule alarm at t=6000 and WaitUntil task
      await t.fetch("https://do.internal/schedule");
      await t.drainWaitUntil();
      expect(bgRan).toBe(true);
      expect(await t.storage.getAlarm()).toBe(6000);

      // onlyIfDue returns false before alarm time
      await t.adjust("2 seconds");
      expect(await t.triggerAlarm({ onlyIfDue: true })).toBe(false);
      expect(fired).toEqual([]);

      // Default triggerAlarm advances TestClock to scheduled time and fires alarm!
      expect(await t.triggerAlarm()).toBe(true);
      expect(fired).toEqual([{ name: "flush:1", at: 6000, payload: "batch-a" }]);
      expect(await t.storage.getAlarm()).toBeNull();
      expect(await t.triggerAlarm()).toBe(false);
    } finally {
      t.dispose();
    }
  });

  test("sql: false disables SQLite cleanly", () => {
    class SimpleDO extends DurableObject.make({
      fetch: () => Effect.succeed(Http.json({ ok: true })),
    }) {}
    const t = DurableObjectTest.make(SimpleDO, { sql: false });
    expect(() => t.sql.exec("SELECT 1")).toThrow("SQLite storage is disabled");
    t.dispose();
  });
});
