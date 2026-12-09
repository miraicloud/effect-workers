// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Clock, Context, Effect, Layer, Option, Schema } from "effect";
import { WaitUntil } from "../src/index.ts";
import { Alarms, DurableObject, DurableObjectState, Hibernation, type WebSocketLike } from "../src/durable-object.ts";
import { Http } from "../src/http.ts";
import { DurableObjectTest, TestWebSocket } from "../src/testing.ts";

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
    expect(() => t.storage.transactionSync(() => 1)).toThrow("SQLite storage is disabled");
    t.dispose();
  });
});

describe("Issue #7: DurableObjectStorageLike.transactionSync and TestDurableObjectStorage", () => {
  test("commits atomically, rolls back on thrown error or SQL constraint error, and supports nested savepoints", async () => {
    class QuorumDO extends DurableObject.make({
      name: "QuorumDO",
      object: Layer.effectDiscard(
        Effect.gen(function* () {
          const state = yield* DurableObjectState;
          state.storage.sql.exec(`
            CREATE TABLE IF NOT EXISTS votes (id INTEGER PRIMARY KEY, voter TEXT NOT NULL UNIQUE);
            CREATE TABLE IF NOT EXISTS watermarks (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
            INSERT OR IGNORE INTO watermarks (key, value) VALUES ('committed', 0);
          `);
        }),
      ),
      rpc: {
        recordBatch: {
          payload: Schema.Struct({
            voters: Schema.Array(Schema.String),
            failAfterInsert: Schema.optional(Schema.Boolean),
          }),
          success: Schema.Number,
          handler: ({ voters, failAfterInsert }) =>
            Effect.gen(function* () {
              const state = yield* DurableObjectState;
              return state.storage.transactionSync(() => {
                for (const voter of voters) {
                  state.storage.sql.exec("INSERT INTO votes (voter) VALUES (?)", voter);
                }
                const count = Number(state.storage.sql.exec("SELECT COUNT(*) AS n FROM votes").toArray()[0]!.n);
                state.storage.sql.exec("UPDATE watermarks SET value = ? WHERE key = 'committed'", count);
                if (failAfterInsert) {
                  throw new Error("quorum aborted");
                }
                return count;
              });
            }),
        },
        nestedPartialRollback: {
          success: Schema.Array(Schema.String),
          handler: () =>
            Effect.gen(function* () {
              const state = yield* DurableObjectState;
              return state.storage.transactionSync(() => {
                state.storage.sql.exec("INSERT INTO votes (voter) VALUES (?)", "outer-1");
                try {
                  state.storage.transactionSync(() => {
                    state.storage.sql.exec("INSERT INTO votes (voter) VALUES (?)", "inner-rolled-back");
                    throw new Error("inner failure");
                  });
                } catch {
                  // Outer catches inner failure; inner savepoint must roll back while outer continues.
                }
                state.storage.transactionSync(() => {
                  state.storage.sql.exec("INSERT INTO votes (voter) VALUES (?)", "inner-committed");
                });
                return state.storage.sql
                  .exec("SELECT voter FROM votes ORDER BY id ASC")
                  .toArray()
                  .map((r) => String(r.voter));
              });
            }),
        },
      },
    }) {}

    const t = DurableObjectTest.make(QuorumDO);
    try {
      const stub = DurableObject.stub(t.instance, QuorumDO.rpc);

      // Atomic commit succeeds and returns typed value
      expect(await Effect.runPromise(stub.recordBatch({ voters: ["node-a", "node-b"] }))).toBe(2);
      expect(Number(t.sql.exec("SELECT value FROM watermarks WHERE key = 'committed'").one().value)).toBe(2);

      // Throwing midway rolls back BOTH votes insert AND watermark update
      const failed = await t.instance.recordBatch({ voters: ["node-c"], failAfterInsert: true });
      expect(failed._tag).toBe("Defect");
      expect(failed._tag === "Defect" && failed.message).toContain("quorum aborted");
      expect(t.sql.exec("SELECT voter FROM votes ORDER BY id ASC").toArray()).toEqual([
        { voter: "node-a" },
        { voter: "node-b" },
      ]);
      expect(Number(t.sql.exec("SELECT value FROM watermarks WHERE key = 'committed'").one().value)).toBe(2);

      // SQLite UNIQUE constraint violation midway rolls back earlier insert in the same transaction
      const dup = await t.instance.recordBatch({ voters: ["node-d", "node-a"] });
      expect(dup._tag).toBe("Defect");
      expect(t.sql.exec("SELECT voter FROM votes ORDER BY id ASC").toArray()).toEqual([
        { voter: "node-a" },
        { voter: "node-b" },
      ]);

      // Nested savepoints: caught inner throw rolls back only inner writes; outer + second inner commit
      expect(await Effect.runPromise(stub.nestedPartialRollback())).toEqual([
        "node-a",
        "node-b",
        "outer-1",
        "inner-committed",
      ]);

      // Uncaught nested throw rolls back BOTH outer and inner writes
      expect(() =>
        t.storage.transactionSync(() => {
          t.sql.exec("INSERT INTO votes (voter) VALUES (?)", "outer-uncaught");
          t.storage.transactionSync(() => {
            t.sql.exec("INSERT INTO votes (voter) VALUES (?)", "inner-uncaught");
            throw new Error("boom");
          });
        }),
      ).toThrow("boom");
      expect(t.sql.exec("SELECT voter FROM votes ORDER BY id ASC").toArray()).toEqual([
        { voter: "node-a" },
        { voter: "node-b" },
        { voter: "outer-1" },
        { voter: "inner-committed" },
      ]);

      // Async closure returning a Promise is rejected and rolled back (matching workerd)
      expect(() =>
        t.storage.transactionSync(async () => {
          t.sql.exec("INSERT INTO votes (voter) VALUES (?)", "async-should-rollback");
          return 1;
        }),
      ).toThrow(TypeError);
      expect(t.sql.exec("SELECT voter FROM votes WHERE voter = 'async-should-rollback'").toArray()).toEqual([]);

      // Subsequent transaction after rollback still commits cleanly
      const added = t.storage.transactionSync(() => {
        t.sql.exec("INSERT INTO votes (voter) VALUES (?)", "after-rollback");
        return 1;
      });
      expect(added).toBe(1);
      expect(t.sql.exec("SELECT voter FROM votes WHERE voter = 'after-rollback'").toArray()).toEqual([
        { voter: "after-rollback" },
      ]);
    } finally {
      t.dispose();
    }
  });

  test("preserves transactional rollback when using DurableObjectTest.sqlite() as custom sql option", () => {
    class DummyDO extends DurableObject.make({}) {}
    const customSqlite = DurableObjectTest.sqlite();
    const t = DurableObjectTest.make(DummyDO, { sql: customSqlite });
    try {
      t.sql.exec("CREATE TABLE items (name TEXT NOT NULL)");
      expect(() =>
        t.storage.transactionSync(() => {
          t.sql.exec("INSERT INTO items (name) VALUES (?)", "rolled-back");
          throw new Error("abort");
        }),
      ).toThrow("abort");
      expect(t.sql.exec("SELECT name FROM items").toArray()).toEqual([]);
    } finally {
      customSqlite.close();
      t.dispose();
    }
  });
});

describe("Issue #9: TestWebSocket, connectWebSocket, and sendWebSocketMessage", () => {
  test("TestWebSocket records sent frames, close details, readyState, and structured-cloned attachments", () => {
    const ws = new TestWebSocket({ attachment: { user: "alice", nested: [1, 2] } });
    expect(ws.readyState).toBe(1);
    expect(ws.closed).toBeUndefined();
    expect(ws.sent).toEqual([]);

    const read1 = ws.deserializeAttachment() as { user: string; nested: Array<number> };
    expect(read1).toEqual({ user: "alice", nested: [1, 2] });
    read1.nested.push(99);
    // Mutation of deserialized object does not corrupt stored attachment
    expect(ws.deserializeAttachment()).toEqual({ user: "alice", nested: [1, 2] });

    ws.send("hello");
    ws.send(new Uint8Array([1, 2, 3]));
    expect(ws.sent).toEqual(["hello", new Uint8Array([1, 2, 3])]);
    ws.clearSent();
    expect(ws.sent).toEqual([]);

    ws.close(1000, "done");
    expect(ws.readyState).toBe(3);
    expect(ws.closed).toEqual({ code: 1000, reason: "done" });
    // First close wins
    ws.close(1001, "ignored");
    expect(ws.closed).toEqual({ code: 1000, reason: "done" });

    // Unset attachment returns null (matching workerd)
    const empty = DurableObjectTest.webSocket();
    expect(empty.deserializeAttachment()).toBeNull();
  });

  test("connectWebSocket drives Hibernation text/JSON fan-out, autoResponse, close cleanup, and error", async () => {
    const errors: Array<string> = [];

    const Member = Schema.Struct({ user: Schema.String });
    const Frame = Schema.fromJsonString(Schema.Struct({ text: Schema.String }));

    class ChatRoomDO extends DurableObject.make({
      hibernation: Hibernation.handlers({
        message: Frame,
        attachment: Member,
        autoResponse: { request: "ping", response: "pong" },
        onMessage: (_ws, msg, { attachment, getWebSockets }) =>
          Effect.gen(function* () {
            const me = yield* attachment;
            const sender = Option.match(me, { onNone: () => "anon", onSome: (m) => m.user });
            for (const peer of getWebSockets("room:1")) {
              peer.send(`${sender}: ${msg.text}`);
            }
          }),
        onClose: (ws, event, { attachment, getWebSockets, state }) =>
          Effect.gen(function* () {
            const me = yield* attachment;
            const user = Option.match(me, { onNone: () => "anon", onSome: (m) => m.user });
            // Remaining sockets exclude the closed socket
            for (const peer of getWebSockets("room:1")) {
              peer.send(`left:${user}:${event.code}`);
            }
            // Attachment and state remain accessible during onClose
            expect(ws.deserializeAttachment()).toEqual({ user });
            expect(state.getWebSockets("room:1").includes(ws)).toBe(false);
          }),
        onError: (_ws, err, { attachment }) =>
          Effect.gen(function* () {
            const me = yield* attachment;
            const user = Option.match(me, { onNone: () => "anon", onSome: (m) => m.user });
            errors.push(`${user}:${String(err)}`);
          }),
      }),
    }) {}

    const t = DurableObjectTest.make(ChatRoomDO);
    try {
      const alice = t.connectWebSocket({ tags: ["room:1"], attachment: { user: "alice" } });
      const bob = t.connectWebSocket({ tags: ["room:1"], attachment: { user: "bob" } });
      expect(t.state.getWebSockets("room:1")).toEqual([alice.ws, bob.ws]);
      expect(t.state.getTags(alice.ws)).toEqual(["room:1"]);

      // autoResponse replies without invoking onMessage
      await alice.send("ping");
      expect(alice.sent).toEqual(["pong"]);
      expect(bob.sent).toEqual([]);
      alice.clearSent();

      // sendJson delivers JSON text frame and fans out via non-optional getWebSockets
      await alice.sendJson({ text: "hello" });
      expect(alice.sent).toEqual(["alice: hello"]);
      expect(bob.sent).toEqual(["alice: hello"]);

      // Invalid frame closes socket with 1007 and removes it from getWebSockets()
      const bad = t.connectWebSocket({ tags: ["room:1"], attachment: { user: "bad" } });
      await bad.send("not-json");
      expect(bad.closed).toEqual({ code: 1007, reason: "Invalid message" });
      expect(t.state.getWebSockets("room:1")).toEqual([alice.ws, bob.ws]);

      // error() drives webSocketError
      await alice.error("reset");
      expect(errors).toEqual(["alice:reset"]);

      // close() removes alice from getWebSockets before invoking onClose, so bob gets notified
      await alice.close(1000, "bye");
      expect(alice.closed).toEqual({ code: 1000, reason: "bye" });
      expect(t.state.getWebSockets("room:1")).toEqual([bob.ws]);
      expect(bob.sent).toEqual(["alice: hello", "left:alice:1000"]);
    } finally {
      t.dispose();
    }
  });

  test("connectWebSocket.send and sendWebSocketMessage slice Uint8Array / subviews to ArrayBuffer cleanly under TS 5.9", async () => {
    const receivedBytes: Array<Array<number>> = [];

    class BinaryDO extends DurableObject.make({
      hibernation: Hibernation.handlers({
        message: Schema.instanceOf(ArrayBuffer),
        onMessage: (ws, buf) =>
          Effect.sync(() => {
            const bytes = [...new Uint8Array(buf)];
            receivedBytes.push(bytes);
            ws.send(new Uint8Array(bytes.map((b) => b + 1)));
          }),
      }),
    }) {}

    const t = DurableObjectTest.make(BinaryDO);
    try {
      const client = t.connectWebSocket({ tags: ["bin"] });

      // Direct Uint8Array (TS 5.9 Uint8Array<ArrayBufferLike>) — no manual slicing or cast
      const full: Uint8Array = new Uint8Array([10, 20, 30]);
      await client.send(full);

      // Subview with non-zero byteOffset — must slice only the view window
      const backing = new Uint8Array([0, 1, 2, 3, 4, 5]);
      const subview = backing.subarray(2, 5);
      await client.send(subview);

      // Standalone TestWebSocket + harness.sendWebSocketMessage
      const manual = new TestWebSocket();
      t.state.acceptWebSocket(manual, ["bin"]);
      await t.sendWebSocketMessage(manual, new Uint8Array([7, 8]));

      expect(receivedBytes).toEqual([
        [10, 20, 30],
        [2, 3, 4],
        [7, 8],
      ]);
      expect(client.sent).toEqual([new Uint8Array([11, 21, 31]), new Uint8Array([3, 4, 5])]);
      expect(manual.sent).toEqual([new Uint8Array([8, 9])]);
    } finally {
      t.dispose();
    }
  });
});
