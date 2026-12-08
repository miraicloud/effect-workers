// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Context, Effect, Layer } from "effect";
import { ServerTiming, WaitUntil, Worker } from "../src/index.ts";
import { Http } from "../src/http.ts";
import { TestExecutionContext, WorkerTest } from "../src/testing.ts";

describe("Http Web Response & CORS helpers", () => {
  test("corsHeaders, preflight, and withCors apply default and custom CORS headers", () => {
    const defaults = Http.corsHeaders();
    expect(defaults["access-control-allow-origin"]).toBe("*");
    expect(defaults["access-control-allow-methods"]).toBe("GET, HEAD, POST, OPTIONS");
    expect(defaults["access-control-allow-headers"]).toBe("authorization, x-api-key, content-type");
    expect(defaults["access-control-expose-headers"]).toBe("*");

    const custom = Http.corsHeaders({
      origin: "https://mirai.cloud",
      methods: "GET, OPTIONS",
      headers: "authorization, range",
      credentials: true,
      maxAge: 600,
    });
    expect(custom["access-control-allow-origin"]).toBe("https://mirai.cloud");
    expect(custom["access-control-allow-credentials"]).toBe("true");
    expect(custom["access-control-max-age"]).toBe("600");

    const pre = Http.preflight({ headers: "authorization, range" });
    expect(pre.status).toBe(204);
    expect(pre.headers.get("access-control-max-age")).toBe("86400");
    expect(pre.headers.get("access-control-allow-headers")).toBe("authorization, range");

    const orig = new Response("ok", { status: 201, headers: { "x-custom": "1" } });
    const withCors = Http.withCors(orig);
    expect(withCors.status).toBe(201);
    expect(withCors.headers.get("x-custom")).toBe("1");
    expect(withCors.headers.get("access-control-allow-origin")).toBe("*");
  });

  test("json, text, errorJson, methodNotAllowed, and headOf produce canonical responses", async () => {
    const j = Http.json({ ok: true }, { status: 201, cors: true, cacheControl: "public, max-age=5", headers: { "x-id": "7" } });
    expect(j.status).toBe(201);
    expect(j.headers.get("content-type")).toBe("application/json; charset=utf-8");
    expect(j.headers.get("cache-control")).toBe("public, max-age=5");
    expect(j.headers.get("access-control-allow-origin")).toBe("*");
    expect(j.headers.get("x-id")).toBe("7");
    expect(await j.json()).toEqual({ ok: true });

    const t = Http.text("boom", { status: 503, headers: { "server-timing": "r2;dur=3" } });
    expect(t.status).toBe(503);
    expect(t.headers.get("content-type")).toBe("text/plain; charset=utf-8");
    expect(t.headers.get("cache-control")).toBe("no-store");
    expect(t.headers.get("server-timing")).toBe("r2;dur=3");
    expect(await t.text()).toBe("boom");

    const e = Http.errorJson(400, "Invalid", "bad param", { details: { field: "id" }, cors: true });
    expect(e.status).toBe(400);
    expect(e.headers.get("cache-control")).toBe("no-store");
    expect(e.headers.get("access-control-allow-origin")).toBe("*");
    expect(await e.json()).toEqual({ _tag: "Invalid", error: "Invalid", message: "bad param", details: { field: "id" } });

    const mna = Http.methodNotAllowed("GET, HEAD, OPTIONS", { cors: true });
    expect(mna.status).toBe(405);
    expect(mna.headers.get("allow")).toBe("GET, HEAD, OPTIONS");
    expect(await mna.json()).toEqual({
      _tag: "MethodNotAllowed",
      error: "MethodNotAllowed",
      message: "Allowed methods: GET, HEAD, OPTIONS",
    });

    const head = Http.headOf(j);
    expect(head.status).toBe(201);
    expect(head.headers.get("x-id")).toBe("7");
    expect(await head.text()).toBe("");
  });
});

describe("ServerTiming.format & ServerTiming.merge", () => {
  test("formats entries and merges upstream headers cleanly", () => {
    const formatted = ServerTiming.format([
      { name: "r2-block", dur: 12.346, desc: "b=4" },
      { name: "l1", desc: "hit" },
    ]);
    expect(formatted).toBe('r2-block;dur=12.35;desc="b=4", l1;desc="hit"');
    expect(ServerTiming.merge(null, undefined, "", "  ")).toBeUndefined();
    expect(ServerTiming.merge("upstream;dur=4", undefined, formatted)).toBe(
      'upstream;dur=4, r2-block;dur=12.35;desc="b=4", l1;desc="hit"',
    );
  });
});

describe("WaitUntil.toCallback & Worker.Entrypoint", () => {
  test("WaitUntil.toCallback schedules promises onto ctx.waitUntil", async () => {
    let completed = false;
    const worker = Worker.make({
      fetch: () =>
        Effect.gen(function* () {
          const waitUntilFn = yield* WaitUntil.toCallback;
          waitUntilFn(
            Promise.resolve().then(() => {
              completed = true;
            }),
          );
          return Http.json({ scheduled: true });
        }),
    });

    const t = WorkerTest.make(worker);
    const res = await t.fetch("https://example.com/");
    expect(res.status).toBe(200);
    await t.drainWaitUntil();
    expect(completed).toBe(true);
  });

  test("worker.Entrypoint delegates fetch, scheduled, and runRpc with stamped env & isolate state", async () => {
    interface TestEnv {
      readonly GREETING: string;
      readonly COUNTER: { inc(): number };
    }
    const TestEnvTag = Worker.env<TestEnv>();

    class Prefix extends Context.Service<Prefix, string>()("test/Prefix") {}

    const cronSeen: string[] = [];
    const worker = Worker.make({
      env: TestEnvTag,
      isolate: Layer.succeed(Prefix, "v2"),
      fetch: () =>
        Effect.gen(function* () {
          const env = yield* TestEnvTag;
          const prefix = yield* Prefix;
          return Http.json({ msg: `${prefix}:${env.GREETING}` });
        }),
      scheduled: (controller) =>
        Effect.sync(() => {
          cronSeen.push(controller.cron);
        }),
    });

    class CustomRpcEntrypoint extends worker.Entrypoint {
      greet(name: string): Promise<string> {
        return this.runRpc(
          Effect.gen(function* () {
            const env = yield* TestEnvTag;
            const prefix = yield* Prefix;
            const n = env.COUNTER.inc();
            return `${prefix}:${env.GREETING}:${name}:${n}`;
          }),
        );
      }
    }

    let count = 0;
    const ctx = new TestExecutionContext();
    const env: TestEnv = {
      GREETING: "hello",
      COUNTER: { inc: () => ++count },
    };
    const instance = new CustomRpcEntrypoint(ctx, env);

    const res = await instance.fetch(new Request("https://example.com/"));
    expect(await res.json()).toEqual({ msg: "v2:hello" });

    expect(await instance.greet("sui")).toBe("v2:hello:sui:1");

    await instance.scheduled!({ cron: "*/2 * * * *", scheduledTime: Date.now() });
    expect(cronSeen).toEqual(["*/2 * * * *"]);
  });
});
