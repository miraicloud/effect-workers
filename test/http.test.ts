// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Context, Effect, Layer, Schema, Stream } from "effect";
import { HttpRouter, HttpServerResponse } from "effect/http";
import { D1Session, Http } from "../src/http.ts";
import { Invocation, IsolateLayerAsyncError, ServerTiming, Worker } from "../src/index.ts";

class NotFound extends Schema.TaggedError<NotFound>()("NotFound", { id: Schema.String }) {}
class Teapot extends Schema.TaggedError<Teapot>()("Teapot", {}) {}

interface TestEnv {
  readonly GREETING: string;
  readonly KV: { get(key: string): string | undefined };
}
const Env = Worker.env<TestEnv>({ GREETING: Schema.String });

const env: TestEnv = { GREETING: "hello", KV: { get: (k) => `kv:${k}` } };

const makeCtx = () => {
  const waits: Array<Promise<unknown>> = [];
  let passedThrough = false;
  return {
    waits,
    get passedThrough() {
      return passedThrough;
    },
    waitUntil: (p: Promise<unknown>) => {
      waits.push(p);
    },
    passThroughOnException: () => {
      passedThrough = true;
    },
  };
};

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const readAll = async (res: Response): Promise<string> => res.text();

describe("Http.serve", () => {
  test("compiles the router synchronously at Worker.make and serves routes", async () => {
    let compiled = 0;
    const Routes = HttpRouter.addAll(
      Effect.sync(() => {
        compiled++;
        return [
          HttpRouter.route("GET", "/hello/:name", Effect.gen(function* () {
            const { name } = yield* HttpRouter.schemaPathParams(Schema.Struct({ name: Schema.String }));
            const { GREETING } = yield* Env;
            const inv = yield* Invocation;
            return HttpServerResponse.text(`${GREETING} ${name} #${inv.kind}`);
          })),
        ] as const;
      }),
    );
    const app = Worker.make({ env: Env, fetch: Http.serve(Routes) });
    expect(compiled).toBe(1); // before any request

    const res = await app.fetch(new Request("https://w.test/hello/ada"), env, makeCtx());
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("hello ada #fetch");
    const missing = await app.fetch(new Request("https://w.test/nope"), env, makeCtx());
    expect(missing.status).toBe(404);
    expect(compiled).toBe(1);
  });

  test("a route layer that suspends on async work fails compilation with IsolateLayerAsyncError", () => {
    const Slow = HttpRouter.addAll(
      Effect.promise(() => Promise.resolve([HttpRouter.route("GET", "/", HttpServerResponse.text("x"))] as const)).pipe(
        Effect.withSpan("fetch-routes"),
      ),
    );
    let error: unknown;
    try {
      Worker.make({ fetch: Http.serve(Slow) });
    } catch (e) {
      error = e;
    }
    expect(error).toBeInstanceOf(IsolateLayerAsyncError);
    expect(error).toMatchObject({ layer: "Http.serve", operation: "fetch-routes" });
  });

  test("request.signal abort interrupts the handler fiber", async () => {
    let interrupted = false;
    let started!: () => void;
    const running = new Promise<void>((resolve) => (started = resolve));
    const Routes = HttpRouter.addAll([
      HttpRouter.route("GET", "/hang", Effect.gen(function* () {
        started();
        return yield* Effect.never;
      }).pipe(Effect.onInterrupt(() => Effect.sync(() => (interrupted = true))))),
    ]);
    const app = Worker.make({ fetch: Http.serve(Routes) });
    const controller = new AbortController();
    const pending = app.fetch(new Request("https://w.test/hang", { signal: controller.signal }), {}, makeCtx());
    await running;
    controller.abort();
    const res = await pending;
    expect(interrupted).toBe(true);
    expect(res.status).toBe(499);
  });

  test("Stream bodies run with the request context (Env, Invocation): effect@4.1.5 bug fixed", async () => {
    const Routes = HttpRouter.addAll([
      HttpRouter.route("GET", "/sse", Effect.gen(function* () {
        const own = (yield* Invocation).id;
        const body = Stream.fromIterable([1, 2, 3]).pipe(
          Stream.mapEffect((n) =>
            Effect.gen(function* () {
              const { KV } = yield* Env; // stamped binding used from the body fiber
              const inv = yield* Invocation;
              return encoder.encode(`data: ${KV.get(String(n))} same=${inv.id === own}\n`);
            })
          ),
        );
        return yield* Http.stream(body, { contentType: "text/event-stream" });
      })),
    ]);
    const app = Worker.make({ env: Env, fetch: Http.serve(Routes) });
    const res = await app.fetch(new Request("https://w.test/sse"), env, makeCtx());
    expect(res.headers.get("content-type")).toBe("text/event-stream");
    expect(await readAll(res)).toBe("data: kv:1 same=true\ndata: kv:2 same=true\ndata: kv:3 same=true\n");
  });

  test("two-phase scope: handler scope closes at headers, onBodyEnd fires after a Stream drains", async () => {
    const events: string[] = [];
    const Routes = HttpRouter.addAll([
      HttpRouter.route("GET", "/s", Effect.gen(function* () {
        yield* Effect.addFinalizer(() => Effect.sync(() => events.push("handler-scope-closed")));
        yield* Http.onBodyEnd(() => Effect.sync(() => events.push("body-end")));
        const body = Stream.fromIterable(["a", "b"]).pipe(
          Stream.tap((chunk) => Effect.sync(() => events.push(`chunk:${chunk}`))),
          Stream.map((s) => encoder.encode(s)),
        );
        return HttpServerResponse.stream(body);
      })),
    ]);
    const app = Worker.make({ fetch: Http.serve(Routes) });
    const res = await app.fetch(new Request("https://w.test/s"), {}, makeCtx());
    expect(events[0]).toBe("handler-scope-closed");
    expect(events).not.toContain("body-end");
    expect(await res.text()).toBe("ab");
    expect(events).toEqual(["handler-scope-closed", "chunk:a", "chunk:b", "body-end"]);
  });

  test("raw ReadableStream (Http.r2Response): hook fires only after the body is drained", async () => {
    const events: string[] = [];
    const chunks = ["hello ", "r2 ", "world"];
    const makeBody = () =>
      new ReadableStream<Uint8Array>({
        pull(controller) {
          const next = chunks.shift();
          if (next === undefined) controller.close();
          else controller.enqueue(encoder.encode(next));
        },
      });
    const Routes = HttpRouter.addAll([
      HttpRouter.route("GET", "/media", Effect.gen(function* () {
        yield* Effect.addFinalizer(() => Effect.sync(() => events.push("handler-scope-closed")));
        yield* Http.onBodyEnd((exit) => Effect.sync(() => events.push(`body-end:${exit._tag}`)));
        return Http.r2Response({
          size: 15,
          httpEtag: "\"abc\"",
          httpMetadata: { contentType: "text/plain" },
          body: makeBody(),
        });
      })),
    ]);
    const app = Worker.make({ fetch: Http.serve(Routes) });
    const res = await app.fetch(new Request("https://w.test/media"), {}, makeCtx());
    expect(res.status).toBe(200);
    expect(res.headers.get("content-length")).toBe("15");
    expect(res.headers.get("etag")).toBe("\"abc\"");
    expect(res.headers.get("content-type")).toBe("text/plain");
    expect(events).toEqual(["handler-scope-closed"]);

    const reader = res.body!.getReader();
    let text = "";
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      text += decoder.decode(value);
      expect(events).toEqual(["handler-scope-closed"]); // not yet: body still being read
    }
    expect(text).toBe("hello r2 world");
    await Promise.resolve();
    expect(events).toEqual(["handler-scope-closed", "body-end:Success"]);
  });

  test("Http.r2Response maps ranges to 206 + Content-Range and bodiless objects to 304", () => {
    const body = new ReadableStream<Uint8Array>();
    const partial = Http.r2Response({ size: 100, etag: "e1", range: { offset: 10, length: 20 }, body });
    expect(partial.status).toBe(206);
    expect(partial.headers["content-range"]).toBe("bytes 10-29/100");
    expect(partial.headers["content-length"]).toBe("20");
    expect(partial.headers.etag).toBe("\"e1\"");
    const suffix = Http.r2Response({ size: 100, range: { suffix: 10 }, body });
    expect(suffix.headers["content-range"]).toBe("bytes 90-99/100");
    expect(Http.r2Response({ size: 100 }).status).toBe(304);
  });

  test("errors table renders application/problem+json; defects become a problem 500", async () => {
    const Routes = HttpRouter.addAll([
      HttpRouter.route("GET", "/missing/:id", Effect.gen(function* () {
        const { id } = yield* HttpRouter.schemaPathParams(Schema.Struct({ id: Schema.String }));
        return yield* new NotFound({ id });
      })),
      HttpRouter.route("GET", "/teapot", Effect.fail(new Teapot())),
      HttpRouter.route("GET", "/boom", Effect.die(new Error("secret internals"))),
    ]);
    const app = Worker.make({
      fetch: Http.serve(Routes, {
        errors: { NotFound: { status: 404, detail: (e: NotFound) => `no product ${e.id}` }, Teapot: 418 },
      }),
      logger: false,
    });
    const nf = await app.fetch(new Request("https://w.test/missing/p1"), {}, makeCtx());
    expect(nf.status).toBe(404);
    expect(nf.headers.get("content-type")).toBe("application/problem+json");
    expect(await nf.json()).toEqual({ type: "about:blank", title: "NotFound", status: 404, detail: "no product p1" });

    const tp = await app.fetch(new Request("https://w.test/teapot"), {}, makeCtx());
    expect(tp.status).toBe(418);
    expect(await tp.json()).toEqual({ type: "about:blank", title: "Teapot", status: 418 });

    const boom = await app.fetch(new Request("https://w.test/boom"), {}, makeCtx());
    expect(boom.status).toBe(500);
    const text = await boom.text();
    expect(JSON.parse(text)).toEqual({ type: "about:blank", title: "Internal Server Error", status: 500 });
    expect(text).not.toContain("secret");
  });

  test('onDefect: "passThrough" calls ctx.passThroughOnException() and rethrows', async () => {
    const app = Worker.make({
      fetch: Http.handler(Effect.die(new Error("kaput")), { onDefect: "passThrough" }),
      logger: false,
    });
    const ctx = makeCtx();
    await expect(app.fetch(new Request("https://w.test/"), {}, ctx)).rejects.toThrow("kaput");
    expect(ctx.passedThrough).toBe(true);
  });

  test("serverTiming emits the invocation's Server-Timing metrics", async () => {
    const app = Worker.make({
      fetch: Http.handler(
        Effect.gen(function* () {
          yield* ServerTiming.record("db", 12.5, "products");
          return HttpServerResponse.text("ok");
        }),
        { serverTiming: true },
      ),
    });
    const res = await app.fetch(new Request("https://w.test/"), {}, makeCtx());
    expect(res.headers.get("server-timing")).toBe("db;dur=12.5;desc=\"products\"");
  });

  test("Http.handler accepts plain Web Responses", async () => {
    const app = Worker.make({ fetch: Http.handler(Effect.succeed(new Response("raw", { status: 201 }))) });
    const res = await app.fetch(new Request("https://w.test/"), {}, makeCtx());
    expect(res.status).toBe(201);
    expect(await res.text()).toBe("raw");
  });

  test("Http.lazy defers router compilation until first call and caches it across invocations", async () => {
    let compiled = 0;
    const Routes = HttpRouter.addAll(
      Effect.sync(() => {
        compiled++;
        return [
          HttpRouter.route("GET", "/item/:id", Effect.gen(function* () {
            const { id } = yield* HttpRouter.schemaPathParams(Schema.Struct({ id: Schema.String }));
            const { GREETING } = yield* Env;
            return HttpServerResponse.text(`${GREETING}:${id}`);
          })),
        ] as const;
      }),
    );
    const router = Http.lazy(Routes);
    const app = Worker.make({
      env: Env,
      fetch: (req) => {
        if (new URL(req.url).pathname === "/healthz") return Effect.succeed(Http.text("ok"));
        return router(req);
      },
    });

    expect(compiled).toBe(0);
    const health = await app.fetch(new Request("https://w.test/healthz"), env, makeCtx());
    expect(health.status).toBe(200);
    expect(compiled).toBe(0);

    const first = await app.fetch(new Request("https://w.test/item/1"), env, makeCtx());
    expect(await first.text()).toBe("hello:1");
    expect(compiled).toBe(1);

    const second = await app.fetch(new Request("https://w.test/item/2"), { ...env, GREETING: "hi" }, makeCtx());
    expect(await second.text()).toBe("hi:2");
    expect(compiled).toBe(1);
  });
});

describe("D1Session.middleware", () => {
  test("reads the inbound bookmark and emits the session's latest bookmark", async () => {
    const opened: string[] = [];
    const db = {
      withSession: (constraint?: string) => {
        opened.push(constraint ?? "");
        return { getBookmark: () => "bm-0002" };
      },
    };
    class Db extends Context.Service<Db, typeof db>()("test/Db") {}
    const Routes = HttpRouter.addAll([
      HttpRouter.route("POST", "/write", Effect.gen(function* () {
        yield* D1Session.session(yield* Db);
        return HttpServerResponse.text("written");
      })),
    ]);
    const app = Worker.make({
      isolate: Layer.succeed(Db, db),
      fetch: Http.serve(Routes, { middleware: D1Session.middleware() }),
    });
    const first = await app.fetch(new Request("https://w.test/write", { method: "POST" }), {}, makeCtx());
    expect(first.headers.get("x-d1-bookmark")).toBe("bm-0002");
    const second = await app.fetch(
      new Request("https://w.test/write", { method: "POST", headers: { "x-d1-bookmark": "bm-0001" } }),
      {},
      makeCtx(),
    );
    expect(second.status).toBe(200);
    const junk = await app.fetch(
      new Request("https://w.test/write", { method: "POST", headers: { "x-d1-bookmark": "bad bookmark\"" } }),
      {},
      makeCtx(),
    );
    expect(junk.status).toBe(200);
    expect(opened).toEqual(["first-unconstrained", "bm-0001", "first-unconstrained"]);
  });
});

describe("Http auth and WebSocket helpers", () => {
  test("timingSafeEqual, bearerToken, and verifySecret enforce constant-time fail-closed auth", () => {
    expect(Http.timingSafeEqual("secret-123", "secret-123")).toBe(true);
    expect(Http.timingSafeEqual("secret-123", "secret-124")).toBe(false);
    expect(Http.timingSafeEqual("short", "much-longer-secret")).toBe(false);
    expect(Http.timingSafeEqual("", "")).toBe(true);

    expect(Http.bearerToken(new Request("https://w.test/", { headers: { Authorization: "Bearer tok-abc" } }))).toBe(
      "tok-abc",
    );
    expect(Http.bearerToken(new Request("https://w.test/", { headers: { Authorization: "bearer   tok-xyz  " } }))).toBe(
      "tok-xyz",
    );
    expect(Http.bearerToken(new Request("https://w.test/", { headers: { Authorization: "Basic abc" } }))).toBeUndefined();
    expect(Http.bearerToken(new Request("https://w.test/"))).toBeUndefined();

    const longSecret = "a".repeat(32);
    expect(Http.verifySecret(longSecret, longSecret, 32)).toBe(true);
    expect(Http.verifySecret(longSecret, "short", 32)).toBe(false);
    expect(Http.verifySecret(null, longSecret, 32)).toBe(false);
    expect(Http.verifySecret(longSecret, undefined, 32)).toBe(false);
  });

  test("isWebSocketUpgrade, upgradeWebSocket, and frameToBytes", () => {
    expect(Http.isWebSocketUpgrade(new Request("https://w.test/", { headers: { Upgrade: "WebSocket" } }))).toBe(true);
    expect(Http.isWebSocketUpgrade(new Request("https://w.test/"))).toBe(false);

    const ab = new Uint8Array([1, 2, 3, 4]).buffer;
    expect(Array.from(Http.frameToBytes(ab)!)).toEqual([1, 2, 3, 4]);
    expect(Array.from(Http.frameToBytes(new Uint8Array(ab, 1, 2))!)).toEqual([2, 3]);
    expect(Http.frameToBytes("text-frame")).toBeUndefined();

    const prevPair = (globalThis as { WebSocketPair?: unknown }).WebSocketPair;
    let accepted = false;
    const fakeClient = { role: "client" };
    const fakeServer = {
      role: "server",
      binaryType: "blob",
      accept: () => {
        accepted = true;
      },
    };
    const OrigResponse = globalThis.Response;
    class FakeWebSocketPair {
      0 = fakeClient;
      1 = fakeServer;
    }
    class FakeResponse {
      readonly status: number;
      readonly webSocket: unknown;
      readonly headers: Headers;
      constructor(_body: unknown, init?: { status?: number; webSocket?: unknown; headers?: Headers }) {
        this.status = init?.status ?? 200;
        this.webSocket = init?.webSocket;
        this.headers = new Headers(init?.headers);
      }
    }
    try {
      (globalThis as { WebSocketPair?: unknown }).WebSocketPair = FakeWebSocketPair;
      (globalThis as unknown as { Response: unknown }).Response = FakeResponse;
      const upgraded = Http.upgradeWebSocket({ headers: { "sec-websocket-protocol": "mcsp-ack" } });
      expect(accepted).toBe(true);
      expect(fakeServer.binaryType).toBe("arraybuffer");
      expect(upgraded.client as unknown).toBe(fakeClient);
      expect(upgraded.server as unknown).toBe(fakeServer);
      expect(upgraded.response.status).toBe(101);
      expect((upgraded.response as unknown as { webSocket: unknown }).webSocket).toBe(fakeClient);
      expect(upgraded.response.headers.get("sec-websocket-protocol")).toBe("mcsp-ack");
    } finally {
      (globalThis as { WebSocketPair?: unknown }).WebSocketPair = prevPair;
      (globalThis as unknown as { Response: unknown }).Response = OrigResponse;
    }
  });
});
