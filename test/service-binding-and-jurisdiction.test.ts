// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Effect, Exit, Schema } from "effect";
import { HttpRouter, HttpServerResponse } from "effect/http";
import {
  Budget,
  BudgetExceeded,
  ServerTiming,
  ServiceBinding,
  ServiceBindingError,
  Worker,
} from "../src/index.ts";
import { DurableObject } from "../src/durable-object.ts";
import { Http, ServiceBinding as HttpServiceBinding } from "../src/http.ts";
import { WorkerTest } from "../src/testing.ts";

describe("Issue #5: DurableObject jurisdiction routing", () => {
  test("DurableObject.namedStub calls ns.jurisdiction(j) before idFromName + get and forwards only locationHint to get", () => {
    const calls: Array<string> = [];
    const makeNs = (scope: string) => ({
      jurisdiction: (j: string) => {
        calls.push(`jurisdiction:${j}`);
        return makeNs(j);
      },
      idFromName: (name: string) => {
        calls.push(`${scope}:idFromName:${name}`);
        return `${scope}:${name}`;
      },
      get: (id: string, opts?: { readonly locationHint?: string }) => {
        calls.push(`${scope}:get:${id}:${JSON.stringify(opts ?? null)}`);
        return { stubId: id, opts };
      },
    });

    const ns = makeNs("default");
    const stubEu = DurableObject.namedStub(ns, "tenant-1", { jurisdiction: "eu" });
    expect(stubEu).toEqual({ stubId: "eu:tenant-1", opts: undefined });

    const stubBoth = DurableObject.namedStub(ns, "tenant-2", { jurisdiction: "eu", locationHint: "weur" });
    expect(stubBoth).toEqual({ stubId: "eu:tenant-2", opts: { locationHint: "weur" } });

    expect(calls).toEqual([
      "jurisdiction:eu",
      "eu:idFromName:tenant-1",
      "eu:get:eu:tenant-1:null",
      "jurisdiction:eu",
      "eu:idFromName:tenant-2",
      'eu:get:eu:tenant-2:{"locationHint":"weur"}',
    ]);
  });

  test("DurableObject.namedStub and DurableObject.stub throw a clear TypeError when jurisdiction is missing on namespace", () => {
    const noJurisdictionNs = {
      idFromName: (name: string) => name,
      get: (id: string) => ({ id }),
    };

    expect(() => DurableObject.namedStub(noJurisdictionNs, "a", { jurisdiction: "eu" })).toThrow(
      'does not support jurisdiction("eu")',
    );

    const Echo = DurableObject.make({
      rpc: {
        ping: { success: Schema.String, handler: () => Effect.succeed("pong") },
      },
    });
    expect(() => DurableObject.stub(noJurisdictionNs, Echo.rpc, "a", { jurisdiction: "fedramp" })).toThrow(
      'does not support jurisdiction("fedramp")',
    );
  });

  test("DurableObject.stub routes RPC calls through jurisdiction + optional locationHint", async () => {
    const Echo = DurableObject.make({
      rpc: {
        who: { success: Schema.String, handler: () => Effect.succeed("eu-instance") },
      },
    });

    const seen: Array<string> = [];
    const instance = new Echo({ storage: {} }, {});
    const ns = {
      jurisdiction: (j: string) => {
        seen.push(`jurisdiction:${j}`);
        return {
          idFromName: (name: string) => {
            seen.push(`id:${name}`);
            return `id:${j}:${name}`;
          },
          get: (id: string, opts?: { readonly locationHint?: string }) => {
            seen.push(`get:${id}:${opts?.locationHint ?? ""}`);
            return instance;
          },
        };
      },
      idFromName: (name: string) => name,
      get: () => instance,
    };

    const client = DurableObject.stub(ns, Echo.rpc, "site-1", { jurisdiction: "eu", locationHint: "weur" });
    expect(await Effect.runPromise(client.who())).toBe("eu-instance");
    expect(seen).toEqual(["jurisdiction:eu", "id:site-1", "get:id:eu:site-1:weur"]);
  });
});

describe("Issue #5: ServiceBinding.fetch & Http.forward", () => {
  test("ServiceBinding is exported from both '.' and './http' and aliased as Http.forward", () => {
    expect(ServiceBinding).toBe(HttpServiceBinding);
    expect(Http.forward).toBe(ServiceBinding.fetch);
  });

  test("accounts for Budget.subrequest, records ServerTiming, merges upstream Server-Timing, and forwards signal", async () => {
    let seenSignalAborted: boolean | undefined;
    const upstream = {
      fetch: async (input: Request | URL | string) => {
        const req = input instanceof Request ? input : new Request(String(input));
        seenSignalAborted = req.signal.aborted;
        return new Response(JSON.stringify({ ok: true, path: new URL(req.url).pathname }), {
          status: 200,
          headers: {
            "content-type": "application/json",
            "server-timing": 'db;dur=3.5;desc="d1"',
          },
        });
      },
    };

    // 1. Raw Worker.make: Budget tracking + merged Server-Timing on returned response
    let usedSubrequests = 0;
    const rawApp = Worker.make({
      subrequests: 2,
      fetch: (request) =>
        Effect.gen(function* () {
          const url = new URL(request.url);
          if (url.pathname === "/exhaust") {
            yield* ServiceBinding.fetch(upstream, "https://svc.internal/1");
            yield* ServiceBinding.fetch(upstream, "https://svc.internal/2");
            const third = yield* Effect.exit(ServiceBinding.fetch(upstream, "https://svc.internal/3"));
            const fail = Exit.isFailure(third)
              ? third.cause.reasons.find((r) => r._tag === "Fail")
              : undefined;
            return Http.json({
              budgetExceeded: fail?._tag === "Fail" && fail.error instanceof BudgetExceeded,
            });
          }
          const ac = new AbortController();
          const res = yield* Http.forward(upstream, "https://svc.internal/data", {
            name: "edge-cache",
            desc: "hop",
            mergeServerTiming: true,
            signal: ac.signal,
          });
          const budget = yield* Budget;
          usedSubrequests = budget.used();
          return res;
        }),
    });

    const t = WorkerTest.make(rawApp);
    const res = await t.fetch("https://gw.internal/data");
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ ok: true, path: "/data" });
    expect(seenSignalAborted).toBe(false);
    expect(usedSubrequests).toBe(1);
    const st = res.headers.get("server-timing");
    expect(st).toContain('db;dur=3.5;desc="d1"');
    expect(st).toContain('edge-cache;dur=0;desc="hop"');

    // Budget exhaustion fails with BudgetExceeded
    const exhaustRes = await t.fetch("https://gw.internal/exhaust");
    expect(await exhaustRes.json()).toEqual({ budgetExceeded: true });

    // 2. Http.serve({ serverTiming: true }) captures upstream + local ServerTiming automatically
    const routes = HttpRouter.add(
      "GET",
      "/proxy",
      Effect.gen(function* () {
        const res = yield* ServiceBinding.fetch(upstream, "https://svc.internal/items", {
          name: "upstream",
          mergeServerTiming: true,
        });
        const body = yield* Effect.promise(() => res.json());
        return HttpServerResponse.jsonUnsafe(body);
      }),
    );
    const routedApp = Worker.make({
      fetch: Http.serve(routes, { serverTiming: true }),
    });
    const t2 = WorkerTest.make(routedApp);
    const r2 = await t2.fetch("https://gw.internal/proxy");
    expect(r2.status).toBe(200);
    const parsedTiming = ServerTiming.parse(r2.headers.get("server-timing"));
    expect(parsedTiming.map((e) => e.name)).toEqual(["db", "upstream"]);
  });

  test("maps transport errors to typed ServiceBindingError and works standalone without Budget", async () => {
    const broken = {
      fetch: async () => {
        throw new Error("connection reset");
      },
    };

    const exit = await Effect.runPromiseExit(
      ServiceBinding.fetch(broken, "https://svc.internal/fail", { name: "control-plane" }),
    );
    expect(Exit.isFailure(exit)).toBe(true);
    if (Exit.isFailure(exit)) {
      const fail = exit.cause.reasons.find((r) => r._tag === "Fail");
      expect(fail?._tag).toBe("Fail");
      if (fail?._tag === "Fail") {
        expect(fail.error).toBeInstanceOf(ServiceBindingError);
        expect((fail.error as ServiceBindingError).service).toBe("control-plane");
        expect((fail.error as ServiceBindingError).reason).toBe("connection reset");
        expect(fail.error.message).toContain("control-plane");
      }
    }
  });
});
