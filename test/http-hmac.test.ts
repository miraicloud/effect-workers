// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Clock, Effect, Exit, Redacted, Schema, Scope } from "effect";
import { TestClock } from "effect/testing";
import { Worker } from "../src/index.ts";
import { HmacAuthError, Http } from "../src/http.ts";
import { WorkerTest } from "../src/testing.ts";

const TenantContext = Schema.Struct({
  tenantId: Schema.String,
  role: Schema.Literals(["admin", "member"]),
  scopes: Schema.Array(Schema.String),
});

const runWithTestClock = async <A, E>(
  fn: (clock: TestClock.TestClock) => Effect.Effect<A, E>,
  initialMs = 1_700_000_000_000,
): Promise<Exit.Exit<A, E>> => {
  const scope = Scope.makeUnsafe();
  const clock = Effect.runSync(Effect.provideService(TestClock.make(), Scope.Scope, scope));
  await Effect.runPromise(clock.setTime(initialMs));
  return Effect.runPromiseExit(Effect.provideService(fn(clock), Clock.Clock, clock as Clock.Clock));
};

const extractFail = <A, E>(exit: Exit.Exit<A, E>): E | undefined => {
  if (Exit.isSuccess(exit)) return undefined;
  const fail = exit.cause.reasons.find((r) => r._tag === "Fail");
  return fail && fail._tag === "Fail" ? fail.error : undefined;
};

describe("Issue #4: Web Crypto HMAC-SHA256 signed payload/header auth helpers", () => {
  test("signs and verifies payloads with string, Redacted, Uint8Array, and rotated secret arrays", async () => {
    const payload = { tenantId: "org_42", role: "admin" as const, scopes: ["read", "write"] };
    const strSecret = "super-secret-signing-key-v1";
    const redactedSecret = Redacted.make("super-secret-signing-key-v2");
    const rawSecret = new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);

    const exit = await runWithTestClock(() =>
      Effect.gen(function* () {
        const t1 = yield* Http.signHmacPayload(TenantContext, payload, strSecret, { ttl: "1 minute" });
        const t2 = yield* Http.signHmacPayload(TenantContext, payload, redactedSecret, { ttl: "1 minute" });
        const t3 = yield* Http.signHmacPayload(TenantContext, payload, rawSecret, { ttl: "1 minute" });

        expect(t1.split(".")).toHaveLength(2);

        const v1 = yield* Http.verifyHmacPayload(TenantContext, t1, strSecret);
        const v2 = yield* Http.verifyHmacPayload(TenantContext, t2, [strSecret, redactedSecret]);
        const v3 = yield* Http.verifyHmacPayload(TenantContext, t3, [strSecret, rawSecret]);
        // Key rotation: token signed by old key verifies when new key is first in list
        const rotated = yield* Http.verifyHmacPayload(TenantContext, t1, [redactedSecret, strSecret]);

        return { v1, v2, v3, rotated };
      }),
    );

    expect(Exit.isSuccess(exit)).toBe(true);
    if (Exit.isSuccess(exit)) {
      expect(exit.value.v1).toEqual(payload);
      expect(exit.value.v2).toEqual(payload);
      expect(exit.value.v3).toEqual(payload);
      expect(exit.value.rotated).toEqual(payload);
    }
  });

  test("enforces ttl expiry, maxAge, NotYetValid, and maxSkew deterministically via TestClock", async () => {
    const payload = { tenantId: "org_1", role: "member" as const, scopes: ["read"] };
    const secret = "clock-test-secret";

    const exit = await runWithTestClock((clock) =>
      Effect.gen(function* () {
        const tokenWithTtl = yield* Http.signHmacPayload(TenantContext, payload, secret, { ttl: "60 seconds" });
        const tokenNoTtl = yield* Http.signHmacPayload(TenantContext, payload, secret);

        // At +59s: still valid
        yield* clock.adjust("59 seconds");
        const stillValid = yield* Http.verifyHmacPayload(TenantContext, tokenWithTtl, secret);
        expect(stillValid).toEqual(payload);

        // At +61s: expired without skew, valid with 5s maxSkew
        yield* clock.adjust("2 seconds");
        const expiredExit = yield* Effect.exit(Http.verifyHmacPayload(TenantContext, tokenWithTtl, secret));
        expect(extractFail(expiredExit)?.reason).toBe("Expired");

        const withinSkew = yield* Http.verifyHmacPayload(TenantContext, tokenWithTtl, secret, { maxSkew: "5 seconds" });
        expect(withinSkew).toEqual(payload);

        // Beyond maxSkew (+66s): expired even with 5s maxSkew
        yield* clock.adjust("5 seconds");
        const beyondSkew = yield* Effect.exit(
          Http.verifyHmacPayload(TenantContext, tokenWithTtl, secret, { maxSkew: "5 seconds" }),
        );
        expect(extractFail(beyondSkew)?.reason).toBe("Expired");

        // maxAge check on token without ttl (now is +66s)
        const tooOld = yield* Effect.exit(
          Http.verifyHmacPayload(TenantContext, tokenNoTtl, secret, { maxAge: "30 seconds" }),
        );
        expect(extractFail(tooOld)?.reason).toBe("Expired");
        const okMaxAge = yield* Http.verifyHmacPayload(TenantContext, tokenNoTtl, secret, { maxAge: "2 minutes" });
        expect(okMaxAge).toEqual(payload);

        // NotYetValid: sign at future time, then verify with clock behind
        const futureToken = yield* Http.signHmacPayload(TenantContext, payload, secret, { ttl: "5 minutes" });
        yield* clock.setTime(1_700_000_000_000 + 60_000); // 6s behind futureToken's iat (+66s)
        const futureExit = yield* Effect.exit(Http.verifyHmacPayload(TenantContext, futureToken, secret));
        expect(extractFail(futureExit)?.reason).toBe("NotYetValid");

        const futureWithinSkew = yield* Http.verifyHmacPayload(TenantContext, futureToken, secret, {
          maxSkew: "10 seconds",
        });
        expect(futureWithinSkew).toEqual(payload);
      }),
    );

    expect(Exit.isSuccess(exit)).toBe(true);
  });

  test("rejects tampered tokens, malformed inputs, schema mismatches, and empty secrets with typed HmacAuthError", async () => {
    const payload = { tenantId: "org_9", role: "member" as const, scopes: [] };
    const secret = "integrity-secret";

    const exit = await runWithTestClock(() =>
      Effect.gen(function* () {
        const token = yield* Http.signHmacPayload(TenantContext, payload, secret);
        const [body, sig] = token.split(".");

        // Tampered signature
        const flippedSig = (sig![0] === "A" ? "B" : "A") + sig!.slice(1);
        const badSig = yield* Effect.exit(Http.verifyHmacPayload(TenantContext, `${body}.${flippedSig}`, secret));
        expect(extractFail(badSig)).toBeInstanceOf(HmacAuthError);
        expect(extractFail(badSig)?.reason).toBe("InvalidSignature");

        // Wrong secret
        const wrongKey = yield* Effect.exit(Http.verifyHmacPayload(TenantContext, token, "other-secret"));
        expect(extractFail(wrongKey)?.reason).toBe("InvalidSignature");

        // Malformed formats
        for (const bad of ["", "nodot", "a.b.c", "!!!.abc", `${body}.`]) {
          const e = yield* Effect.exit(Http.verifyHmacPayload(TenantContext, bad, secret));
          expect(extractFail(e)?.reason).toBe("Malformed");
        }

        // Schema mismatch at verifier -> InvalidPayload
        const Stricter = Schema.Struct({
          tenantId: Schema.String,
          role: Schema.Literals(["admin"]),
          scopes: Schema.Array(Schema.String),
        });
        const mismatch = yield* Effect.exit(Http.verifyHmacPayload(Stricter, token, secret));
        expect(extractFail(mismatch)?.reason).toBe("InvalidPayload");

        // Empty secret / empty secret list -> CryptoError
        const emptySign = yield* Effect.exit(Http.signHmacPayload(TenantContext, payload, ""));
        expect(extractFail(emptySign)?.reason).toBe("CryptoError");

        const emptyVerifyList = yield* Effect.exit(Http.verifyHmacPayload(TenantContext, token, []));
        expect(extractFail(emptyVerifyList)?.reason).toBe("CryptoError");
      }),
    );

    expect(Exit.isSuccess(exit)).toBe(true);
  });

  test("works end-to-end across WorkerTest requests with TestClock advancement", async () => {
    const secret = "edge-hop-secret";
    const app = Worker.make({
      fetch: (request) =>
        Effect.gen(function* () {
          const url = new URL(request.url);
          if (url.pathname === "/mint") {
            const token = yield* Http.signHmacPayload(
              TenantContext,
              { tenantId: "t_1", role: "admin", scopes: ["edge"] },
              secret,
              { ttl: "30 seconds" },
            );
            return Http.json({ token });
          }
          const hdr = request.headers.get("x-context-sig") ?? "";
          const verified = yield* Effect.exit(Http.verifyHmacPayload(TenantContext, hdr, secret));
          if (Exit.isFailure(verified)) {
            const err = extractFail(verified);
            return Http.errorJson(401, err?.reason ?? "Unauthorized", err?.message ?? "invalid");
          }
          return Http.json({ ctx: verified.value });
        }),
    });

    const t = WorkerTest.make(app, { now: 1_700_000_000_000 });
    const { token } = (await (await t.fetch("https://gw.internal/mint")).json()) as { token: string };

    const okRes = await t.fetch("https://svc.internal/check", { headers: { "x-context-sig": token } });
    expect(okRes.status).toBe(200);
    expect(await okRes.json()).toEqual({ ctx: { tenantId: "t_1", role: "admin", scopes: ["edge"] } });

    await t.adjust("31 seconds");
    const expRes = await t.fetch("https://svc.internal/check", { headers: { "x-context-sig": token } });
    expect(expRes.status).toBe(401);
    expect(await expRes.json()).toMatchObject({ _tag: "Expired" });
  });
});
