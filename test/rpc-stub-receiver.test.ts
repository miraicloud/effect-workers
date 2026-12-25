// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: MIT

import { describe, expect, test } from "bun:test";
import { Effect, Schema } from "effect";
import { DurableObject } from "../src/durable-object.ts";
import { Rpc } from "../src/entrypoint.ts";

/**
 * Behaves like an RPC stub in workerd: every property of a remote method is itself a remote
 * method, so `fn.call(...)` asks the other side for a method named `call`.
 */
const remoteStub = (methods: Record<string, (...args: Array<any>) => Promise<unknown>>): object =>
  Object.fromEntries(
    Object.entries(methods).map(([name, method]) => [
      name,
      new Proxy(method, {
        get: (_, key) => () =>
          Promise.reject(new TypeError(`The RPC receiver does not implement the method "${String(key)}".`)),
      }),
    ]),
  );

const received: Array<ReadonlyArray<unknown>> = [];
const target = remoteStub({
  ping: async (...args) => {
    received.push(args);
    return { _tag: "Success", value: "pong" };
  },
  double: async (n: number) => ({ _tag: "Success", value: n * 2 }),
});

describe("calls on workerd RPC stubs (#10)", () => {
  test("DurableObject.stub calls the remote method itself", async () => {
    const ping = DurableObject.stub(target, { ping: { success: Schema.String } }).ping;
    const double = DurableObject.stub(target, { double: { payload: Schema.Number, success: Schema.Number } }).double;
    received.length = 0;
    expect(await Effect.runPromise(ping())).toBe("pong");
    expect(received).toEqual([[]]);
    expect(await Effect.runPromise(double(21))).toBe(42);
  });

  test("DurableObject.stub calls the remote method through a namespace", async () => {
    const namespace = { idFromName: (name: string) => name, get: (_id: unknown) => target };
    const client = DurableObject.stub(namespace, { double: { payload: Schema.Number, success: Schema.Number } }, "a");
    expect(await Effect.runPromise(client.double(21))).toBe(42);
  });

  test("Rpc.stub calls the remote method itself", async () => {
    const client = Rpc.stub(
      target,
      Rpc.define({ ping: { success: Schema.String }, double: { payload: Schema.Number, success: Schema.Number } }),
    );
    expect(await Effect.runPromise(client.ping())).toBe("pong");
    expect(await Effect.runPromise(client.double(21))).toBe(42);
  });
});
