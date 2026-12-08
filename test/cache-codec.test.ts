// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, test } from "bun:test";
import { Effect, Schema } from "effect";
import { Codec, CodecError, estimateJsonBytes } from "../src/cache/codec.ts";

const run = <A, E>(fx: Effect.Effect<A, E>) => Effect.runPromise(fx);

describe("Codec", () => {
  test("Codec.bytes round-trips Uint8Array zero-copy", async () => {
    const input = new Uint8Array([0, 1, 2, 254, 255]);
    const encoded = await run(Codec.bytes.encode(input));
    const decoded = await run(Codec.bytes.decode(encoded));
    expect(Codec.bytes.contentType).toBe("application/octet-stream");
    expect(decoded).toBe(input);
    expect(Codec.bytes.sizeOf(input)).toBe(5);
  });

  test("Codec.text encodes/decodes UTF-8 and fails with CodecError on invalid bytes", async () => {
    const text = "hello 🌐 mirai";
    const encoded = await run(Codec.text.encode(text));
    const decoded = await run(Codec.text.decode(encoded));
    expect(Codec.text.contentType).toBe("text/plain; charset=utf-8");
    expect(decoded).toBe(text);
    expect(Codec.text.sizeOf(text)).toBe(encoded.byteLength);

    // Invalid UTF-8 continuation bytes
    const err = await run(Effect.flip(Codec.text.decode(new Uint8Array([0xff, 0xfe, 0xfd]))));
    expect(err).toBeInstanceOf(CodecError);
    expect(err._tag).toBe("@miraicloud/effect-workers/CodecError");
    expect(err.operation).toBe("decode");
  });

  test("Codec.json validates against Effect Schema and rejects corrupt/drifted payloads", async () => {
    const BlockV1 = Schema.Struct({
      height: Schema.Number,
      hash: Schema.String,
    });
    const BlockV2 = Schema.Struct({
      height: Schema.Number,
      hash: Schema.String,
      finalized: Schema.Boolean,
    });

    const codecV1 = Codec.json(BlockV1);
    const codecV2 = Codec.json(BlockV2);

    const v1Bytes = await run(codecV1.encode({ height: 100, hash: "0xabc" }));
    expect(codecV1.contentType).toBe("application/json; charset=utf-8");
    expect(await run(codecV1.decode(v1Bytes))).toEqual({ height: 100, hash: "0xabc" });

    // Schema drift: v1 bytes decoded with v2 schema fails cleanly with CodecError
    const driftErr = await run(Effect.flip(codecV2.decode(v1Bytes)));
    expect(driftErr).toBeInstanceOf(CodecError);
    expect(driftErr.operation).toBe("decode");

    // Corrupt JSON fails cleanly with CodecError
    const corruptErr = await run(Effect.flip(codecV1.decode(new TextEncoder().encode("{not-json"))));
    expect(corruptErr).toBeInstanceOf(CodecError);
    expect(corruptErr.operation).toBe("decode");
  });

  test("Codec.make wraps custom codecs and estimateJsonBytes handles nested/cyclic structures", async () => {
    const custom = Codec.make<number>({
      contentType: "application/x-uint32",
      encode: (n) => {
        const buf = new Uint8Array(4);
        new DataView(buf.buffer).setUint32(0, n, false);
        return Effect.succeed(buf);
      },
      decode: (bytes) =>
        bytes.byteLength === 4
          ? Effect.succeed(new DataView(bytes.buffer, bytes.byteOffset, 4).getUint32(0, false))
          : Effect.fail(new CodecError({ operation: "decode", reason: "expected 4 bytes" })),
      sizeOf: () => 8,
    });

    const raw = await run(custom.encode(42));
    expect(await run(custom.decode(raw))).toBe(42);

    const cyclic: Record<string, unknown> = {
      a: "hello",
      b: [1, 2, 3],
      c: new Uint8Array(16),
      d: new Map([["k", "v"]]),
      e: new Set([1, 2]),
    };
    cyclic.self = cyclic;
    expect(estimateJsonBytes(cyclic)).toBeGreaterThan(200);
  });
});
