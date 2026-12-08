// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * Typed byte codecs for caching values across memory (L1) and Cloudflare Workers Cache (L2).
 *
 * `Codec.json(schema)` validates cached bytes against an Effect `Schema` on decode so corrupt
 * payloads or schema drift fail cleanly with `CodecError` instead of crashing the caller —
 * allowing `TieredCache` to self-evict and fall through to origin.
 */

import { Effect, Schema } from "effect";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

/** Encoding or decoding a cached payload failed (corrupt bytes, invalid UTF-8, or schema drift). */
export class CodecError extends Schema.TaggedError<CodecError>()("@miraicloud/effect-workers/CodecError", {
  operation: Schema.Literals(["encode", "decode"]),
  reason: Schema.String,
}) {}

/** Bidirectional serializer between a typed value `V` and raw bytes (`Uint8Array`). */
export interface Codec<V> {
  /** MIME `Content-Type` stamped on L2 responses. */
  readonly contentType: string;
  /** Serialize a value into raw bytes. */
  readonly encode: (value: V) => Effect.Effect<Uint8Array, CodecError>;
  /** Deserialize and validate raw bytes into `V`. */
  readonly decode: (bytes: Uint8Array) => Effect.Effect<V, CodecError>;
  /** Estimated in-memory byte size for L1 byte-budget accounting. */
  readonly sizeOf: (value: V) => number;
}

const errorReason = (err: unknown): string =>
  err instanceof Error ? err.message : String(err);

/** Fast recursive estimate of retained in-memory bytes for a JSON-like JS value. */
export const estimateJsonBytes = (value: unknown): number => {
  const seen = new WeakSet<object>();
  const walk = (v: unknown): number => {
    if (v === null || v === undefined) return 8;
    switch (typeof v) {
      case "boolean":
        return 8;
      case "number":
        return 8;
      case "bigint":
        return 32;
      case "string":
        return 40 + v.length * 2;
      case "symbol":
      case "function":
        return 64;
      case "object": {
        if (v instanceof Uint8Array) return 64 + v.byteLength;
        if (v instanceof ArrayBuffer) return 64 + v.byteLength;
        if (ArrayBuffer.isView(v)) return 64 + v.byteLength;
        if (v instanceof Date) return 48;
        if (seen.has(v)) return 8;
        seen.add(v);
        if (Array.isArray(v)) {
          let total = 64 + v.length * 8;
          for (let i = 0; i < v.length; i++) {
            total += walk(v[i]);
          }
          return total;
        }
        if (v instanceof Map) {
          let total = 96;
          for (const [k, val] of v) {
            total += 32 + walk(k) + walk(val);
          }
          return total;
        }
        if (v instanceof Set) {
          let total = 96;
          for (const item of v) {
            total += 24 + walk(item);
          }
          return total;
        }
        let total = 64;
        const obj = v as Record<string, unknown>;
        for (const key of Object.keys(obj)) {
          total += 40 + key.length * 2 + walk(obj[key]);
        }
        return total;
      }
      default:
        return 8;
    }
  };
  return walk(value);
};

/** Raw binary codec (`application/octet-stream`), zero-copy on decode. */
const bytesCodec: Codec<Uint8Array> = {
  contentType: "application/octet-stream",
  encode: (value) => Effect.succeed(value),
  decode: (bytes) => Effect.succeed(bytes),
  sizeOf: (value) => value.byteLength,
};

/** UTF-8 string codec (`text/plain; charset=utf-8`), rejecting invalid UTF-8 sequences. */
const textCodec: Codec<string> = {
  contentType: "text/plain; charset=utf-8",
  encode: (value) =>
    Effect.try({
      try: () => encoder.encode(value),
      catch: (err) => new CodecError({ operation: "encode", reason: errorReason(err) }),
    }),
  decode: (bytes) =>
    Effect.try({
      try: () => decoder.decode(bytes),
      catch: (err) => new CodecError({ operation: "decode", reason: errorReason(err) }),
    }),
  sizeOf: (value) => encoder.encode(value).byteLength,
};

/**
 * Schema-validated JSON codec (`application/json; charset=utf-8`).
 *
 * Encodes via `Schema.fromJsonString(schema)` and validates on decode so stale or
 * schema-drifted cache entries fail cleanly with `CodecError`.
 */
const jsonCodec = <A, I = A>(schema: Schema.Codec<A, I, never, never>): Codec<A> => {
  const jsonString = Schema.fromJsonString(schema);
  const encodeJson = Schema.encodeEffect(jsonString);
  const decodeJson = Schema.decodeUnknownEffect(jsonString);

  return {
    contentType: "application/json; charset=utf-8",
    encode: (value) =>
      encodeJson(value).pipe(
        Effect.map((str) => encoder.encode(str)),
        Effect.mapError((err) => new CodecError({ operation: "encode", reason: errorReason(err) })),
      ),
    decode: (bytes) =>
      Effect.try({
        try: () => decoder.decode(bytes),
        catch: (err) => new CodecError({ operation: "decode", reason: errorReason(err) }),
      }).pipe(
        Effect.flatMap((text) =>
          decodeJson(text).pipe(
            Effect.mapError((err) => new CodecError({ operation: "decode", reason: errorReason(err) })),
          ),
        ),
      ),
    sizeOf: estimateJsonBytes,
  };
};

/** Construct a custom `Codec<V>` (e.g. CBOR, MessagePack, or Zstd-compressed binary). */
const makeCodec = <V>(codec: Codec<V>): Codec<V> => codec;

export const Codec = {
  bytes: bytesCodec,
  text: textCodec,
  json: jsonCodec,
  make: makeCodec,
} as const;
