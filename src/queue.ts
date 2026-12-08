// Copyright (c) Studio Mirai, LLC
// SPDX-License-Identifier: Apache-2.0

/**
 * `@miraicloud/effect-workers/queue`: Cloudflare Queues consumers and producers.
 *
 * - `Queue.consumer` / `Queue.batchConsumer` build the `queue` handler for `Worker.make`:
 *   bodies are Schema-decoded (a decode failure is a poison message), messages are processed
 *   with bounded concurrency, failures are retried with a delay computed from a `Schedule`, and
 *   poison or non-retryable messages are acked-and-logged or sent to a dead-letter queue.
 * - Every message is settled (acked or retried) exactly once: the first call wins and handlers
 *   only see a `QueueMessage` handle, never the raw platform message.
 * - `Queue.sendBatch` splits any number of bodies into `sendBatch` calls that respect the
 *   platform limits (100 messages, 256 KB per call; 128 KB per message).
 *
 * All platform types are structural: no `@cloudflare/workers-types` dependency.
 */

import { Cause, Clock, Data, Duration, Effect, Exit, Option, Schedule, Schema } from "effect";
import { EnvTag } from "./runtime/env.ts";

// -----------------------------------------------------------------------------
// Structural platform types
// -----------------------------------------------------------------------------

/** Options of `Message.retry` / `MessageBatch.retryAll`. */
export interface QueueRetryOptions {
  readonly delaySeconds?: number;
}

/** Minimal shape of a Cloudflare Queues `Message`. */
export interface MessageLike {
  readonly id: string;
  readonly timestamp: Date;
  readonly body: unknown;
  /** Delivery attempt, starting at 1. */
  readonly attempts: number;
  ack(): void;
  retry(options?: QueueRetryOptions): void;
}

/** Minimal shape of a Cloudflare Queues `MessageBatch`. */
export interface MessageBatchLike {
  readonly queue: string;
  readonly messages: ReadonlyArray<MessageLike>;
}

/** Content types accepted by a Queues producer. */
export type QueueContentType = "text" | "bytes" | "json" | "v8";

/** Options of `Queue.send`. */
export interface QueueSendOptions {
  readonly contentType?: QueueContentType;
  readonly delaySeconds?: number;
}

/** One entry of `Queue.sendBatch`. */
export interface QueueSendRequest {
  readonly body: unknown;
  readonly contentType?: QueueContentType;
  readonly delaySeconds?: number;
}

/** Minimal shape of a Cloudflare Queues producer binding. */
export interface QueueLike {
  send(body: unknown, options?: QueueSendOptions): Promise<unknown>;
  sendBatch(messages: Iterable<QueueSendRequest>, options?: { readonly delaySeconds?: number }): Promise<unknown>;
}

// -----------------------------------------------------------------------------
// Errors
// -----------------------------------------------------------------------------

/** A producer call failed, or a body could not be sent within the platform limits. */
export class QueueSendError extends Data.TaggedError("@miraicloud/effect-workers/QueueSendError")<{
  readonly message: string;
  /** Bodies already handed to the platform before the failure. */
  readonly sent: number;
  readonly cause?: unknown;
}> {}

// -----------------------------------------------------------------------------
// Message handle
// -----------------------------------------------------------------------------

/** How a message was settled. */
export type Settlement = "ack" | "retry";

/**
 * A decoded message as seen by handlers. `ack` / `retry` settle the underlying platform
 * message at most once: the first call wins and returns `true`, later calls are no-ops that
 * return `false`. Unsettled messages are settled by the consumer when the handler finishes.
 */
export interface QueueMessage<A> {
  readonly id: string;
  readonly queue: string;
  readonly timestamp: Date;
  /** Delivery attempt, starting at 1. */
  readonly attempts: number;
  /** The decoded body. */
  readonly body: A;
  /** The body exactly as delivered (before decoding). */
  readonly rawBody: unknown;
  /** Acknowledge the message. `true` when this call settled it. */
  readonly ack: Effect.Effect<boolean>;
  /** Ask for redelivery. `true` when this call settled it. */
  readonly retry: (options?: QueueRetryOptions) => Effect.Effect<boolean>;
  /** How the message has been settled so far, if at all. */
  readonly settlement: () => Settlement | undefined;
}

interface Settler {
  readonly raw: MessageLike;
  readonly state: () => Settlement | undefined;
  readonly ack: () => boolean;
  readonly retry: (options?: QueueRetryOptions) => boolean;
}

const settlerFor = (raw: MessageLike): Settler => {
  let state: Settlement | undefined;
  return {
    raw,
    state: () => state,
    ack: () => {
      if (state !== undefined) return false;
      state = "ack";
      raw.ack();
      return true;
    },
    retry: (options) => {
      if (state !== undefined) return false;
      state = "retry";
      if (options?.delaySeconds === undefined) {
        raw.retry();
      } else {
        raw.retry({ delaySeconds: options.delaySeconds });
      }
      return true;
    },
  };
};

const handleFor = <A>(queue: string, settler: Settler, body: A): QueueMessage<A> => ({
  id: settler.raw.id,
  queue,
  timestamp: settler.raw.timestamp,
  attempts: settler.raw.attempts,
  body,
  rawBody: settler.raw.body,
  ack: Effect.sync(settler.ack),
  retry: (options) => Effect.sync(() => settler.retry(options)),
  settlement: settler.state,
});

// -----------------------------------------------------------------------------
// Retry delay
// -----------------------------------------------------------------------------

/** Largest `delaySeconds` Cloudflare Queues accepts (12 hours). */
export const MAX_RETRY_DELAY_SECONDS = 43_200;

/**
 * Delay (whole seconds, clamped to `0..43200`) a `Schedule` prescribes before delivery attempt
 * `attempts + 1`: the schedule is stepped `attempts` times with `error` as input. `None` when
 * the schedule is exhausted (or fails) before that, meaning "stop retrying".
 */
export const retryDelaySeconds = <E>(
  schedule: Schedule.Schedule<unknown, E>,
  attempts: number,
  error: E,
): Effect.Effect<Option.Option<number>> =>
  Effect.gen(function* () {
    const step = yield* Schedule.toStep(schedule);
    let now = yield* Clock.currentTimeMillis;
    let delay = Duration.zero;
    const steps = Math.max(1, Math.floor(attempts));
    for (let i = 0; i < steps; i++) {
      const [, next] = yield* step(now, error);
      delay = next;
      now += Duration.toMillis(next);
    }
    const seconds = Math.ceil(Duration.toMillis(delay) / 1000);
    return Option.some(Math.min(MAX_RETRY_DELAY_SECONDS, Math.max(0, Number.isNaN(seconds) ? 0 : seconds)));
  }).pipe(Effect.catchCause(() => Effect.succeedNone));

// -----------------------------------------------------------------------------
// Consumers
// -----------------------------------------------------------------------------

/** When and how to retry a message whose handler failed with a typed error. */
export interface RetryPolicy<E> {
  /** Whether `error` is worth retrying. Default: every typed error is. */
  readonly when?: ((error: E) => boolean) | undefined;
  /**
   * Delay before the next attempt, stepped `message.attempts` times. When the schedule is
   * exhausted the message is treated as poison. Default: `message.retry()` with the queue's
   * configured delay, never exhausted (the queue's `max_retries` applies).
   */
  readonly delay?: Schedule.Schedule<unknown, E> | undefined;
}

/**
 * What to do with a poison message (undecodable body, non-retryable error, exhausted retry
 * schedule):
 * - `"ack-and-log"` (default): log it at `Error` level and ack it.
 * - `{ deadLetter }`: send the raw body to another queue, then ack. `deadLetter` is a producer
 *   binding, the name of one in the Worker's `env`, or an effect resolving one. If that send
 *   fails the message is retried instead, so it is never lost.
 */
export type PoisonPolicy<R = never> =
  | "ack-and-log"
  | { readonly deadLetter: QueueLike | string | Effect.Effect<QueueLike, unknown, R> };

/** Options shared by `Queue.consumer` and `Queue.batchConsumer`. */
export interface ConsumerBaseOptions<A, E, R> {
  /** Schema decoding each message body. Use the producer's schema. */
  readonly schema: Schema.Codec<A, any>;
  /**
   * Retry policy for typed failures. `E` is inferred from `handler`: declare `handler` before
   * `retry` in the options literal (or annotate the `when` parameter).
   */
  readonly retry?: RetryPolicy<NoInfer<E>> | undefined;
  /** Poison policy. Default `"ack-and-log"`. */
  readonly onPoison?: PoisonPolicy<R> | undefined;
}

/** Options of `Queue.consumer`. */
export interface ConsumerOptions<A, E, R> extends ConsumerBaseOptions<A, E, R> {
  /** Handle one decoded message. Success acks it; failure applies `retry`. */
  readonly handler: (body: A, message: QueueMessage<A>) => Effect.Effect<void, E, R>;
  /** Messages handled at once. Default 1 (in delivery order). */
  readonly concurrency?: number | undefined;
}

/** Options of `Queue.batchConsumer`. */
export interface BatchConsumerOptions<A, E, R> extends ConsumerBaseOptions<A, E, R> {
  /**
   * Handle every decodable message of the batch at once (poison messages are settled first and
   * left out). Success acks the messages the handler did not settle itself; failure applies
   * `retry` to each of them.
   */
  readonly handler: (messages: ReadonlyArray<QueueMessage<A>>, batch: MessageBatchLike) => Effect.Effect<void, E, R>;
}

/** The `queue` handler produced by `Queue.consumer` / `Queue.batchConsumer`. */
export type QueueHandler<R> = (batch: MessageBatchLike) => Effect.Effect<void, never, R>;

type Logged = Record<string, unknown>;

const describe = (u: unknown): string =>
  Schema.isSchemaError(u)
    ? u.message
    : u instanceof Error
    ? `${u.name}: ${u.message}`
    : typeof u === "object" && u !== null && "_tag" in u
    ? String((u as { readonly _tag: unknown })._tag)
    : String(u);

const resolveDeadLetter = <R>(
  target: QueueLike | string | Effect.Effect<QueueLike, unknown, R>,
): Effect.Effect<QueueLike, unknown, R> => {
  if (typeof target === "string") {
    return Effect.flatMap(Effect.serviceOption(EnvTag), (env) => {
      const binding = Option.isSome(env) ? env.value[target] : undefined;
      return typeof binding === "object" && binding !== null
        ? Effect.succeed(binding as QueueLike)
        : Effect.fail(new Error(`dead-letter queue binding "${target}" not found in env`));
    });
  }
  return Effect.isEffect(target) ? target : Effect.succeed(target);
};

const poison = <R>(
  policy: PoisonPolicy<R>,
  settler: Settler,
  info: Logged,
): Effect.Effect<void, never, R> => {
  const fields = { messageId: settler.raw.id, attempts: settler.raw.attempts, ...info };
  if (policy === "ack-and-log") {
    return Effect.logError("Queue message poisoned; acked", fields).pipe(
      Effect.andThen(Effect.sync(settler.ack)),
      Effect.asVoid,
    );
  }
  return resolveDeadLetter(policy.deadLetter).pipe(
    Effect.flatMap((dlq) =>
      Effect.tryPromise({
        try: () => dlq.send(settler.raw.body),
        catch: (cause) => cause,
      })
    ),
    Effect.matchCauseEffect({
      onSuccess: () =>
        Effect.logWarning("Queue message poisoned; sent to dead-letter queue", fields).pipe(
          Effect.andThen(Effect.sync(settler.ack)),
          Effect.asVoid,
        ),
      onFailure: (cause) =>
        Effect.logError("Dead-letter send failed; message retried", { ...fields, cause: Cause.pretty(cause) }).pipe(
          Effect.andThen(Effect.sync(() => settler.retry())),
          Effect.asVoid,
        ),
    }),
  );
};

/** Settle a message whose handler failed with `cause` (no-op when already settled). */
const settleFailure = <E, R>(
  options: ConsumerBaseOptions<unknown, E, R>,
  settler: Settler,
  cause: Cause.Cause<E>,
  queue: string,
): Effect.Effect<void, never, R> =>
  Effect.suspend(() => {
    if (settler.state() !== undefined) return Effect.void;
    const policy = options.onPoison ?? "ack-and-log";
    const error = Cause.findErrorOption(cause);
    if (Option.isNone(error)) {
      if (Cause.hasInterruptsOnly(cause)) return Effect.sync(() => settler.retry());
      return Effect.logError("Queue handler died; message retried", {
        queue,
        messageId: settler.raw.id,
        attempts: settler.raw.attempts,
        cause: Cause.pretty(cause),
      }).pipe(Effect.andThen(Effect.sync(() => settler.retry())));
    }
    const retry = options.retry;
    if (retry?.when !== undefined && !retry.when(error.value)) {
      return poison(policy, settler, { queue, reason: "non-retryable", error: describe(error.value) });
    }
    if (retry?.delay === undefined) return Effect.sync(() => settler.retry());
    return Effect.flatMap(retryDelaySeconds(retry.delay, settler.raw.attempts, error.value), (delay) =>
      Option.isSome(delay)
        ? Effect.sync(() => settler.retry({ delaySeconds: delay.value }))
        : poison(policy, settler, { queue, reason: "retries-exhausted", error: describe(error.value) }));
  }).pipe(Effect.asVoid);

type Decoded<A> = { readonly settler: Settler; readonly body: A };

/** Decode every body; poison the undecodable ones. */
const decodeAll = <A, R>(
  options: ConsumerBaseOptions<A, any, R>,
  batch: MessageBatchLike,
  onDecoded: (decoded: Decoded<A>) => Effect.Effect<void, never, R>,
  concurrency: number,
): Effect.Effect<void, never, R> => {
  const decode = Schema.decodeUnknownEffect(options.schema);
  const policy = options.onPoison ?? "ack-and-log";
  return Effect.forEach(
    batch.messages,
    (raw) => {
      const settler = settlerFor(raw);
      return Effect.flatMap(Effect.exit(decode(raw.body)), (exit) =>
        Exit.isSuccess(exit)
          ? onDecoded({ settler, body: exit.value as A })
          : poison(policy, settler, {
            queue: batch.queue,
            reason: "decode",
            error: describe(Option.getOrUndefined(Cause.findErrorOption(exit.cause))),
          }));
    },
    { concurrency, discard: true },
  );
};

/**
 * Build a per-message `queue` handler for `Worker.make({ queue })`.
 *
 * ```ts
 * Worker.make({
 *   queue: Queue.consumer({
 *     schema: Order,
 *     concurrency: 4,
 *     retry: { when: (e) => e._tag !== "InvalidOrder", delay: Schedule.exponential("2 seconds") },
 *     onPoison: { deadLetter: "ORDERS_DLQ" },
 *     handler: (order) => fulfil(order),
 *   }),
 * })
 * ```
 */
export const consumer = <A, E = never, R = never>(options: ConsumerOptions<A, E, R>): QueueHandler<R> => {
  const concurrency = Math.max(1, Math.floor(options.concurrency ?? 1));
  return (batch) =>
    decodeAll(options, batch, ({ settler, body }) => {
      const message = handleFor(batch.queue, settler, body);
      return Effect.flatMap(
        Effect.exit(Effect.suspend(() => options.handler(body, message))),
        (exit): Effect.Effect<void, never, R> =>
          Exit.isSuccess(exit)
            ? Effect.sync(settler.ack).pipe(Effect.asVoid)
            : settleFailure(options as ConsumerBaseOptions<unknown, E, R>, settler, exit.cause, batch.queue),
      );
    }, concurrency);
};

/**
 * Build a whole-batch `queue` handler for `Worker.make({ queue })`. Poison messages are settled
 * before the handler runs; the handler may settle individual messages itself.
 */
export const batchConsumer = <A, E = never, R = never>(options: BatchConsumerOptions<A, E, R>): QueueHandler<R> =>
(batch) =>
  Effect.suspend(() => {
    const decoded: Array<Decoded<A>> = [];
    return decodeAll(options, batch, (d) => Effect.sync(() => void decoded.push(d)), 1).pipe(
      Effect.andThen(Effect.suspend(() => {
        if (decoded.length === 0) return Effect.void;
        const messages = decoded.map(({ settler, body }) => handleFor(batch.queue, settler, body));
        return Effect.flatMap(
          Effect.exit(Effect.suspend(() => options.handler(messages, batch))),
          (exit): Effect.Effect<void, never, R> =>
            Exit.isSuccess(exit)
              ? Effect.sync(() => {
                for (const { settler } of decoded) settler.ack();
              })
              : Effect.forEach(
                decoded,
                ({ settler }) =>
                  settleFailure(options as ConsumerBaseOptions<unknown, E, R>, settler, exit.cause, batch.queue),
                { discard: true },
              ),
        );
      })),
    );
  });

// -----------------------------------------------------------------------------
// Producer
// -----------------------------------------------------------------------------

/** Options of `Queue.sendBatch`. */
export interface SendBatchOptions<A> {
  /** Encode each body with this Schema before sending. */
  readonly schema?: Schema.Codec<A, any> | undefined;
  readonly contentType?: QueueContentType | undefined;
  /** Delay applied to every message. */
  readonly delaySeconds?: number | undefined;
  /** Messages per `sendBatch` call. Default (and platform maximum) 100. */
  readonly maxMessages?: number | undefined;
  /** JSON-encoded bytes per `sendBatch` call. Default 256 000 (the platform's 256 KB). */
  readonly maxBytes?: number | undefined;
  /** JSON-encoded bytes per message. Default 128 000 (the platform's 128 KB). */
  readonly maxMessageBytes?: number | undefined;
}

/** What `Queue.sendBatch` did. */
export interface SendBatchResult {
  readonly messages: number;
  /** Number of `sendBatch` calls made. */
  readonly batches: number;
}

const utf8 = new TextEncoder();

/** UTF-8 length of `body` encoded as JSON (`undefined` when it is not JSON-serializable). */
export const jsonByteLength = (body: unknown): number | undefined => {
  try {
    const json = JSON.stringify(body);
    return json === undefined ? 0 : utf8.encode(json).byteLength;
  } catch {
    return undefined;
  }
};

/**
 * Send any number of bodies through `queue.sendBatch`, chunked so every call stays within
 * `maxMessages` messages and `maxBytes` JSON-encoded bytes. Bodies are Schema-encoded first
 * (all of them, before anything is sent). Chunks are sent in order; on failure the error
 * reports how many bodies were already sent.
 */
export const sendBatch = <A>(
  queue: QueueLike,
  bodies: Iterable<A>,
  options: SendBatchOptions<A> = {},
): Effect.Effect<SendBatchResult, QueueSendError | Schema.SchemaError> =>
  Effect.gen(function* () {
    const maxMessages = Math.max(1, Math.min(100, Math.floor(options.maxMessages ?? 100)));
    const maxBytes = options.maxBytes ?? 256_000;
    const maxMessageBytes = Math.min(options.maxMessageBytes ?? 128_000, maxBytes);
    const encode = options.schema === undefined ? undefined : Schema.encodeUnknownEffect(options.schema);

    const chunks: Array<Array<QueueSendRequest>> = [];
    let chunk: Array<QueueSendRequest> = [];
    let chunkBytes = 0;
    let index = 0;
    for (const value of bodies) {
      const body: unknown = encode === undefined ? value : yield* encode(value);
      const size = jsonByteLength(body);
      if (size === undefined) {
        return yield* new QueueSendError({ message: `body #${index} is not JSON-serializable`, sent: 0 });
      }
      if (size > maxMessageBytes) {
        return yield* new QueueSendError({
          message: `body #${index} is ${size} bytes, over the ${maxMessageBytes}-byte message limit`,
          sent: 0,
        });
      }
      if (chunk.length > 0 && (chunk.length >= maxMessages || chunkBytes + size > maxBytes)) {
        chunks.push(chunk);
        chunk = [];
        chunkBytes = 0;
      }
      chunk.push(options.contentType === undefined ? { body } : { body, contentType: options.contentType });
      chunkBytes += size;
      index++;
    }
    if (chunk.length > 0) chunks.push(chunk);

    let sent = 0;
    const batchOptions = options.delaySeconds === undefined ? undefined : { delaySeconds: options.delaySeconds };
    for (const messages of chunks) {
      yield* Effect.tryPromise({
        try: () => (batchOptions === undefined ? queue.sendBatch(messages) : queue.sendBatch(messages, batchOptions)),
        catch: (cause) => new QueueSendError({ message: `sendBatch failed: ${describe(cause)}`, sent, cause }),
      });
      sent += messages.length;
    }
    return { messages: sent, batches: chunks.length };
  });

/** Cloudflare Queues: typed consumers and a limit-aware batch producer. */
export const Queue = {
  consumer,
  batchConsumer,
  sendBatch,
  retryDelaySeconds,
} as const;
