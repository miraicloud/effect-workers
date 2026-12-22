# @miraicloud/effect-workers-fanout

Parts for fan-out streaming on Cloudflare Durable Objects, built to compose with
[`@miraicloud/effect-workers`](../../README.md).

> **Status: draft.** Not published, and no service runs it yet. The API will change as the
> first services adopt it.

A fan-out tree has a publisher feeding a hub, hubs feeding relays, and relays feeding the
objects that hold client sockets. Every tier does the same four jobs: keep recent frames so a
reconnecting consumer can resume, send no faster than each consumer reads, drop consumers that
fall too far behind, and keep one upstream connection alive while anyone is listening. This
package holds those jobs as small parts you call from your own Durable Object. It is a kit, not
a framework: it does not define your wire format, your client protocol or your object classes.

## Rules the parts follow

- **Frames are opaque.** A part never parses, copies or re-encodes a frame. You read the
  ordering key from your own header and pass it in.
- **No Effect and no Cloudflare imports on the per-frame path.** Everything under `./core` is
  plain TypeScript with no dependencies, so it runs the same in a Durable Object and in a test.
- **No I/O.** Sockets, timers and `fetch` are yours. Parts take callbacks and tell you what to
  send, open and close.
- **Policy is an option, not a fork.** Whether a gap drops the consumer, whether a lost cursor
  is refused, and how often to redial are settings on the same part.

## Parts

| Part | Job |
| --- | --- |
| `Ring` | Bounded replay buffer for one ordered stream. Dense or sparse keys. |
| `CreditSender` | Ack-window flow control for one consumer of a ring, with lag and gap handling. |
| `Link` | Supervisor for one upstream connection: dial, backoff, linger, give up. |
| `Backoff` | The delay sequence `Link` uses, exported for other retry loops. |

### Ring

```ts
import { Ring } from "@miraicloud/effect-workers-fanout/core";

const ring = new Ring({ maxEntries: 512, maxBytes: 20 * 1024 * 1024 });

ring.push(key, bytes, Date.now());          // dense keys: follows key - 1
ring.push(height, bytes, Date.now(), prev); // sparse keys: say what it follows

ring.position(cursor); // "empty" | "ahead" | "live" | "covered" | "lost"
```

`push` returns `false` for a key that is not newer than the newest one held. The newest frame
is never evicted, whatever the bounds.

### CreditSender

A Workers WebSocket gives the sender no dependable view of what the peer has yet to read, so
the receiver acknowledges frames and the sender keeps at most one window unacknowledged. The
sender queues nothing per consumer: it holds a cursor into the ring.

```ts
import { CreditSender } from "@miraicloud/effect-workers-fanout/core";

const sender = CreditSender.open(
  ring,
  after, // last key the consumer holds, or undefined to start live
  {
    send: (frame) => socket.send(frame),
    onDrop: (reason) => socket.close(reason === "send-failed" ? 1011 : 1013, reason),
  },
  { windowFrames: 16, maxLagFrames: 512 },
);
if (sender === "lost") return new Response("cursor too old", { status: 410 });

sender.pump();          // after every ring.push
sender.ack(key);        // the consumer processed everything up to key
sender.ackOldest();     // or: one acknowledgement per frame, no key on the wire
```

| Option | Effect |
| --- | --- |
| `windowBytes`, `windowFrames` | How much may be unacknowledged. One frame always goes when none is in flight. |
| `maxLagBytes`, `maxLagFrames` | Drop the consumer (`lag`) once queued plus unacknowledged passes this. |
| `continuity` | `strict` (default) drops the consumer (`gap`) rather than send a frame that does not follow its cursor. `loose` sends it. |
| `ifLost` | `refuse` (default) makes `open` return `"lost"`. `oldest` starts from the oldest frame held. |
| `canSend` | A gate checked before every send, for a lease or a pause. |

`direct(key, frame)` sends a frame that is not in the ring, for catch-up fetched from further
upstream. Ring frames at or below that key are then skipped, so nothing is sent twice.

### Link

```ts
import { Link } from "@miraicloud/effect-workers-fanout/core";

const link = new Link<WebSocket>({
  dial: async () => {
    const socket = await openUpstream(ring.newest); // resume from what is held now
    if (socket === undefined) return undefined;     // refused
    socket.addEventListener("close", (event) => link.lost(socket, { cause: "close", code: event.code }));
    socket.addEventListener("error", () => link.lost(socket, { cause: "error" }));
    return socket;
  },
  onOpen: () => {},
  dispose: (socket, why) => socket.close(1000, why),
  backoff: { baseMs: 250, maxMs: 4_000 },
  lingerMs: 30_000,
});

link.want(consumers > 0); // call whenever the consumer count crosses zero
```

`lost` is safe to call from every listener. A stale connection is ignored, and a connection
that ends before its dial resolves makes that dial count as failed. The link never calls
`dispose` for a connection you reported lost.

| Option | Effect |
| --- | --- |
| `backoff` | `baseMs` doubling to `maxMs`, with optional `factor` and `jitterMs`. Reset when a connection opens. |
| `lingerMs` | Keep the upstream this long after `want(false)`. |
| `dialTimeoutMs` | Fail a dial that has not resolved in time. Its late connection is disposed of. |
| `maxAttempts` | Give up after this many failed dials in a row. |
| `retry` | Decide per loss whether to dial again, for losses that must not be repaired silently. It is asked about failed dials too. |

Two settings cover the common styles. Reconnect forever: the defaults. Fail closed: `maxAttempts: 1`,
`backoff: { baseMs: 0, maxMs: 0 }` and a `retry` that accepts only transport losses, so the link
makes one repair attempt at the held cursor and otherwise calls `onGiveUp`.

## Not here yet

- Effect bindings: Layers and handlers to pass to `DurableObject.make`. When they land, this
  package will take `@miraicloud/effect-workers` and `effect` as peer dependencies.
- A merger for redundant upstreams, and a pool picker for spreading consumers over objects.
- Socket helpers, a colo probe and a helper for dialling a Durable Object over a binding. Those
  are general Cloudflare glue and belong in `@miraicloud/effect-workers` itself.

## Development

```sh
bun run --cwd packages/fanout check   # typecheck, test, build
```
