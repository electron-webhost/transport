import type { AckCoalesceOptions } from "./options.ts";
import type { PortMessage } from "./protocol.ts";
import type { Counters } from "./stats.ts";

/**
 * The sender's half of flow control for one body: `reserve()` waits while `windowBytes` are
 * unacknowledged, `ack()` frees them, `release()` unblocks everyone when the body is abandoned.
 */
export class FlowWindow {
  readonly windowBytes: number;
  readonly #counters: Counters;
  #unacked = 0;
  #waiters: (() => void)[] = [];

  constructor(windowBytes: number, counters: Counters) {
    this.windowBytes = windowBytes;
    this.#counters = counters;
  }

  async reserve(bytes: number): Promise<void> {
    if (this.#unacked + bytes > this.windowBytes && this.#unacked > 0) {
      const start = performance.now();
      while (this.#unacked + bytes > this.windowBytes && this.#unacked > 0) {
        await new Promise<void>((resolve) => this.#waiters.push(resolve));
      }
      this.#counters.creditWaitMs += performance.now() - start;
    }
    this.#unacked += bytes;
  }

  /**
   * Frees `bytes` of credit. An ack for more than is outstanding (a peer acknowledging bytes it was
   * never sent) is clamped to what is outstanding and counted; it never adds credit.
   */
  ack(bytes: number): void {
    if (bytes > this.#unacked) {
      this.#counters.acksClamped++;
      this.#unacked = 0;
    } else {
      this.#unacked -= bytes;
    }
    this.#wake();
  }

  release(): void {
    this.#unacked = 0;
    this.#wake();
  }

  #wake(): void {
    if (this.#waiters.length === 0) return;
    const waiters = this.#waiters;
    this.#waiters = [];
    for (const wake of waiters) wake();
  }
}

/**
 * Sends `body` as chunk messages, each at most `chunkBytes` long and owning its bytes (a view of a
 * larger buffer would make the port clone the whole buffer per chunk), waiting for acks as the
 * window fills. `done` resolves with `true` once the end message was sent and `false` once
 * `cancel()` stopped it; it rejects when the source fails, yields anything but a `Uint8Array`, or
 * posting throws, with the source cancelled. `cancel()` works at
 * any moment, a pending `read()` included: it cancels the source, releases the window and the
 * reader's lock.
 */
export class BodyPump {
  readonly done: Promise<boolean>;
  readonly #reader: ReadableStreamDefaultReader<Uint8Array>;
  readonly #window: FlowWindow;
  readonly #chunkBytes: number;
  #cancelled = false;

  constructor(
    body: ReadableStream<Uint8Array>,
    send: (chunk: Uint8Array) => PortMessage,
    end: () => PortMessage,
    post: (message: PortMessage) => void,
    window: FlowWindow,
    chunkBytes: number = window.windowBytes,
  ) {
    this.#reader = body.getReader();
    this.#window = window;
    this.#chunkBytes = Math.min(chunkBytes, window.windowBytes);
    this.done = this.#run(send, end, post);
  }

  cancel(reason?: unknown): void {
    if (this.#cancelled) return;
    this.#cancelled = true;
    this.#window.release();
    // A pending read settles with `done` once the reader is cancelled; release the lock after.
    void this.#reader
      .cancel(reason)
      .catch(() => {})
      .finally(() => this.#releaseLock());
  }

  async #run(
    send: (chunk: Uint8Array) => PortMessage,
    end: () => PortMessage,
    post: (message: PortMessage) => void,
  ): Promise<boolean> {
    try {
      for (;;) {
        const { done, value } = await this.#reader.read();
        if (this.#cancelled) return false;
        if (done) {
          post(end());
          return true;
        }
        if (!(value instanceof Uint8Array)) throw new TypeError("A body stream chunk must be a Uint8Array");
        for (let offset = 0; offset < value.byteLength; offset += this.#chunkBytes) {
          const length = Math.min(this.#chunkBytes, value.byteLength - offset);
          const chunk = new Uint8Array(length);
          chunk.set(value.subarray(offset, offset + length));
          await this.#window.reserve(length);
          if (this.#cancelled) return false;
          post(send(chunk));
        }
      }
    } catch (err) {
      this.cancel(err); // A chunk or a post failed, not only the source: let the source free its resources.
      throw err;
    } finally {
      if (!this.#cancelled) this.#releaseLock();
    }
  }

  #releaseLock(): void {
    try {
      this.#reader.releaseLock();
    } catch {
      // Already released, or the stream is gone.
    }
  }
}

/**
 * What one received body still holds: its unread bytes, and what to do if it is garbage-collected.
 * It is the held value (and unregister token) of the body's `FinalizationRegistry` entry, so
 * neither it nor `onCollected` may reference the body.
 */
interface BodyShare {
  bytes: number;
  /** Its sender's end arrived. */
  ended: boolean;
  readonly onCollected: (() => void) | undefined;
}

/**
 * How the connection refers to a body it receives without keeping an abandoned one alive. The
 * consumer's `Response`, stream or reader keeps the body alive; only while a `read()` waits for
 * data may nothing but its promise be left, so the reference is strong for that time.
 */
export class BodyRef {
  readonly #weak: WeakRef<BodyReceiver> | undefined;
  #strong: BodyReceiver | undefined;

  constructor(receiver: BodyReceiver) {
    if (typeof WeakRef === "function") this.#weak = new WeakRef(receiver);
    else this.#strong = receiver;
  }

  get(): BodyReceiver | undefined {
    return this.#strong ?? this.#weak?.deref();
  }

  hold(receiver: BodyReceiver): void {
    this.#strong = receiver;
  }

  release(): void {
    if (this.#weak) this.#strong = undefined;
  }
}

/**
 * The receiving side's budget for one connection: body bytes received but not yet consumed, across
 * every request. While the total exceeds `maxBytes`, a receiver that still has a backlog of its own
 * holds back its acks, so its sender stops once its window is used up; the held acks go out when
 * the total is back within budget or the receiver's own backlog is gone. Receivers that keep up
 * (nothing queued) keep acking, so one body nobody reads cannot stall every other request.
 *
 * `endedBytes` is the part of the total that belongs to bodies whose sender already sent its end:
 * no ack can hold those back, so the client refuses new requests while it exceeds `maxBytes`.
 *
 * Reads and cancels give bytes back at once. A body dropped unfinished gives them back, and runs
 * its `onCollected`, when it is garbage-collected: each body is registered with a
 * `FinalizationRegistry` (where one exists) until it is over, keyed on its `BodyReceiver`, which
 * holds the queue and which the stream's source (so any reader, stream or `Response` of it) keeps
 * alive. This is a safety net: nothing else depends on when, or whether, that finalizer runs.
 */
export class ReceiveBudget {
  readonly maxBytes: number;
  readonly #counters: Counters;
  readonly #held = new Set<BodyRef>();
  readonly #collected =
    typeof FinalizationRegistry === "function"
      ? new FinalizationRegistry<BodyShare>((share) => {
          this.remove(share.bytes, share);
          share.onCollected?.();
        })
      : undefined;
  #endedBytes = 0;

  constructor(maxBytes: number, counters: Counters) {
    this.maxBytes = maxBytes;
    this.#counters = counters;
  }

  /** Starts accounting for `receiver`, until `close()` or its garbage collection. */
  open(receiver: BodyReceiver, onCollected: (() => void) | undefined): BodyShare {
    const share: BodyShare = { bytes: 0, ended: false, onCollected };
    this.#collected?.register(receiver, share, share);
    return share;
  }

  /** The body of `share` is over, with nothing left to give back. */
  close(share: BodyShare): void {
    this.#collected?.unregister(share);
  }

  add(bytes: number, share: BodyShare): void {
    share.bytes += bytes;
    const queued = (this.#counters.queuedBytes += bytes);
    if (queued > this.#counters.peakQueuedBytes) this.#counters.peakQueuedBytes = queued;
  }

  /** Unread bytes of bodies whose sender has ended. */
  get endedBytes(): number {
    return this.#endedBytes;
  }

  /** The end of the body of `share` arrived: what it still has queued counts as `endedBytes` too. */
  ended(share: BodyShare): void {
    share.ended = true;
    this.#endedBytes += share.bytes;
  }

  /** `bytes` of the body of `share` were read or dropped. */
  remove(bytes: number, share: BodyShare): void {
    if (bytes === 0) return;
    share.bytes -= bytes;
    if (share.ended) this.#endedBytes -= bytes;
    this.#counters.queuedBytes -= bytes;
    if (this.#held.size > 0 && this.#counters.queuedBytes <= this.maxBytes) {
      const held = [...this.#held];
      this.#held.clear();
      for (const ref of held) ref.get()?.flushAcks();
    }
  }

  /** Whether `receiver`, with `backlog` bytes of its own queued, must hold back its ack for now. */
  holds(receiver: BodyReceiver, backlog: number): boolean {
    if (backlog === 0 || this.#counters.queuedBytes <= this.maxBytes) {
      this.#held.delete(receiver.ref);
      return false;
    }
    if (!this.#held.has(receiver.ref)) {
      this.#held.add(receiver.ref);
      this.#counters.acksWithheld++;
    }
    return true;
  }

  forget(receiver: BodyReceiver): void {
    this.#held.delete(receiver.ref);
  }
}

/**
 * The coalesced-ack timer of one connection (`ackCoalesce`), shared by every body it receives. A
 * body with consumed bytes not yet acknowledged joins the due set; one timer per connection flushes
 * the whole set `delayMs` after the first of them joined, so each ack goes out at most `delayMs`
 * after its first byte was consumed. A body that ends, reaches `bytes` or flushes otherwise leaves
 * the set, and the timer is never cleared or re-armed per body: a short response (one chunk, then
 * its end) costs a set insertion and removal, not a timer of its own. A timer armed and cleared
 * per request cost about 3 µs of client-thread CPU per 4 KiB request (bench/transport,
 * fetch-json-4k, profiled), which made `ackCoalesce` lose 7 to 11% of small-request throughput.
 * Once it fires with nothing due, the timer is not re-armed until a body has bytes to acknowledge.
 */
export class AckCoalescer {
  readonly bytes: number;
  readonly delayMs: number;
  readonly #due = new Set<BodyReceiver>();
  #timer: ReturnType<typeof setTimeout> | undefined;

  constructor({ bytes, delayMs }: AckCoalesceOptions) {
    this.bytes = bytes;
    this.delayMs = delayMs;
  }

  /** `receiver` has consumed bytes to acknowledge: flush it with the next tick of the timer. */
  schedule(receiver: BodyReceiver): void {
    this.#due.add(receiver);
    if (this.#timer !== undefined) return;
    this.#timer = setTimeout(this.#fire, this.delayMs);
    // A pending ack must not keep a process alive; browsers' timers have no `unref`.
    if (typeof this.#timer === "object" && typeof this.#timer.unref === "function") this.#timer.unref();
  }

  /** Remove a receiver with no pending acknowledgement. */
  forget(receiver: BodyReceiver): void {
    this.#due.delete(receiver);
  }

  readonly #fire = (): void => {
    this.#timer = undefined;
    if (this.#due.size === 0) return;
    const due = [...this.#due];
    this.#due.clear();
    for (const receiver of due) receiver.flushAcks();
  };
}

export interface BodyReceiverOptions {
  /** Sends an ack for `bytes` consumed. */
  ack: (bytes: number) => void;
  /** The consumer cancelled the stream. */
  onCancel: (reason: unknown) => void;
  /**
   * A chunk would have queued more than the whole connection budget for this one body: the sender
   * ignores flow control (or its window exceeds `maxQueuedBytes`). The chunk was dropped; the
   * caller fails the request.
   */
  onOverflow: () => void;
  /** The consumer took the last queued chunk: from here on it waits for the sender. */
  onDrained?: () => void;
  /** The body was garbage-collected, so nobody can read it any more. Must not reference the body. */
  onCollected?: () => void;
  budget: ReceiveBudget;
  counters: Counters;
  /** Coalesce acks through the connection's timer; without it each consumed chunk is acked at once. */
  coalesce?: AckCoalescer;
}

/**
 * The receiver's half: a `ReadableStream` fed by incoming chunks that acknowledges each chunk when
 * the consumer takes it (not when it arrives), so the sender's window measures what is still
 * buffered here. With `coalesce`, consumed bytes accumulate and go out as one ack once `bytes` are
 * reached or `delayMs` after the first of them, whichever comes first; acks only ever cover bytes
 * consumed. Once the body is over (its sender's `end()`, `stopAcks()`, `finish()`, `error()`,
 * cancel) no ack is sent and nothing of it is left on the connection's timer.
 */
export class BodyReceiver {
  readonly stream: ReadableStream<Uint8Array>;
  /** For whoever feeds this body and must not keep it alive once its consumer is gone. */
  readonly ref: BodyRef;
  #controller!: ReadableStreamDefaultController<Uint8Array>;
  #queue: Uint8Array[] = [];
  #queuedBytes = 0;
  #ended = false;
  readonly #share: BodyShare;
  #waiting = false;
  #done = false;
  #acksStopped = false;
  #pendingAck = 0;
  #pendingCount = 0;
  readonly #options: BodyReceiverOptions;

  constructor(options: BodyReceiverOptions) {
    this.#options = options;
    this.ref = new BodyRef(this);
    this.#share = options.budget.open(this, options.onCollected);
    this.stream = new ReadableStream<Uint8Array>(
      {
        start: (controller) => {
          this.#controller = controller;
        },
        pull: () => {
          const chunk = this.#queue.shift();
          if (chunk) {
            this.#queuedBytes -= chunk.byteLength;
            options.budget.remove(chunk.byteLength, this.#share);
            this.#deliver(chunk);
            if (!this.backlogged) options.onDrained?.();
          } else if (this.#ended) this.#close();
          else {
            this.#waiting = true;
            this.ref.hold(this);
          }
        },
        cancel: (reason) => {
          this.#finalize();
          options.onCancel(reason);
        },
      },
      // Only pull when a read is pending, so acks track consumption.
      { highWaterMark: 0 },
    );
  }

  /** Whether received chunks are waiting for the consumer. */
  get backlogged(): boolean {
    return this.#queue.length > 0;
  }

  push(chunk: Uint8Array): void {
    if (this.#done || this.#ended) return;
    if (this.#waiting) {
      this.#waiting = false;
      this.ref.release();
      this.#deliver(chunk);
      return;
    }
    if (this.#queuedBytes + chunk.byteLength > this.#options.budget.maxBytes) {
      this.#options.onOverflow();
      return;
    }
    this.#queue.push(chunk);
    this.#queuedBytes += chunk.byteLength;
    this.#options.budget.add(chunk.byteLength, this.#share);
  }

  /**
   * A body end discards pending acknowledgements. Queued chunks remain readable.
   */
  end(): void {
    if (this.#ended || this.#done) return;
    this.stopAcks();
    this.#ended = true;
    this.#options.budget.ended(this.#share);
    if (this.#waiting && this.#queue.length === 0) this.#close();
  }

  /**
   * Ends the body whether or not the sender finished: queued chunks are dropped, a pending read
   * settles with `done`, later reads do too. For a request whose response is already complete,
   * so a handler still reading the upload stops instead of waiting for chunks that stopped coming.
   */
  finish(): void {
    if (this.#done) return;
    this.#drop();
    this.#ended = true;
    if (this.#waiting) this.#close();
  }

  error(err: unknown): void {
    if (this.#done) return;
    this.#finalize();
    this.#controller.error(err);
  }

  /**
   * The sender is done with this body (the request completed): what is queued can still be read,
   * but acks would reach nobody, so none are sent and pending ones are dropped with their timer.
   */
  stopAcks(): void {
    if (this.#acksStopped) return;
    this.#acksStopped = true;
    this.#pendingAck = 0;
    this.#pendingCount = 0;
    this.#options.coalesce?.forget(this);
    this.#options.budget.forget(this);
  }

  /** Sends the consumed bytes not yet acknowledged, unless the connection budget holds them back. */
  flushAcks(): void {
    this.#options.coalesce?.forget(this);
    if (this.#acksStopped || this.#pendingAck === 0) return;
    if (this.#options.budget.holds(this, this.#queuedBytes)) return;
    const bytes = this.#pendingAck;
    this.#options.counters.acksCoalesced += this.#pendingCount - 1;
    this.#pendingAck = 0;
    this.#pendingCount = 0;
    this.#options.ack(bytes);
  }

  #deliver(chunk: Uint8Array): void {
    this.#controller.enqueue(chunk);
    this.#consumed(chunk.byteLength);
  }

  #consumed(bytes: number): void {
    if (this.#acksStopped) return;
    this.#pendingAck += bytes;
    this.#pendingCount++;
    const { coalesce } = this.#options;
    if (!coalesce || this.#pendingAck >= coalesce.bytes) this.flushAcks();
    else coalesce.schedule(this);
  }

  /** Drops the queue and everything ack-related; the stream itself is settled by the caller. */
  #drop(): void {
    this.stopAcks();
    this.#queue = [];
    const queued = this.#queuedBytes;
    this.#queuedBytes = 0;
    this.#options.budget.remove(queued, this.#share);
  }

  #close(): void {
    if (this.#done) return;
    this.#waiting = false;
    this.#finalize();
    this.#controller.close();
  }

  /** The stream is about to settle: nothing arrives, is read or needs reclaiming after this. */
  #finalize(): void {
    this.#done = true;
    this.#drop();
    this.ref.release();
    this.#options.budget.close(this.#share);
  }
}
