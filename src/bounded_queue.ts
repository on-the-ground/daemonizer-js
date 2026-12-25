export class ErrZeroCapacity extends Error {
  constructor() {
    super("Capacity must be greater than 0");
    this.name = new.target.name;
  }
}
export const errZeroCapacity = new ErrZeroCapacity();

export type PushOptions = {
  /** Gives up waiting for room when it aborts. */
  signal?: AbortSignal;
};

/** * A bounded queue that allows asynchronous producers and consumers to interact.
 * It supports pushing items, closing the queue, and iterating over the items.
 * If the queue is full, producers will wait until space is available or fail fast.
 * Values come out in the order they were pushed, those that had to wait included.
 * If the queue is empty, consumers will wait until items are available.
 * If the queue is closed, consumers will receive a done signal.
 */
export class BoundedQueue<T> implements AsyncIterable<T> {
  private readonly buffer: T[] = [];
  private readonly waitingConsumers: ((res: IteratorResult<T>) => void)[] = [];
  // Oldest first. Producers only wait while the buffer is full, so a value never gets ahead of theirs.
  private readonly waitingProducers = new Set<{
    value: T;
    signal?: AbortSignal;
    resolve: (accepted: boolean) => void;
  }>();
  private closed = false;

  constructor(private readonly capacity: number) {
    if (capacity <= 0) throw errZeroCapacity;
  }

  private tryPushInternal = (value: T): boolean => {
    if (this.waitingConsumers.length > 0) {
      const resolve = this.waitingConsumers.shift()!;
      resolve({ value, done: false });
      return true;
    }

    if (this.buffer.length < this.capacity) {
      this.buffer.push(value);
      return true;
    }

    return false; // overflow
  };

  /** * Attempts to push a value into the queue without waiting.
   * Returns true if successful, false if the queue is full or closed.
   */
  tryPush = (value: T): boolean => {
    if (this.closed) return false;
    return this.tryPushInternal(value);
  };

  /** * Pushes a value into the queue, waiting if necessary until space is available.
   * Returns true if successful, false if the queue is closed or `options.signal` aborts first.
   *
   * When the signal aborts, the value leaves the line at once and the queue keeps no reference to
   * it. A value already in the queue is not affected.
   */
  push = async (value: T, options?: PushOptions): Promise<boolean> => {
    const signal = options?.signal;
    if (this.closed || signal?.aborted) return false;
    if (this.tryPushInternal(value)) return true;
    return new Promise<boolean>((settle) => {
      const giveUp = () => {
        this.waitingProducers.delete(producer);
        settle(false);
      };
      const producer = {
        value,
        signal,
        resolve: (accepted: boolean) => {
          signal?.removeEventListener("abort", giveUp);
          settle(accepted);
        },
      };
      // Before joining the line, so that a bad signal rejects this push and leaves the queue as it was.
      signal?.addEventListener("abort", giveUp, { once: true });
      this.waitingProducers.add(producer);
    });
  };

  /** * Closes the queue, signaling that no more items will be added.
   * All waiting consumers will be resolved with a done signal.
   * Waiting producers will be resolved with false.
   */
  close = () => {
    if (this.closed) return;
    this.closed = true;
    for (const resolve of this.waitingConsumers) {
      resolve({ value: undefined, done: true });
    }
    this.waitingConsumers.length = 0;
    for (const { resolve } of this.waitingProducers) {
      resolve(false);
    }
    this.waitingProducers.clear();
  };

  private nextInternal = (): Promise<IteratorResult<T>> => {
    if (this.buffer.length > 0) {
      const value = this.buffer.shift()!;
      // Fill the room at once. Waking the producer to push again would let others in first.
      for (const producer of this.waitingProducers) {
        this.waitingProducers.delete(producer);
        // Its signal may have aborted without its own listener having run yet.
        const accepted = !producer.signal?.aborted;
        if (accepted) this.buffer.push(producer.value);
        producer.resolve(accepted);
        if (accepted) break;
      }
      return Promise.resolve({ value, done: false });
    }

    if (this.closed) {
      return Promise.resolve({ value: undefined, done: true });
    }

    return new Promise<IteratorResult<T>>((resolve) => {
      this.waitingConsumers.push(resolve);
    });
  };

  /** * Returns the next item from the queue, waiting if necessary until an item is available.
   * If the queue is closed, it resolves with a done signal.
   */
  next = async (): Promise<IteratorResult<T>> => {
    return await this.nextInternal();
  };

  /** * Returns an async iterator for the queue, allowing iteration over its items.
   * The iterator will yield items until the queue is closed.
   */
  [Symbol.asyncIterator] = (): AsyncIterator<T> => {
    const boundedqueue = this;
    return {
      async next() {
        return await boundedqueue.nextInternal();
      },
    };
  };

  get isClosed() {
    return this.closed;
  }

  get size() {
    return this.buffer.length;
  }

  get isEmpty() {
    return this.buffer.length === 0;
  }
}
