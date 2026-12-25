export class ErrZeroCapacity extends Error {
  constructor() {
    super("Capacity must be greater than 0");
    this.name = new.target.name;
  }
}
export const errZeroCapacity = new ErrZeroCapacity();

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
   * Returns true if successful, false if the queue is closed or `signal` aborts first.
   *
   * @param signal - Gives up the wait: the value leaves the line at once and the queue keeps no
   *   reference to it. Has no effect on a value already in the queue.
   */
  push = async (value: T, signal?: AbortSignal): Promise<boolean> => {
    if (this.closed || signal?.aborted) return false;
    if (this.tryPushInternal(value)) return true;
    return new Promise<boolean>((settle) => {
      const giveUp = () => {
        this.waitingProducers.delete(producer);
        settle(false);
      };
      const producer = {
        value,
        resolve: (accepted: boolean) => {
          signal?.removeEventListener("abort", giveUp);
          settle(accepted);
        },
      };
      this.waitingProducers.add(producer);
      signal?.addEventListener("abort", giveUp, { once: true });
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
      const [producer] = this.waitingProducers;
      if (producer) {
        this.waitingProducers.delete(producer);
        this.buffer.push(producer.value);
        producer.resolve(true);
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
