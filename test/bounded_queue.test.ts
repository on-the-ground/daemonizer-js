import { describe, it, expect } from "@jest/globals";
import { BoundedQueue, errZeroCapacity } from "../src/bounded_queue";

describe("BoundedQueue", () => {
  it("throws on zero capacity", () => {
    expect(() => new BoundedQueue(0)).toThrow(errZeroCapacity);
  });

  it("pushes and pulls values", async () => {
    const boundedqueue = new BoundedQueue<number>(2);
    boundedqueue.tryPush(1);
    boundedqueue.tryPush(2);

    const it = boundedqueue[Symbol.asyncIterator]();
    expect((await it.next()).value).toBe(1);
    expect((await it.next()).value).toBe(2);
  });

  it("waits for future value", async () => {
    const boundedqueue = new BoundedQueue<number>(1);
    const it = boundedqueue[Symbol.asyncIterator]();
    const promise = it.next();
    boundedqueue.tryPush(42);
    const result = await promise;
    expect(result.value).toBe(42);
  });

  it("handles close properly", async () => {
    const boundedqueue = new BoundedQueue<number>(1);
    boundedqueue.tryPush(42);
    boundedqueue.close();
    const it = boundedqueue[Symbol.asyncIterator]();
    const result = await it.next();
    expect(result.value).toBe(42);
    const result2 = await it.next();
    expect(result2.done).toBe(true);
  });

  it("keeps the order of pushes that wait for room, whenever newcomers arrive", async () => {
    // Taking an item frees room, and a newcomer may show up a few microtasks later. At none of
    // those moments may it get ahead of the ones already waiting.
    for (let delay = 0; delay < 8; delay++) {
      const queue = new BoundedQueue<string>(1);
      const pushed: string[] = [];
      const pushes: Promise<boolean>[] = [];
      const push = (value: string) => {
        pushed.push(value);
        pushes.push(queue.push(value));
      };
      for (const value of ["a", "b", "c", "d"]) push(value);

      const first = queue.next(); // Not awaited yet: that alone would outlast the moment.
      for (let i = 0; i < delay; i++) await null;
      if (queue.tryPush("tried")) pushed.push("tried");
      push("late");
      const taken = [(await first).value];
      while (taken.length < pushed.length) taken.push((await queue.next()).value);

      expect(taken).toEqual(pushed);
      expect(await Promise.all(pushes)).toEqual(pushes.map(() => true));
    }
  });

  it("refuses tryPush while pushes wait for room, even right after an item is taken", async () => {
    const queue = new BoundedQueue<string>(1);
    queue.tryPush("a");
    const waiting = queue.push("b");
    const taken = queue.next();
    expect(queue.tryPush("c")).toBe(false);
    expect((await taken).value).toBe("a");
    expect(await waiting).toBe(true);
    expect((await queue.next()).value).toBe("b");
  });

  it("never holds more than its capacity", async () => {
    const queue = new BoundedQueue<number>(2);
    for (let i = 0; i < 6; i++) void queue.push(i);
    for (let i = 0; i < 6; i++) {
      expect(queue.size).toBe(Math.min(2, 6 - i));
      expect((await queue.next()).value).toBe(i);
    }
    expect(queue.isEmpty).toBe(true);
  });

  it("turns waiting pushes away on close, and still hands out what it holds", async () => {
    const queue = new BoundedQueue<string>(1);
    queue.tryPush("held");
    const waiting = [queue.push("b"), queue.push("c")];
    queue.close();
    expect(await Promise.all(waiting)).toEqual([false, false]);
    expect((await queue.next()).value).toBe("held");
    expect((await queue.next()).done).toBe(true);
  });
});
