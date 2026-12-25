import { describe, it, expect } from "@jest/globals";
import { launchEventLoop } from "../src/event_loop";
import { BoundedQueue } from "../src/bounded_queue";
import { TaskGroup } from "../src/task_group";
import { setTimeout as sleep } from "node:timers/promises";

describe("launchEventLoop", () => {
  it("processes all events", async () => {
    const boundedqueue = new BoundedQueue<number>(10);
    const results: number[] = [];
    const controller = new AbortController();

    [1, 2, 3].forEach((v) => boundedqueue.tryPush(v));
    boundedqueue.close();

    const tg = new TaskGroup();
    launchEventLoop(controller.signal, tg, boundedqueue, async (_, e) => {
      results.push(e);
    });

    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(results).toEqual([1, 2, 3]);

    controller.abort();
    await tg.wait();
  });

  it("abort long running handler", async () => {
    const boundedqueue = new BoundedQueue<number>(10);
    const results: number[] = [];
    const controller = new AbortController();

    [1].forEach((v) => boundedqueue.tryPush(v));
    boundedqueue.close();

    const tg = new TaskGroup();
    const start = performance.now();
    const interval = 8;
    launchEventLoop(
      controller.signal,
      tg,
      boundedqueue,
      async (_, e) => {
        await new Promise((resolve) =>
          setTimeout(() => {
            results.push(e);
            resolve(null);
          }, 1000)
        );
      },
      interval,
      true
    );
    await tg.wait();
    const end = performance.now();
    const delta = end - start;
    expect(delta).toBeLessThan(50);
  });

  describe("ends quietly on abort, whatever the reason", () => {
    const reasons: [string, unknown][] = [
      ["the default", undefined],
      ["an Error", new Error("shutting down")],
      ["a string", "shutting down"],
      ["NaN", NaN],
      // What AbortSignal.timeout() aborts with.
      ["a TimeoutError", new DOMException("The operation timed out.", "TimeoutError")],
    ];

    for (const [name, reason] of reasons) {
      for (const strictInterval of [false, true]) {
        const mode = strictInterval ? "strict" : "not strict";

        it(`${name}, while waiting for an event (${mode})`, async () => {
          const controller = new AbortController();
          const loop = launchEventLoop(
            controller.signal,
            new TaskGroup(),
            new BoundedQueue<number>(1),
            async () => {},
            1000,
            strictInterval
          );
          controller.abort(reason);
          await expect(loop).resolves.toBeUndefined();
        });

        it(`${name}, while handling an event (${mode})`, async () => {
          const controller = new AbortController();
          const queue = new BoundedQueue<number>(1);
          queue.tryPush(1);
          let handling = () => {};
          const started = new Promise<void>((resolve) => (handling = resolve));
          const loop = launchEventLoop(
            controller.signal,
            new TaskGroup(),
            queue,
            () => {
              handling();
              return new Promise(() => {});
            },
            1000,
            strictInterval
          );
          await started;
          controller.abort(reason);
          await expect(loop).resolves.toBeUndefined();
        });
      }
    }
  });

  it("ends quietly when the handler aborts the loop itself and then fails", async () => {
    const unhandled: unknown[] = [];
    const note = (err: unknown) => unhandled.push(err);
    process.on("unhandledRejection", note);
    const controller = new AbortController();
    const queue = new BoundedQueue<number>(1);
    queue.tryPush(1);
    await launchEventLoop(controller.signal, new TaskGroup(), queue, async () => {
      controller.abort();
      await null;
      throw new Error("failed after abort");
    });
    await new Promise((resolve) => setTimeout(resolve, 10));
    process.off("unhandledRejection", note);
    expect(unhandled).toEqual([]);
  });

  for (const strictInterval of [false, true]) {
    const mode = strictInterval ? "strict" : "not strict";

    it(`fails on an AbortError that is not from its signal (${mode})`, async () => {
      const queue = new BoundedQueue<number>(1);
      queue.tryPush(1);
      const loop = launchEventLoop(
        new AbortController().signal,
        new TaskGroup(),
        queue,
        async () => {
          await sleep(1000, undefined, { signal: AbortSignal.abort() }); // Cancels its own work.
        },
        1000,
        strictInterval
      );
      await expect(loop).rejects.toMatchObject({ name: "AbortError" });

      queue.tryPush(2);
      const domException = new DOMException("cancelled", "AbortError"); // What fetch throws.
      const again = launchEventLoop(
        new AbortController().signal,
        new TaskGroup(),
        queue,
        () => Promise.reject(domException),
        1000,
        strictInterval
      );
      await expect(again).rejects.toBe(domException);
    });

    it(`ends quietly when its signal cancels the work of the handler (${mode})`, async () => {
      const controller = new AbortController();
      const queue = new BoundedQueue<number>(1);
      queue.tryPush(1);
      const loop = launchEventLoop(
        controller.signal,
        new TaskGroup(),
        queue,
        async (signal) => {
          await sleep(1000, undefined, { signal }); // Throws an AbortError of its own making.
        },
        1000,
        strictInterval
      );
      await sleep(5);
      controller.abort(new Error("shutting down"));
      await expect(loop).resolves.toBeUndefined();
    });
  }

  it("still fails on an error of the handler's own", async () => {
    const queue = new BoundedQueue<number>(1);
    queue.tryPush(1);
    const loop = launchEventLoop(new AbortController().signal, new TaskGroup(), queue, async () => {
      throw new Error("boom");
    });
    await expect(loop).rejects.toThrow("boom");
  });
});
