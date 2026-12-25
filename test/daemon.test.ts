import { describe, it, expect } from "@jest/globals";
import { getEventListeners } from "node:events";
import { timeoutError, withTimeout } from "../src/abort";
import { Daemon } from "../src/daemon";

describe("Daemon", () => {
  it("processes events correctly and shuts down", async () => {
    const handled: number[] = [];
    const controller = new AbortController();

    const handleFn = async (_signal: AbortSignal, event: number) => {
      handled.push(event);
    };

    const daemon = new Daemon<number, AbortSignal>(
      controller.signal,
      handleFn,
      3
    );

    await daemon.pushEvent(1);
    await daemon.pushEvent(2);
    await daemon.pushEvent(3);

    // Give the loop some time to process the events
    await new Promise((r) => setTimeout(r, 10));

    await daemon.close();

    expect(handled).toEqual([1, 2, 3]);
  });

  it("stops accepting new events after close", async () => {
    const abortController = new AbortController();
    const daemon = new Daemon<number, AbortSignal>(
      abortController.signal,
      async () => {},
      1
    );

    await daemon.pushEvent(1);
    await daemon.close();

    const result = await daemon.pushEvent(2);
    expect(result).toBe(false);
  });

  it("tryPushEvent accepts when there is room and rejects when full or closed", async () => {
    const abortController = new AbortController();
    const daemon = new Daemon<number, AbortSignal>(
      abortController.signal,
      async () => new Promise((r) => setTimeout(r, 50)),
      1
    );

    // The loop is already waiting on the queue, so `1` is handed straight to it
    // and the buffer (capacity 1) stays empty.
    expect(daemon.tryPushEvent(1)).toBe(true);
    // Now the buffer holds `2` while `1` is being handled.
    expect(daemon.tryPushEvent(2)).toBe(true);
    // The buffer is full, so `3` is rejected.
    expect(daemon.tryPushEvent(3)).toBe(false);

    await daemon.close();

    expect(daemon.tryPushEvent(4)).toBe(false);
  });

  it("settles the pushes that wait for room, and turns later ones away, after an abort", async () => {
    const controller = new AbortController();
    const stuck = () => new Promise<void>(() => {});
    const daemon = new Daemon<number, AbortSignal>(controller.signal, stuck, 1);
    expect(daemon.tryPushEvent(1)).toBe(true); // Being handled.
    expect(daemon.tryPushEvent(2)).toBe(true); // In the buffer.
    const waiting = daemon.pushEvent(3);
    controller.abort();
    expect(await waiting).toBe(false);
    expect(await daemon.pushEvent(4)).toBe(false);
    expect(daemon.tryPushEvent(5)).toBe(false);
    await daemon.close();
  });

  it("lets nothing more in when it is aborted between two events", async () => {
    const controller = new AbortController();
    const seen: number[] = [];
    const daemon = new Daemon<number, AbortSignal>(
      controller.signal,
      async (_signal, event) => {
        seen.push(event);
        setTimeout(() => controller.abort(), 0); // Fires while the loop yields.
      },
      1,
      0
    );
    daemon.tryPushEvent(1);
    daemon.tryPushEvent(2);
    const waiting = daemon.pushEvent(3);
    await daemon.tg.wait();
    expect(daemon.eventStream.isClosed).toBe(true);
    expect(daemon.tryPushEvent(4)).toBe(false);
    expect(await waiting).toBe(false);
    expect(seen).toEqual([1]);
  });

  it("gives up a push when its own signal aborts, and goes on", async () => {
    const handled: number[] = [];
    let release = () => {};
    const released = new Promise<void>((resolve) => (release = resolve));
    const daemon = new Daemon<number, AbortSignal>(
      new AbortController().signal,
      async (_signal, event) => {
        await released;
        handled.push(event);
      },
      1
    );
    daemon.tryPushEvent(1);
    daemon.tryPushEvent(2);
    const controller = new AbortController();
    const cancelled = daemon.pushEvent(3, { signal: controller.signal });
    const kept = daemon.pushEvent(4);
    controller.abort();
    expect(await cancelled).toBe(false);
    release();
    expect(await kept).toBe(true);
    await daemon.close();
    expect(handled).toEqual([1, 2, 4]);
  });

  it("leaves no listener on its signal per event with strictInterval", async () => {
    const controller = new AbortController();
    const daemon = new Daemon<number, AbortSignal>(controller.signal, async () => {}, 10, 1000, true);
    for (let i = 0; i < 50; i++) await daemon.pushEvent(i);
    await daemon.close();
    expect(getEventListeners(controller.signal, "abort")).toHaveLength(0);
  });

  describe("done", () => {
    it("resolves once the events in the queue are handled after close", async () => {
      const handled: number[] = [];
      const daemon = new Daemon<number, AbortSignal>(new AbortController().signal, async (_signal, event) => {
        handled.push(event);
      });
      const ended = daemon.done.then(() => handled.slice());
      for (const event of [1, 2, 3]) daemon.tryPushEvent(event);
      void daemon.close();
      expect(await ended).toEqual([1, 2, 3]);
    });

    it("resolves on abort, whatever the reason, even if the handler is stuck", async () => {
      const controller = new AbortController();
      const daemon = new Daemon<number, AbortSignal>(controller.signal, () => new Promise<void>(() => {}));
      daemon.tryPushEvent(1);
      controller.abort(new Error("shutting down"));
      await expect(daemon.done).resolves.toBeUndefined();
    });

    it("rejects with the handler's error once nothing more is accepted, and close still resolves", async () => {
      const handled: number[] = [];
      const error = new Error("boom");
      const daemon = new Daemon<number, AbortSignal>(
        new AbortController().signal,
        async (_signal, event) => {
          handled.push(event);
          throw error;
        },
        1
      );
      daemon.tryPushEvent(1);
      daemon.tryPushEvent(2);
      const waiting = daemon.pushEvent(3);
      await expect(daemon.done).rejects.toBe(error);
      expect(daemon.tryPushEvent(4)).toBe(false);
      expect(await waiting).toBe(false);
      await expect(daemon.close()).resolves.toBeUndefined();
      expect(handled).toEqual([1]);
    });
  });

  for (const when of ["before", "after"] as const) {
    it(`accepts nothing right after an abort that came ${when} its creation`, async () => {
      const controller = new AbortController();
      const handled: number[] = [];
      if (when === "before") controller.abort();
      const daemon = new Daemon<number, AbortSignal>(controller.signal, async (_signal, event) => {
        handled.push(event);
      });
      if (when === "after") controller.abort();

      expect(daemon.tryPushEvent(1)).toBe(false); // Before the loop had a chance to end.
      expect(await daemon.pushEvent(2)).toBe(false);
      await daemon.tg.wait();
      expect(handled).toEqual([]);
    });
  }

  describe("a timeout", () => {
    const never = () => new Promise<void>(() => {});

    for (const strictInterval of [false, true]) {
      const mode = strictInterval ? "strict" : "not strict";

      it(`of the handler's own work is its failure (${mode})`, async () => {
        const seen: number[] = [];
        const daemon = new Daemon<number, AbortSignal>(
          new AbortController().signal,
          async (signal, event) => {
            seen.push(event);
            if (event === 1) await withTimeout(never, 5, signal);
          },
          10,
          1000,
          strictInterval
        );
        daemon.tryPushEvent(1);
        daemon.tryPushEvent(2);
        await expect(daemon.done).rejects.toBe(timeoutError);
        expect(seen).toEqual([1]);
      });
    }

    it("of the loop with strictInterval goes on to the next event, also when the handler has its own", async () => {
      const seen: number[] = [];
      const daemon = new Daemon<number, AbortSignal>(
        new AbortController().signal,
        async (signal, event) => {
          seen.push(event);
          if (event === 1) await never();
          if (event === 2) await withTimeout(never, 1000, signal);
        },
        10,
        5,
        true
      );
      for (const event of [1, 2, 3]) daemon.tryPushEvent(event);
      const ended = expect(daemon.done).resolves.toBeUndefined();
      await daemon.close();
      await ended;
      expect(seen).toEqual([1, 2, 3]);
    });

    it("that is the reason of its signal ends the daemon as an abort", async () => {
      for (const strictInterval of [false, true]) {
        const controller = new AbortController();
        const daemon = new Daemon<number, AbortSignal>(controller.signal, never, 10, 1000, strictInterval);
        daemon.tryPushEvent(1);
        await new Promise((r) => setTimeout(r, 1));
        controller.abort(timeoutError);
        await expect(daemon.done).resolves.toBeUndefined();
      }
    });
  });
});
