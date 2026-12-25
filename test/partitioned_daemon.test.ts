import {describe, expect, it} from "@jest/globals";
import {PartitionedDaemon} from "../src";
import {Daemon} from "../src/daemon";

describe("PartitionedDaemon", () => {
    it("processes events and preserves per-key order across partitions", async () => {
        const handledByKey = new Map<number, number[]>();
        const controller = new AbortController();

        const handleFn = async (_signal: AbortSignal, event: { key: number; seq: number }) => {
            const list = handledByKey.get(event.key) ?? [];
            list.push(event.seq);
            handledByKey.set(event.key, list);
        };

        const daemon = new PartitionedDaemon<{ key: number; seq: number }, AbortSignal>(
            () => new Daemon(controller.signal, handleFn, 5),
            3,
            (event) => event.key
        );

        for (let key = 0; key < 3; key++) {
            for (let seq = 0; seq < 5; seq++) {
                await daemon.pushEvent({key, seq});
            }
        }

        await daemon.close();

        for (let key = 0; key < 3; key++) {
            expect(handledByKey.get(key)).toEqual([0, 1, 2, 3, 4]);
        }
    });

    it("routes keys beyond the 32-bit range consistently, without truncation", async () => {
        const handled: number[] = [];
        const controller = new AbortController();
        const bigKey = 2 ** 32 + 5; // exceeds Int32 range; would wrap under bitwise truncation

        const daemon = new PartitionedDaemon<{ key: number; seq: number }, AbortSignal>(
            () =>
                new Daemon(
                    controller.signal,
                    async (_signal, event) => {
                        handled.push(event.seq);
                    },
                    5
                ),
            4,
            (event) => event.key
        );

        for (let seq = 0; seq < 5; seq++) {
            await daemon.pushEvent({key: bigKey, seq});
        }

        await daemon.close();

        expect(handled).toEqual([0, 1, 2, 3, 4]);
    });

    it("routes negative keys to a valid partition instead of throwing", async () => {
        const handled: number[] = [];
        const controller = new AbortController();

        const daemon = new PartitionedDaemon<number, AbortSignal>(
            () =>
                new Daemon(
                    controller.signal,
                    async (_signal, event) => {
                        handled.push(event);
                    },
                    5
                ),
            4,
            (event) => event
        );

        await daemon.pushEvent(-1);
        await daemon.close();

        expect(handled).toEqual([-1]);
    });

    it("stops accepting new events after close", async () => {
        const controller = new AbortController();
        const daemon = new PartitionedDaemon<number, AbortSignal>(
            () => new Daemon(controller.signal, async () => {
            }, 1),
            2,
            (event) => event
        );

        await daemon.pushEvent(1);
        await daemon.close();

        const result = await daemon.pushEvent(2);
        expect(result).toBe(false);
    });

    it("lets each partition own independent local state via its own factory call", async () => {
        const controller = new AbortController();
        const partitionCount = 3;
        // each partition gets its own log because the factory is called fresh per index
        const logs: number[][] = Array.from({length: partitionCount}, () => []);

        const daemon = new PartitionedDaemon<{ key: number; seq: number }, AbortSignal>(
            (i) =>
                new Daemon(
                    controller.signal,
                    async (_signal, event) => {
                        logs[i].push(event.seq);
                    },
                    5
                ),
            partitionCount,
            (event) => event.key
        );

        for (let key = 0; key < partitionCount; key++) {
            for (let seq = 0; seq < 4; seq++) {
                await daemon.pushEvent({key, seq});
            }
        }

        await daemon.close();

        // if partitions shared state, every log would contain all 12 events instead of just its own 4
        for (let key = 0; key < partitionCount; key++) {
            expect(logs[key]).toEqual([0, 1, 2, 3]);
        }
    });

    it("rejects a non-positive partition count", () => {
        const controller = new AbortController();
        expect(
            () =>
                new PartitionedDaemon<number, AbortSignal>(
                    () => new Daemon(controller.signal, async () => {
                    }),
                    0,
                    (event) => event
                )
        ).toThrow("partitionCount must be greater than 0");
    });

  it("gives up a push to a full partition when its signal aborts", async () => {
    const daemon = new PartitionedDaemon<number, AbortSignal>(
      () => new Daemon(new AbortController().signal, () => new Promise<void>(() => {}), 1),
      2,
      (event) => event
    );
    expect(daemon.tryPushEvent(0)).toBe(true); // Being handled.
    expect(daemon.tryPushEvent(2)).toBe(true); // In the buffer.
    const controller = new AbortController();
    const waiting = daemon.pushEvent(4, { signal: controller.signal });
    controller.abort();
    expect(await waiting).toBe(false);
  });

  describe("done", () => {
    const failing = (error: Error, observe?: (err: unknown) => void) => {
      const handled: number[] = [];
      const daemon = new PartitionedDaemon<number, AbortSignal>(
        () => {
          const partition = new Daemon<number, AbortSignal>(new AbortController().signal, async (_signal, event) => {
            if (event === 0) throw error;
            handled.push(event);
          });
          if (observe) partition.done.catch(observe);
          return partition;
        },
        2,
        (event) => event
      );
      return { daemon, handled };
    };

    it("resolves once every partition has ended", async () => {
      const { daemon, handled } = failing(new Error("unused"));
      const ended = daemon.done.then(() => handled.slice().sort());
      for (const event of [1, 2, 3, 4]) daemon.tryPushEvent(event);
      void daemon.close();
      expect(await ended).toEqual([1, 2, 3, 4]);
    });

    it("rejects as soon as one partition fails, while the others go on", async () => {
      const error = new Error("boom");
      const { daemon, handled } = failing(error);
      const ended = daemon.done;
      daemon.tryPushEvent(0);
      await expect(ended).rejects.toBe(error);
      expect(daemon.tryPushEvent(2)).toBe(false);
      expect(daemon.tryPushEvent(1)).toBe(true);
      await daemon.close();
      expect(handled).toEqual([1]);
    });

    it("leaves nothing unhandled when the owner observes the partitions instead", async () => {
      const unhandled: unknown[] = [];
      const note = (err: unknown) => unhandled.push(err);
      process.on("unhandledRejection", note);
      const observed: unknown[] = [];
      const error = new Error("boom");
      const { daemon } = failing(error, (err) => observed.push(err));
      daemon.tryPushEvent(0);
      await new Promise((r) => setTimeout(r, 20));
      process.off("unhandledRejection", note);
      expect(observed).toEqual([error]);
      expect(unhandled).toEqual([]);
    });
  });

  it("accepts nothing right after its partitions are aborted", async () => {
    const controller = new AbortController();
    const daemon = new PartitionedDaemon<number, AbortSignal>(
      () => new Daemon(controller.signal, async () => {}),
      2,
      (event) => event
    );
    controller.abort();
    expect([daemon.tryPushEvent(0), daemon.tryPushEvent(1)]).toEqual([false, false]);
    expect(await daemon.pushEvent(0)).toBe(false);
  });

  it("keeps reporting the first failure on done, whichever partition it came from", async () => {
    const errors = [new Error("p0"), new Error("p1")];
    const daemon = new PartitionedDaemon<number, AbortSignal>(
      (index) =>
        new Daemon<number, AbortSignal>(new AbortController().signal, async () => {
          throw errors[index];
        }),
      2,
      (event) => event
    );
    const done = daemon.done;
    const first = expect(done).rejects.toBe(errors[1]);
    daemon.tryPushEvent(1);
    await first;
    daemon.tryPushEvent(0);
    await daemon.close();
    expect(daemon.done).toBe(done);
    await expect(daemon.done).rejects.toBe(errors[1]);
  });
});
