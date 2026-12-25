import { launchEventLoop } from "./event_loop";
import { BoundedQueue, PushOptions } from "./bounded_queue";
import { TaskGroup } from "./task_group";
import { isSignalSource, signalFrom, SignalSource } from "./abort";
import { nanoid } from "nanoid";

/** * Daemon is a utility class that manages an event loop processing events
 * from a bounded queue. It allows pushing events to the queue and handles them
 * asynchronously using a provided handler function.
 * It supports graceful shutdown and ensures that all events are processed before closing.
 *
 * @template E - The type of events to handle.
 * @template S - The signal source type (a raw AbortSignal or an object embedding one).
 * @param signalSource - An AbortSignal (or SignalSource) to allow cancellation of the event loop.
 * @param handleEvent - A function that processes each event. It should return a
 * Promise that resolves when the event is handled.
 * @param bufferSize - The size of the bounded queue buffer. Defaults to 10.
 * @param loopIntervalMs - Interval in milliseconds used for two purposes:
 *   (1) to periodically yield control to the JS event loop for fairness,
 *   (2) if `strictInterval` is enabled, to enforce a per-event processing timeout.
 *   Defaults to 8ms (roughly 60fps frame budget).
 * @param strictInterval - If true, each event handler must complete within
 *   `loopIntervalMs`, otherwise it is aborted. If false, handlers may take longer
 *   but yielding still happens at the interval. Defaults to false.
 */
export class Daemon<E, S extends SignalSource> {
  readonly id = nanoid();
  readonly tg: TaskGroup;
  readonly eventStream: BoundedQueue<E>;
  /** * Settles when the event loop has ended and the daemon accepts no more events: resolves after
   * `close()` or an abort, rejects with the error that the handler threw. An `AbortError` of
   * the handler's own work is such an error; only the daemon's signal makes an abort.
   *
   * Attach a handler right after creating the daemon. A failure that nobody observes is an
   * unhandled rejection, so that it does not go unnoticed.
   */
  readonly done: Promise<void>;
  private readonly signal: AbortSignal;
  constructor(
    signalSource: S,
    handleEvent: (signalSource: S, event: E) => Promise<void>,
    bufferSize: number = 10,
    loopIntervalMs: number = 8,
    strictInterval: boolean = false
  ) {
    if (!isSignalSource(signalSource)) throw new Error("invalid signalSource");
    const tg = new TaskGroup();
    const eventStream = new BoundedQueue<E>(bufferSize);
    // The constructor does not wait for the loop. How it ends is for the owner to observe on `done`.
    // The lifecycle is tracked via the provided TaskGroup, which also covers closing the queue:
    // nobody takes events any more by then, so nobody may push one or wait to.
    tg.add(1);
    this.done = launchEventLoop(
      signalSource,
      tg,
      eventStream,
      handleEvent,
      loopIntervalMs,
      strictInterval
    ).finally(() => {
      eventStream.close();
      tg.done();
    });
    this.signal = signalFrom(signalSource);
    this.eventStream = eventStream;
    this.tg = tg;
  }

  /** * Closes the event handler, stopping it from accepting new events.
   * It waits for the event loop to finish processing all events before resolving.
   * It also resolves if the loop ended with an error, which only `done` tells.
   */
  close = async () => {
    this.eventStream.close();
    // Wait for the event loop to finish processing.
    await this.tg.wait();
  };

  /** * Pushes an event to the event stream.
   * Returns true if the event was successfully pushed, false if the event handler is closed
   * or aborted or its loop has ended, or if `options.signal` aborts while the event waits for room.
   *
   * @param event - The event to push to the event stream.
   * @param options.signal - Gives up waiting for room. Has no effect on an event already pushed.
   */
  pushEvent = async (event: E, options?: PushOptions): Promise<boolean> => {
    // The queue closes a moment after an abort. Until then, nothing it takes would be handled.
    if (this.signal.aborted) return false;
    return this.eventStream.push(event, options);
  };

  /** * Pushes an event to the event stream without waiting.
   * Returns true if the event was successfully pushed, false if the queue is full or closed
   * or the event handler is aborted.
   *
   * @param event - The event to push to the event stream.
   */
  tryPushEvent = (event: E): boolean => {
    if (this.signal.aborted) return false;
    return this.eventStream.tryPush(event);
  };
}
