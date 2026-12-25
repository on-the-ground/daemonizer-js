import {
  signalFrom,
  SignalSource,
  timeoutError,
  withAbort,
  withTimeout,
} from "./abort";
import { MacroTaskYielder } from "./macro_task_yielder";
import { TaskGroup } from "./task_group";

/**
 * Launches an event loop that processes events from an async iterable.
 * It handles each event using the provided handler function and yields control
 * to allow other macro tasks to run periodically.
 *
 * @param signal - An AbortSignal to allow cancellation of the loop.
 * @param taskGroup - A TaskGroup to manage the lifecycle of the loop.
 * @param eventStream - An async iterable of events to process.
 * @param handleEvent - A function that processes each event.
 * @param loopIntervalMs - Interval in milliseconds used for two purposes:
 *   (1) to periodically yield control to the JS event loop for fairness,
 *   (2) if `strictInterval` is enabled, to enforce a per-event processing timeout.
 *   Defaults to 8ms (roughly 60fps frame budget).
 * @param strictInterval - If true, each event handler must complete within
 *   `loopIntervalMs`, otherwise it is aborted. If false, handlers may take longer
 *   but yielding still happens at the interval. Defaults to false.
 */
export async function launchEventLoop<T, S extends SignalSource>(
  sigSrc: S,
  taskGroup: TaskGroup,
  eventStream: AsyncIterable<T>,
  handleEvent: (signalSource: S, event: T) => Promise<void>,
  loopIntervalMs: number = 8,
  strictInterval: boolean = false
): Promise<void> {
  const yieldScheduler = new MacroTaskYielder(loopIntervalMs);
  const iterator = eventStream[Symbol.asyncIterator]();
  const signal = signalFrom(sigSrc);
  // Only the reason of this signal means an abort: it can be any value, NaN included. An AbortError
  // from elsewhere, such as a fetch that the handler cancelled itself, is a failure of the handler.
  const isAbort = (err: unknown) =>
    signal.aborted && Object.is(err, signal.reason);

  taskGroup.add(1);

  try {
    // Checked before taking an event: an abort while yielding must not let one more out of the queue,
    // which would let a waiting producer in.
    loop: while (!signal.aborted) {
      let result: IteratorResult<T>;
      try {
        result = await withAbort(iterator.next(), signal);
      } catch (err) {
        if (isAbort(err)) break;
        throw err;
      }

      if (result.done) break;

      // What the handler gets with strictInterval. Aborts when the time of the loop itself is up.
      let limit: AbortSignal | undefined;
      try {
        await (strictInterval
          ? withTimeout(
              (sigSrc) => {
                limit = signalFrom(sigSrc);
                return handleEvent(sigSrc, result.value);
              },
              loopIntervalMs,
              sigSrc
            )
          : withAbort(handleEvent(sigSrc, result.value), signal));
      } catch (err) {
        if (isAbort(err)) {
          break loop; // Break the loop iff it is aborted from outside
        } else if (limit?.aborted && err === timeoutError) {
          // continue. Without the limit aborted, a timeout of the handler's own work escaped it.
        } else {
          throw err;
        }
      }

      // Yield control to allow other macro tasks to run.
      await yieldScheduler.yieldByInterval();
    }
  } finally {
    taskGroup.done();
  }
}
