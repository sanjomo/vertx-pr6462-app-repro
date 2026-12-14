package io.vertx.tests.concurrent.harness;

/**
 * Deterministic synchronization hook shared across the parent and instrumented test classloaders.
 *
 * <p>Uses only JDK types so it can be invoked directly from bytecode injected into
 * {@code OutboundMessageQueue.add(Object)} without cross-classloader casting issues.
 */
public final class InterleavingProbe {

  private static volatile Runnable beforeOffLoopEnqueueHook;

  private InterleavingProbe() {
  }

  /**
   * Installs a callback invoked on the off-event-loop producer thread immediately after
   * {@code OutboundMessageQueue.add(M)} evaluates {@code if (eventuallyClosed)} as {@code false}
   * and immediately before {@code mqp.add(message)}.
   */
  public static void setBeforeOffLoopEnqueueHook(Runnable hook) {
    beforeOffLoopEnqueueHook = hook;
  }

  public static void clear() {
    beforeOffLoopEnqueueHook = null;
  }

  public static void beforeOffLoopEnqueue() {
    Runnable hook = beforeOffLoopEnqueueHook;
    if (hook != null) {
      hook.run();
    }
  }
}
