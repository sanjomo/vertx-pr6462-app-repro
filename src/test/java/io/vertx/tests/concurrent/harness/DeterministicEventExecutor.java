package io.vertx.tests.concurrent.harness;

import io.vertx.core.internal.EventExecutor;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Deterministic in-memory {@link EventExecutor} for local unit tests.
 *
 * <p>Unlike a production Netty {@code EventLoop}, tasks submitted via {@link #execute(Runnable)}
 * are queued without spawning background threads and are drained explicitly on the caller thread
 * via {@link #drainScheduledTasks()}.
 */
public final class DeterministicEventExecutor implements EventExecutor {

  private final Queue<Runnable> scheduledTasks = new ConcurrentLinkedQueue<>();
  private volatile Thread eventLoopThread;

  @Override
  public boolean inThread() {
    return Thread.currentThread() == eventLoopThread;
  }

  @Override
  public void execute(Runnable command) {
    scheduledTasks.add(Objects.requireNonNull(command, "command"));
  }

  public void runOnEventLoop(Runnable action) {
    Thread previous = eventLoopThread;
    eventLoopThread = Thread.currentThread();
    try {
      action.run();
    } finally {
      eventLoopThread = previous;
    }
  }

  /**
   * Executes all currently scheduled tasks (and any tasks they schedule) on the event loop thread.
   *
   * @return number of executed tasks
   */
  public int drainScheduledTasks() {
    int[] count = new int[1];
    runOnEventLoop(() -> {
      Runnable task;
      while ((task = scheduledTasks.poll()) != null) {
        task.run();
        count[0]++;
      }
    });
    return count[0];
  }

  public int pendingTaskCount() {
    return scheduledTasks.size();
  }
}
