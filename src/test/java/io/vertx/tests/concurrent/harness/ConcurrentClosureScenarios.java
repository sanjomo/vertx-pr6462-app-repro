package io.vertx.tests.concurrent.harness;

import io.vertx.core.internal.concurrent.OutboundMessageQueue;
import io.vertx.core.internal.concurrent.OutboundWriteQueue;

import java.nio.channels.ClosedChannelException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deterministic concurrent-closure scenarios executed inside {@link InterleavingClassLoader}.
 *
 * <p>Each scenario forces the exact interleaving in {@code OutboundMessageQueue.add(Object)}
 * (lines 85-92): the off-event-loop producer passes {@code if (eventuallyClosed)} while the
 * queue is still open, pauses right before {@code mqp.add(message)}, lets the event-loop run
 * {@code close()}, then resumes {@code mqp.add(message)} and schedules {@code drain()}.
 */
public final class ConcurrentClosureScenarios {

  private ConcurrentClosureScenarios() {
  }

  public static VerificationMetrics runOutboundWriteQueueConcurrentClose(int lowWaterMark, int highWaterMark) {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicBoolean transportOpen = new AtomicBoolean(true);
    AtomicInteger messagesReleased = new AtomicInteger();

    OutboundWriteQueue<RecordingWriteOp> queue = new OutboundWriteQueue<>(executor, lowWaterMark, highWaterMark) {
      @Override
      protected boolean write(RecordingWriteOp msg) {
        if (!transportOpen.get()) {
          return false;
        }
        msg.write();
        return true;
      }

      @Override
      protected void release(RecordingWriteOp msg) {
        messagesReleased.incrementAndGet();
        if (transportOpen.get()) {
          msg.write();
        } else {
          msg.cancel(new ClosedChannelException());
        }
      }
    };

    CountDownLatch producerPassedOpenCheck = new CountDownLatch(1);
    CountDownLatch closeCompleted = new CountDownLatch(1);
    AtomicReference<Throwable> producerFailure = new AtomicReference<>();
    RecordingWriteOp op = new RecordingWriteOp();

    InterleavingProbe.setBeforeOffLoopEnqueueHook(() -> {
      // Clear immediately so only the targeted off-loop submission pauses here.
      InterleavingProbe.clear();
      producerPassedOpenCheck.countDown();
      awaitLatch(closeCompleted, "closeCompleted");
    });

    Thread producer = new Thread(() -> {
      try {
        queue.add(op);
        op.registerHandlers();
      } catch (Throwable t) {
        producerFailure.set(t);
      }
    }, "off-loop-producer");

    try {
      producer.start();
      awaitLatch(producerPassedOpenCheck, "producerPassedOpenCheck");

      executor.runOnEventLoop(() -> {
        transportOpen.set(false);
        queue.close();
      });
      closeCompleted.countDown();

      joinThread(producer);
      if (producerFailure.get() != null) {
        throw new AssertionError("Producer thread failed", producerFailure.get());
      }

      executor.drainScheduledTasks();

      int strandedNonMutating = QueueInspector.countPendingWithoutMutating(queue);
      List<RecordingWriteOp> stranded = QueueInspector.drainStrandedMessages(queue);
      if (stranded.size() != strandedNonMutating) {
        throw new AssertionError("Inspector mismatch: nonMutating=" + strandedNonMutating + " cleared=" + stranded.size());
      }

      return new VerificationMetrics(
        op.writesExecuted(),
        messagesReleased.get(),
        op.cancellations(),
        op.disposalCallbacks(),
        op.drainCallbacks(),
        executor.pendingTaskCount(),
        stranded.size(),
        op.completion().isDone() && !op.completion().isCompletedExceptionally(),
        op.completion().isCompletedExceptionally(),
        op.isWritable()
      );
    } finally {
      InterleavingProbe.clear();
    }
  }

  public static VerificationMetrics runOutboundWriteQueuePreQueuedPlusConcurrentClose() {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicBoolean transportOpen = new AtomicBoolean(true);
    AtomicBoolean downstreamAccepting = new AtomicBoolean(false);
    AtomicInteger messagesReleased = new AtomicInteger();

    OutboundWriteQueue<RecordingWriteOp> queue = new OutboundWriteQueue<>(executor, 1, 2) {
      @Override
      protected boolean write(RecordingWriteOp msg) {
        if (!downstreamAccepting.get()) {
          return false;
        }
        msg.write();
        return true;
      }

      @Override
      protected void release(RecordingWriteOp msg) {
        messagesReleased.incrementAndGet();
        if (transportOpen.get()) {
          msg.write();
        } else {
          msg.cancel(new ClosedChannelException());
        }
      }
    };

    RecordingWriteOp preQueuedOp = new RecordingWriteOp();
    RecordingWriteOp overlappingOp = new RecordingWriteOp();

    executor.runOnEventLoop(() -> {
      queue.add(preQueuedOp);
      preQueuedOp.registerHandlers();
    });

    CountDownLatch producerPassedOpenCheck = new CountDownLatch(1);
    CountDownLatch closeCompleted = new CountDownLatch(1);
    AtomicReference<Throwable> producerFailure = new AtomicReference<>();

    InterleavingProbe.setBeforeOffLoopEnqueueHook(() -> {
      InterleavingProbe.clear();
      producerPassedOpenCheck.countDown();
      awaitLatch(closeCompleted, "closeCompleted");
    });

    Thread producer = new Thread(() -> {
      try {
        queue.add(overlappingOp);
        overlappingOp.registerHandlers();
      } catch (Throwable t) {
        producerFailure.set(t);
      }
    }, "off-loop-producer");

    try {
      producer.start();
      awaitLatch(producerPassedOpenCheck, "producerPassedOpenCheck");

      executor.runOnEventLoop(() -> {
        transportOpen.set(false);
        queue.close();
      });
      closeCompleted.countDown();

      joinThread(producer);
      if (producerFailure.get() != null) {
        throw new AssertionError("Producer thread failed", producerFailure.get());
      }

      executor.drainScheduledTasks();

      List<RecordingWriteOp> stranded = QueueInspector.drainStrandedMessages(queue);

      return new VerificationMetrics(
        preQueuedOp.writesExecuted() + overlappingOp.writesExecuted(),
        messagesReleased.get(),
        preQueuedOp.cancellations() + overlappingOp.cancellations(),
        preQueuedOp.disposalCallbacks() + overlappingOp.disposalCallbacks(),
        preQueuedOp.drainCallbacks() + overlappingOp.drainCallbacks(),
        executor.pendingTaskCount(),
        stranded.size(),
        preQueuedOp.completion().isDone() && !preQueuedOp.completion().isCompletedExceptionally()
          && overlappingOp.completion().isDone() && !overlappingOp.completion().isCompletedExceptionally(),
        preQueuedOp.completion().isCompletedExceptionally() && overlappingOp.completion().isCompletedExceptionally(),
        overlappingOp.isWritable()
      );
    } finally {
      InterleavingProbe.clear();
    }
  }

  public static VerificationMetrics runOutboundMessageQueueConcurrentClose() {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicInteger writesExecuted = new AtomicInteger();
    AtomicInteger messagesReleased = new AtomicInteger();

    OutboundMessageQueue<String> queue = new OutboundMessageQueue<>(executor) {
      @Override
      public boolean test(String msg) {
        writesExecuted.incrementAndGet();
        return true;
      }

      @Override
      protected void handleRelease(String msg) {
        messagesReleased.incrementAndGet();
      }
    };

    CountDownLatch producerPassedOpenCheck = new CountDownLatch(1);
    CountDownLatch closeCompleted = new CountDownLatch(1);
    AtomicReference<Throwable> producerFailure = new AtomicReference<>();

    InterleavingProbe.setBeforeOffLoopEnqueueHook(() -> {
      InterleavingProbe.clear();
      producerPassedOpenCheck.countDown();
      awaitLatch(closeCompleted, "closeCompleted");
    });

    Thread producer = new Thread(() -> {
      try {
        queue.add("hello");
      } catch (Throwable t) {
        producerFailure.set(t);
      }
    }, "off-loop-producer");

    try {
      producer.start();
      awaitLatch(producerPassedOpenCheck, "producerPassedOpenCheck");

      executor.runOnEventLoop(queue::close);
      closeCompleted.countDown();

      joinThread(producer);
      if (producerFailure.get() != null) {
        throw new AssertionError("Producer thread failed", producerFailure.get());
      }

      executor.drainScheduledTasks();
      List<String> stranded = QueueInspector.drainStrandedMessages(queue);

      return new VerificationMetrics(
        writesExecuted.get(),
        messagesReleased.get(),
        0,
        0,
        0,
        executor.pendingTaskCount(),
        stranded.size(),
        false,
        false,
        true
      );
    } finally {
      InterleavingProbe.clear();
    }
  }

  private static void awaitLatch(CountDownLatch latch, String name) {
    try {
      if (!latch.await(5, TimeUnit.SECONDS)) {
        throw new AssertionError("Timed out waiting for latch: " + name);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted waiting for latch: " + name, e);
    }
  }

  private static void joinThread(Thread thread) {
    try {
      thread.join(5000);
      if (thread.isAlive()) {
        throw new AssertionError("Producer thread did not terminate within 5 seconds");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError("Interrupted joining producer thread", e);
    }
  }
}
