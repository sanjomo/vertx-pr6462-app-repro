package io.vertx.tests.concurrent;

import io.vertx.core.internal.concurrent.OutboundMessageQueue;
import io.vertx.core.internal.concurrent.OutboundWriteQueue;
import io.vertx.tests.concurrent.harness.DeterministicEventExecutor;
import io.vertx.tests.concurrent.harness.QueueInspector;
import io.vertx.tests.concurrent.harness.RecordingWriteOp;
import org.junit.Test;

import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Deterministic normal-operation controls for {@link OutboundMessageQueue} and {@link OutboundWriteQueue}.
 *
 * <p>These controls verify baseline lifecycle behavior (writable fast-path, high-water/low-water
 * drain signaling, held-batch disposal on close, and non-overlapping close-vs-add ordering) using
 * the unmodified upstream classes directly without bytecode instrumentation.
 */
public class NormalOperationControlsTest {

  @Test
  public void outboundMessageQueue_normalInThreadAndOffThreadDrain() throws Exception {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    List<String> written = new ArrayList<>();
    AtomicInteger released = new AtomicInteger();

    OutboundMessageQueue<String> queue = new OutboundMessageQueue<>(executor) {
      @Override
      public boolean test(String msg) {
        written.add(msg);
        return true;
      }

      @Override
      protected void handleRelease(String msg) {
        released.incrementAndGet();
      }
    };

    executor.runOnEventLoop(() -> assertTrue(queue.add("in-loop")));
    assertEquals(List.of("in-loop"), written);

    Thread offLoop = new Thread(() -> assertTrue(queue.add("off-loop")), "off-loop-control");
    offLoop.start();
    offLoop.join(5000);
    assertFalse(offLoop.isAlive());
    assertEquals(1, executor.pendingTaskCount());

    executor.drainScheduledTasks();
    assertEquals(List.of("in-loop", "off-loop"), written);
    assertEquals(0, released.get());
    assertEquals(0, executor.pendingTaskCount());
    assertEquals(0, QueueInspector.drainStrandedMessages(queue).size());
  }

  @Test
  public void outboundMessageQueue_sequentialCloseBeforeOffLoopAddReleasesImmediately() throws Exception {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicInteger written = new AtomicInteger();
    AtomicInteger released = new AtomicInteger();

    OutboundMessageQueue<String> queue = new OutboundMessageQueue<>(executor) {
      @Override
      public boolean test(String msg) {
        written.incrementAndGet();
        return true;
      }

      @Override
      protected void handleRelease(String msg) {
        released.incrementAndGet();
      }
    };

    executor.runOnEventLoop(queue::close);

    Thread offLoop = new Thread(() -> assertTrue(queue.add("after-close")), "off-loop-after-close");
    offLoop.start();
    offLoop.join(5000);
    assertFalse(offLoop.isAlive());

    executor.drainScheduledTasks();
    assertEquals(0, written.get());
    assertEquals(1, released.get());
    assertEquals(0, executor.pendingTaskCount());
    assertEquals(0, QueueInspector.drainStrandedMessages(queue).size());
  }

  @Test
  public void outboundMessageQueue_offLoopAddCompletesBeforeCloseClearsBeforeDrainRuns() throws Exception {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicInteger written = new AtomicInteger();
    AtomicInteger released = new AtomicInteger();

    OutboundMessageQueue<String> queue = new OutboundMessageQueue<>(executor) {
      @Override
      public boolean test(String msg) {
        written.incrementAndGet();
        return true;
      }

      @Override
      protected void handleRelease(String msg) {
        released.incrementAndGet();
      }
    };

    Thread offLoop = new Thread(() -> assertTrue(queue.add("before-close")), "off-loop-before-close");
    offLoop.start();
    offLoop.join(5000);
    assertFalse(offLoop.isAlive());
    assertEquals(1, executor.pendingTaskCount());

    executor.runOnEventLoop(queue::close);
    assertEquals(0, written.get());
    assertEquals(1, released.get());

    executor.drainScheduledTasks();
    assertEquals(0, written.get());
    assertEquals(1, released.get());
    assertEquals(0, executor.pendingTaskCount());
    assertEquals(0, QueueInspector.drainStrandedMessages(queue).size());
  }

  @Test
  public void outboundWriteQueue_writableWriteBelowHighWaterMarkNeedsNoDrainSignal() {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicInteger released = new AtomicInteger();

    OutboundWriteQueue<RecordingWriteOp> queue = new OutboundWriteQueue<>(executor, 2, 4) {
      @Override
      protected boolean write(RecordingWriteOp msg) {
        msg.write();
        return true;
      }

      @Override
      protected void release(RecordingWriteOp msg) {
        released.incrementAndGet();
      }
    };

    RecordingWriteOp op = new RecordingWriteOp();
    executor.runOnEventLoop(() -> {
      queue.add(op);
      op.registerHandlers();
    });

    assertTrue(op.isWritable());
    assertEquals(1, op.writesExecuted());
    assertEquals(0, op.drainCallbacks());
    assertEquals(0, op.disposalCallbacks());
    assertEquals(0, released.get());
    assertTrue(op.completion().isDone());
    assertFalse(op.completion().isCompletedExceptionally());
    assertEquals(0, QueueInspector.drainStrandedMessages(queue).size());
  }

  @Test
  public void outboundWriteQueue_unwritableWritesDrainExactlyOnce() {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicBoolean downstreamAccepting = new AtomicBoolean(false);

    OutboundWriteQueue<RecordingWriteOp> queue = new OutboundWriteQueue<>(executor, 2, 4) {
      @Override
      protected boolean write(RecordingWriteOp msg) {
        if (!downstreamAccepting.get()) {
          return false;
        }
        msg.write();
        return true;
      }
    };

    List<RecordingWriteOp> ops = new ArrayList<>();
    executor.runOnEventLoop(() -> {
      RecordingWriteOp op;
      do {
        op = new RecordingWriteOp();
        queue.add(op);
        op.registerHandlers();
        ops.add(op);
      } while (op.isWritable());
    });

    assertEquals(4, ops.size());
    for (int i = 0; i < 3; i++) {
      assertTrue(ops.get(i).isWritable());
      assertEquals(0, ops.get(i).writesExecuted());
    }
    assertFalse(ops.get(3).isWritable());

    executor.runOnEventLoop(() -> {
      downstreamAccepting.set(true);
      queue.tryDrain();
    });
    executor.drainScheduledTasks();

    for (int i = 0; i < 3; i++) {
      assertEquals(1, ops.get(i).writesExecuted());
      assertEquals(0, ops.get(i).totalTerminalSignals());
    }
    RecordingWriteOp highWaterOp = ops.get(3);
    assertEquals(1, highWaterOp.writesExecuted());
    assertEquals(1, highWaterOp.drainCallbacks());
    assertEquals(0, highWaterOp.disposalCallbacks());
    assertEquals(1, highWaterOp.totalTerminalSignals());
    assertEquals(0, QueueInspector.drainStrandedMessages(queue).size());
  }

  @Test
  public void outboundWriteQueue_closeReleasesUnwrittenAndDisposesHeldBatch() {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicInteger acceptBudget = new AtomicInteger(0);
    AtomicInteger released = new AtomicInteger();

    OutboundWriteQueue<RecordingWriteOp> queue = new OutboundWriteQueue<>(executor, 2, 4) {
      @Override
      protected boolean write(RecordingWriteOp msg) {
        int remaining = acceptBudget.get();
        if (remaining > 0) {
          acceptBudget.set(remaining - 1);
          msg.write();
          return true;
        }
        return false;
      }

      @Override
      protected void release(RecordingWriteOp msg) {
        released.incrementAndGet();
        msg.cancel(new ClosedChannelException());
      }
    };

    List<RecordingWriteOp> ops = new ArrayList<>();
    executor.runOnEventLoop(() -> {
      RecordingWriteOp op;
      do {
        op = new RecordingWriteOp();
        queue.add(op);
        op.registerHandlers();
        ops.add(op);
      } while (op.isWritable());
      RecordingWriteOp refused = new RecordingWriteOp();
      queue.add(refused);
      refused.registerHandlers();
      ops.add(refused);

      // Write the first 4 ops (holding op[3] in collected because op[4] is refused).
      acceptBudget.set(4);
      queue.tryDrain();

      assertEquals(1, ops.get(3).writesExecuted());
      assertEquals(0, ops.get(3).totalTerminalSignals());
      assertEquals(0, ops.get(4).writesExecuted());

      queue.close();
    });
    executor.drainScheduledTasks();

    // Written-and-held high-water op is disposed without being released/cancelled as unwritten.
    assertEquals(1, ops.get(3).writesExecuted());
    assertEquals(0, ops.get(3).drainCallbacks());
    assertEquals(1, ops.get(3).disposalCallbacks());
    assertEquals(1, ops.get(3).totalTerminalSignals());

    // Unwritten refused op is released, cancelled, and disposed.
    RecordingWriteOp refused = ops.get(4);
    assertEquals(1, released.get());
    assertEquals(0, refused.writesExecuted());
    assertEquals(1, refused.cancellations());
    assertEquals(0, refused.drainCallbacks());
    assertEquals(1, refused.disposalCallbacks());
    assertEquals(1, refused.totalTerminalSignals());
    assertTrue(refused.completion().isCompletedExceptionally());
    assertEquals(0, QueueInspector.drainStrandedMessages(queue).size());
  }

  @Test
  public void outboundWriteQueue_sequentialCloseBeforeOffLoopAddDisposesAndCancels() throws Exception {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicInteger released = new AtomicInteger();

    OutboundWriteQueue<RecordingWriteOp> queue = new OutboundWriteQueue<>(executor) {
      @Override
      protected boolean write(RecordingWriteOp msg) {
        msg.write();
        return true;
      }

      @Override
      protected void release(RecordingWriteOp msg) {
        released.incrementAndGet();
        msg.cancel(new ClosedChannelException());
      }
    };

    executor.runOnEventLoop(queue::close);

    RecordingWriteOp op = new RecordingWriteOp();
    Thread offLoop = new Thread(() -> {
      queue.add(op);
      op.registerHandlers();
    }, "off-loop-after-close");
    offLoop.start();
    offLoop.join(5000);
    assertFalse(offLoop.isAlive());

    executor.drainScheduledTasks();

    assertEquals(0, op.writesExecuted());
    assertEquals(1, released.get());
    assertEquals(1, op.cancellations());
    assertEquals(1, op.disposalCallbacks());
    assertEquals(0, op.drainCallbacks());
    assertEquals(1, op.totalTerminalSignals());
    assertTrue(op.completion().isCompletedExceptionally());
    assertEquals(0, executor.pendingTaskCount());
    assertEquals(0, QueueInspector.drainStrandedMessages(queue).size());
  }

  @Test
  public void outboundWriteQueue_closeDuringDrainDisposesCollectedAndReleasesPending() {
    DeterministicEventExecutor executor = new DeterministicEventExecutor();
    AtomicInteger acceptBudget = new AtomicInteger(0);
    AtomicInteger released = new AtomicInteger();
    RecordingWriteOp[] closerRef = new RecordingWriteOp[1];
    @SuppressWarnings("unchecked")
    OutboundWriteQueue<RecordingWriteOp>[] queueRef = new OutboundWriteQueue[1];

    OutboundWriteQueue<RecordingWriteOp> queue = new OutboundWriteQueue<>(executor, 2, 4) {
      @Override
      protected boolean write(RecordingWriteOp msg) {
        int remaining = acceptBudget.get();
        if (remaining > 0) {
          acceptBudget.set(remaining - 1);
          msg.write();
          if (msg == closerRef[0]) {
            queueRef[0].close();
          }
          return true;
        }
        return false;
      }

      @Override
      protected void release(RecordingWriteOp msg) {
        released.incrementAndGet();
        msg.cancel(new ClosedChannelException());
      }
    };
    queueRef[0] = queue;

    List<RecordingWriteOp> ops = new ArrayList<>();
    executor.runOnEventLoop(() -> {
      RecordingWriteOp op;
      do {
        op = new RecordingWriteOp();
        queue.add(op);
        op.registerHandlers();
        ops.add(op);
      } while (op.isWritable());
      RecordingWriteOp highWaterOp = op;
      closerRef[0] = highWaterOp;

      RecordingWriteOp pendingAfter = new RecordingWriteOp();
      queue.add(pendingAfter);
      pendingAfter.registerHandlers();
      ops.add(pendingAfter);

      acceptBudget.set(4);
      queue.tryDrain();
    });
    executor.drainScheduledTasks();

    RecordingWriteOp highWaterOp = ops.get(3);
    RecordingWriteOp pendingAfter = ops.get(4);
    assertEquals(1, highWaterOp.writesExecuted());
    assertEquals(0, highWaterOp.drainCallbacks());
    assertEquals(1, highWaterOp.disposalCallbacks());
    assertEquals(1, highWaterOp.totalTerminalSignals());

    assertEquals(0, pendingAfter.writesExecuted());
    assertEquals(1, released.get());
    assertEquals(1, pendingAfter.cancellations());
    assertEquals(1, pendingAfter.disposalCallbacks());
    assertEquals(1, pendingAfter.totalTerminalSignals());
    assertEquals(0, QueueInspector.drainStrandedMessages(queue).size());
  }
}
