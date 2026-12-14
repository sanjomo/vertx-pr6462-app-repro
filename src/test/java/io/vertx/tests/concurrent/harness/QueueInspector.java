package io.vertx.tests.concurrent.harness;

import io.vertx.core.internal.concurrent.OutboundMessageQueue;
import io.vertx.core.streams.impl.MessagePassingQueue;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Queue;

/**
 * Reflection helper to observe whether any messages remain stranded inside
 * {@link OutboundMessageQueue}'s internal {@link MessagePassingQueue} after close and drain.
 */
public final class QueueInspector {

  private QueueInspector() {
  }

  @SuppressWarnings("unchecked")
  public static <M> MessagePassingQueue.MpSc<M> internalQueue(OutboundMessageQueue<M> queue) {
    try {
      Field field = OutboundMessageQueue.class.getDeclaredField("mqp");
      field.setAccessible(true);
      return (MessagePassingQueue.MpSc<M>) field.get(queue);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError("Unable to access OutboundMessageQueue.mqp", e);
    }
  }

  public static int countPendingWithoutMutating(OutboundMessageQueue<?> queue) {
    MessagePassingQueue.MpSc<?> mqp = internalQueue(queue);
    try {
      Field overflowField = MessagePassingQueue.class.getDeclaredField("overflow");
      overflowField.setAccessible(true);
      Object overflow = overflowField.get(mqp);

      Field backingQueueField = MessagePassingQueue.class.getDeclaredField("queue");
      backingQueueField.setAccessible(true);
      Queue<?> backingQueue = (Queue<?>) backingQueueField.get(mqp);

      return (overflow != null ? 1 : 0) + backingQueue.size();
    } catch (ReflectiveOperationException e) {
      throw new AssertionError("Unable to inspect MessagePassingQueue state", e);
    }
  }

  public static <M> List<M> drainStrandedMessages(OutboundMessageQueue<M> queue) {
    return internalQueue(queue).clear();
  }
}
