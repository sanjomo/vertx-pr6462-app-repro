package io.vertx.tests.concurrent.harness;

import io.vertx.core.internal.concurrent.WriteOp;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Test {@link WriteOp} recording write execution, cancellation, drain/dispose terminal callbacks,
 * and a local {@link CompletableFuture} simulating {@code WritePromise} completion semantics.
 */
public class RecordingWriteOp extends WriteOp {

  private final AtomicInteger writesExecuted = new AtomicInteger();
  private final AtomicInteger cancellations = new AtomicInteger();
  private final AtomicInteger drainCallbacks = new AtomicInteger();
  private final AtomicInteger disposalCallbacks = new AtomicInteger();
  private final AtomicReference<Throwable> cancellationCause = new AtomicReference<>();
  private final CompletableFuture<Void> completion = new CompletableFuture<>();
  private volatile Runnable onDrainAction;
  private volatile Runnable onDisposeAction;

  public RecordingWriteOp registerHandlers() {
    if (trySetDrainHandler()) {
      onDrainAction = null;
    }
    if (trySetDisposeHandler()) {
      onDisposeAction = null;
    }
    return this;
  }

  public RecordingWriteOp onDrainAction(Runnable action) {
    this.onDrainAction = action;
    return this;
  }

  public RecordingWriteOp onDisposeAction(Runnable action) {
    this.onDisposeAction = action;
    return this;
  }

  @Override
  public void write() {
    writesExecuted.incrementAndGet();
    completion.complete(null);
  }

  @Override
  public void cancel(Throwable cause) {
    cancellations.incrementAndGet();
    cancellationCause.compareAndSet(null, cause);
    completion.completeExceptionally(cause);
  }

  @Override
  protected void handleDrain() {
    drainCallbacks.incrementAndGet();
    Runnable action = onDrainAction;
    if (action != null) {
      action.run();
    }
  }

  @Override
  protected void handleDispose() {
    disposalCallbacks.incrementAndGet();
    Runnable action = onDisposeAction;
    if (action != null) {
      action.run();
    }
  }

  public int writesExecuted() {
    return writesExecuted.get();
  }

  public int cancellations() {
    return cancellations.get();
  }

  public int drainCallbacks() {
    return drainCallbacks.get();
  }

  public int disposalCallbacks() {
    return disposalCallbacks.get();
  }

  public int totalTerminalSignals() {
    return drainCallbacks.get() + disposalCallbacks.get();
  }

  public Throwable cancellationCause() {
    return cancellationCause.get();
  }

  public CompletableFuture<Void> completion() {
    return completion;
  }

  public int depth() {
    return WriteOp.depthOf(this);
  }

  public int seq() {
    return WriteOp.seqOf(this);
  }
}
