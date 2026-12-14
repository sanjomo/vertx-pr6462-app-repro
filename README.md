# Vert.x PR #6462 — Outbound Queue Lifecycle Contract Regression Suite

Minimal standalone Java regression test suite for the lifecycle contract of
**`OutboundMessageQueue`** and **`OutboundWriteQueue`** from Eclipse Vert.x PR #6462.

- **Repository:** `eclipse-vertx/vert.x`
- **Revision:** `d802cd90fc120348d034c95a1c7bc49331619879`
- **Affected location:** [`OutboundMessageQueue.java`, lines 85–92](https://github.com/eclipse-vertx/vert.x/blob/d802cd90fc120348d034c95a1c7bc49331619879/vertx-core/src/main/java/io/vertx/core/internal/concurrent/OutboundMessageQueue.java#L85-L92)

---

## 1. Preserved Specification & Lifecycle Contract

Under Vert.x PR #6462:

1. **`OutboundWriteQueue<M extends WriteOp>`** guarantees:
   > *"Every op signals exactly once: drained after it was written, or disposed."*
   - Writes added at or above `highWaterMark` (`!op.isWritable()`) are applicable for back-pressure signaling and must receive **exactly one** terminal signal: either `onDrain()` (after being written and the queue drains below `lowWaterMark` or empties) or `onDispose()` (if closed before draining).
   - Writes added below `highWaterMark` (`op.isWritable() == true`) require no drain signal if written while open, **but** if the queue closes before the write is executed, they must still be released (`release(op)` / transport cancellation) and disposed (`onDispose()`).
2. **`OutboundMessageQueue<M>`** guarantees on `close()`:
   - Every message accepted before or overlapping queue closure that is not drained must be released via `handleRelease(message)` so no submitted message remains stranded in the internal `MessagePassingQueue` (`mqp`).

This repository **preserves the original specification**: the regression assertions in `ConcurrentClosureRegressionTest` assert the required contract (`messagesReleased == 1`, `cancellations == 1`, `disposalCallbacks == 1`, `strandedMessages == 0`, `drain + dispose == 1`), so they **fail** on the unpatched revision `d802cd90fc120348d034c95a1c7bc49331619879` and **pass** once the race is fixed.

---

## 2. Root Cause (`OutboundMessageQueue.java:85-92`)

In the off-event-loop branch of `OutboundMessageQueue.add(M message)`:

```java
} else {
  if (eventuallyClosed) {          // line 85: check open status
    handleRelease(message);
    return true;
  }
  flags = mqp.add(message);        // line 89: enqueue after close window
  if ((flags & MessagePassingQueue.DRAIN_REQUIRED_MASK) != 0) {
    consumer.execute(this::drain); // line 91: schedules drain()
  }
}
```

When an off-event-loop producer overlaps `close()` on the event-loop thread:

1. Producer checks `if (eventuallyClosed)` → `false`.
2. Event-loop runs `close()`: sets `closed = true; eventuallyClosed = true;`, calls `releaseMessages()` (`mqp.clear()` finds 0 messages), and calls `handleClose()`.
3. Producer executes `mqp.add(message)`, acquires queue ownership (`DRAIN_REQUIRED_MASK`), and schedules `this::drain` on `consumer`.
4. Event-loop runs `drain()`, which immediately executes `if (closed) { return; }` (line 130–131) without draining or releasing `message`.
5. `message` remains stranded inside `mqp` indefinitely with **zero** release, cancellation, or disposal callbacks.

---

## 3. Expected vs. Observed Behavior

### Lifecycle Behavior Summary

| Scenario | Expected Behavior | Actual Behavior at `d802cd90fc` |
|---|---|---|
| Write submitted concurrently with closure | Write is processed or released/cancelled | Write remains stranded in `mqp` |
| Queue cleanup | All pending messages released | One message remains queued (`overflow`) |
| Drain or disposal signal (applicable write) | Exactly once (`1`) | Zero times (`0`) |
| Write cancellation | Called if unwritten and cancelled by transport | Never called in reproduced execution |
| Write future (local `WritePromise` analog) | Completes successfully or exceptionally | Remains pending indefinitely |
| Scheduled tasks | Complete with message resolved | Complete (`drain()` returns early) with message unresolved |
| Application waiting for completion | Continues or handles failure | May hang indefinitely |

### Verification Evidence (`OutboundWriteQueue(8, 16)` concurrent-closure run)

| Metric | Expected | Observed (`d802cd90fc`) |
|---|---:|---:|
| Writes executed | 0 | 0 |
| Messages released | 1 | 0 |
| Cancellations | 1 | 0 |
| Disposal callbacks | 1 | 0 |
| Drain callbacks | 0 | 0 |
| Remaining scheduled tasks | 0 | 0 |
| Stranded messages | 0 | 1 |
| Write future failed | `true` | `false` |
| Write future completed | `false` | `false` |

---

## 4. Controlled Reproduction vs. Production Integration Verification

### Controlled Reproduction (this repository)

- **Scope:** Queue-level verification of the **exact unmodified** upstream classes copied from `eclipse-vertx/vert.x` @ `d802cd90fc120348d034c95a1c7bc49331619879`:
  - `io.vertx.core.internal.concurrent.OutboundMessageQueue`
  - `io.vertx.core.internal.concurrent.OutboundWriteQueue`
  - `io.vertx.core.internal.concurrent.WriteOp`
  - `io.vertx.core.streams.impl.MessagePassingQueue`
  - `io.vertx.core.internal.EventExecutor`
  - `io.vertx.core.impl.Arguments`
- **Determinism:** Instead of `Thread.sleep` or probabilistic stress loops:
  - `DeterministicEventExecutor` queues scheduled tasks explicitly on an in-memory queue and executes them synchronously via `drainScheduledTasks()`.
  - `InterleavingClassLoader` (test-scoped ASM bytecode transform) injects a single static hook (`InterleavingProbe.beforeOffLoopEnqueue()`) between `if (eventuallyClosed)` (line 85) and `mqp.add(message)` (line 89) inside an isolated classloader, leaving the upstream source files in `src/main/java` byte-for-byte unchanged.
  - `QueueInspector` reads `OutboundMessageQueue.mqp` after close + scheduled task drain to prove whether any message remains stranded.
- **Local `WritePromise` analog:** `RecordingWriteOp` maintains a `CompletableFuture<Void>` completed by `write()` and failed by `cancel(cause)` to illustrate future completion vs. hanging.

### Production Integration Verification (out of scope here)

In production Vert.x (`VertxConnection.ChannelOutboundWriteStream`, `StreamChannelBase.writePromise`, `WritePromise`, Netty `Channel`, and `ContextInternal`), `socket.write(Buffer)` wraps a `WritePromise` around `WriteOp`:

```java
socket.write(Buffer.buffer("Hello"))
  .onSuccess(v -> System.out.println("Sent"))
  .onFailure(err -> System.out.println("Failed"));
```

- **Expected output when connection closes before writing:** `Failed`
- **Potential actual output under the concurrent-closure race:** *(nothing — neither callback executes)*

Full production integration verification requires the complete `vertx-core` + Netty runtime (`NetSocket`, `HttpServerResponse`, `WebSocket`, etc.) to confirm end-to-end `WriteResult` future completion, Vert.x context dispatch, and Netty `ByteBuf` reference-count release. The queue-level defect was reproduced deterministically here in Java and confirmed in the TLA+ model; the socket-level example remains an illustrative consequence pending integration testing.

---

## 5. Test Suite Structure

- **`NormalOperationControlsTest`** (8 tests — **PASS** on `d802cd90fc`):
  1. `outboundMessageQueue_normalInThreadAndOffThreadDrain`
  2. `outboundMessageQueue_sequentialCloseBeforeOffLoopAddReleasesImmediately`
  3. `outboundMessageQueue_offLoopAddCompletesBeforeCloseClearsBeforeDrainRuns`
  4. `outboundWriteQueue_writableWriteBelowHighWaterMarkNeedsNoDrainSignal`
  5. `outboundWriteQueue_unwritableWritesDrainExactlyOnce`
  6. `outboundWriteQueue_closeReleasesUnwrittenAndDisposesHeldBatch`
  7. `outboundWriteQueue_sequentialCloseBeforeOffLoopAddDisposesAndCancels`
  8. `outboundWriteQueue_closeDuringDrainDisposesCollectedAndReleasesPending`

- **`ConcurrentClosureRegressionTest`** (4 tests — **FAIL** on `d802cd90fc` with Expected vs. Observed tables; **PASS** once fixed):
  1. `outboundWriteQueue_defaultWatermarks_offLoopWriteOverlappingCloseMustBeReleasedAndDisposed` (`OutboundWriteQueue(8, 16)`)
  2. `outboundWriteQueue_unwritableAtDepthOne_offLoopWriteOverlappingCloseReceivesSingleTerminalSignal` (`OutboundWriteQueue(1, 1)`)
  3. `outboundWriteQueue_preQueuedAndOverlappingWrites_allReleasedAndDisposedOnClose`
  4. `outboundMessageQueue_offLoopMessageOverlappingCloseMustBeReleasedNotStranded`

---

## 6. Reproducible Build & Run Instructions

### Prerequisites

- **JDK:** 17 or newer (verified with OpenJDK 25.0.1; compiled with `--release 17`)
- **Maven:** 3.9+ (verified with Apache Maven 3.9.15)
- **JVM assertions:** `-ea` is enabled automatically by `maven-surefire-plugin` in `pom.xml`.

### Commands

1. **Compile upstream classes and test harness:**

   ```bash
   mvn clean test-compile
   ```

2. **Run normal-operation controls (expected: 8 passed, 0 failed):**

   ```bash
   mvn test -Dtest=NormalOperationControlsTest
   ```

3. **Run concurrent-closure regression tests (expected on revision `d802cd90fc`: 4 failed with Expected vs. Observed diagnostics):**

   ```bash
   mvn test -Dtest=ConcurrentClosureRegressionTest
   ```

4. **Run the entire suite (controls + regression tests):**

   ```bash
   mvn test
   ```
