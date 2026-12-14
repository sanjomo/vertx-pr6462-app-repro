package io.vertx.tests.concurrent;

import io.vertx.tests.concurrent.harness.ConcurrentClosureScenarios;
import io.vertx.tests.concurrent.harness.InterleavingClassLoader;
import io.vertx.tests.concurrent.harness.VerificationMetrics;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Deterministic regression tests for the Vert.x PR #6462 lifecycle contract when off-event-loop
 * write submission overlaps queue closure ({@code OutboundMessageQueue.java} lines 85-92).
 *
 * <p>These tests preserve the original lifecycle specification: every applicable submitted write
 * must eventually receive exactly one terminal signal (drain or disposal), and every unwritten
 * write submitted concurrently with queue closure must be released and disposed with zero messages
 * left stranded. Against {@code eclipse-vertx/vert.x} revision
 * {@code d802cd90fc120348d034c95a1c7bc49331619879}, these assertions are expected to FAIL and
 * report the reproduced defect metrics.
 */
public class ConcurrentClosureRegressionTest {

  private static final String SCENARIOS = ConcurrentClosureScenarios.class.getName();

  @Test
  public void outboundWriteQueue_defaultWatermarks_offLoopWriteOverlappingCloseMustBeReleasedAndDisposed() {
    VerificationMetrics expected = new VerificationMetrics(
      0, // writesExecuted
      1, // messagesReleased
      1, // cancellations
      1, // disposalCallbacks
      0, // drainCallbacks
      0, // remainingScheduledTasks
      0, // strandedMessages
      false,
      true,
      true
    );

    VerificationMetrics observed = InterleavingClassLoader.runScenario(
      SCENARIOS,
      "runOutboundWriteQueueConcurrentClose",
      new Class<?>[]{int.class, int.class},
      8, 16
    );

    assertContract(
      "OutboundWriteQueue(8, 16) off-loop write overlapping close() [OutboundMessageQueue.java:85-92]",
      expected,
      observed
    );
    assertTrue(
      "Local WritePromise completion future must fail when transport closes before writing\n"
        + observed.formatComparison(expected),
      observed.writeFutureFailed()
    );
    assertFalse(
      "Write future must not complete normally when unwritten\n" + observed.formatComparison(expected),
      observed.writeFutureCompleted()
    );
  }

  @Test
  public void outboundWriteQueue_unwritableAtDepthOne_offLoopWriteOverlappingCloseReceivesSingleTerminalSignal() {
    VerificationMetrics expected = new VerificationMetrics(
      0, // writesExecuted
      1, // messagesReleased
      1, // cancellations
      1, // disposalCallbacks
      0, // drainCallbacks
      0, // remainingScheduledTasks
      0, // strandedMessages
      false,
      true,
      false
    );

    VerificationMetrics observed = InterleavingClassLoader.runScenario(
      SCENARIOS,
      "runOutboundWriteQueueConcurrentClose",
      new Class<?>[]{int.class, int.class},
      1, 1
    );

    assertContract(
      "OutboundWriteQueue(1, 1) unwritable write overlapping close() must receive exactly one terminal signal",
      expected,
      observed
    );
    assertEquals(
      "Applicable unwritable write must receive exactly one terminal signal (drain + dispose == 1)\n"
        + observed.formatComparison(expected),
      1,
      observed.drainCallbacks() + observed.disposalCallbacks()
    );
  }

  @Test
  public void outboundWriteQueue_preQueuedAndOverlappingWrites_allReleasedAndDisposedOnClose() {
    VerificationMetrics expected = new VerificationMetrics(
      0, // writesExecuted
      2, // messagesReleased
      2, // cancellations
      2, // disposalCallbacks
      0, // drainCallbacks
      0, // remainingScheduledTasks
      0, // strandedMessages
      false,
      true,
      true
    );

    VerificationMetrics observed = InterleavingClassLoader.runScenario(
      SCENARIOS,
      "runOutboundWriteQueuePreQueuedPlusConcurrentClose",
      new Class<?>[0]
    );

    assertContract(
      "OutboundWriteQueue pre-queued op + overlapping off-loop op during close()",
      expected,
      observed
    );
  }

  @Test
  public void outboundMessageQueue_offLoopMessageOverlappingCloseMustBeReleasedNotStranded() {
    VerificationMetrics expected = new VerificationMetrics(
      0, // writesExecuted
      1, // messagesReleased
      0, // cancellations (raw OutboundMessageQueue does not wrap WriteOp)
      0, // disposalCallbacks
      0, // drainCallbacks
      0, // remainingScheduledTasks
      0, // strandedMessages
      false,
      false,
      true
    );

    VerificationMetrics observed = InterleavingClassLoader.runScenario(
      SCENARIOS,
      "runOutboundMessageQueueConcurrentClose",
      new Class<?>[0]
    );

    String comparison = observed.formatComparison(expected);
    assertEquals("Writes executed mismatch\n" + comparison, expected.writesExecuted(), observed.writesExecuted());
    assertEquals("Remaining scheduled tasks mismatch\n" + comparison, expected.remainingScheduledTasks(), observed.remainingScheduledTasks());
    assertEquals("Messages released mismatch (concurrent close lost message)\n" + comparison, expected.messagesReleased(), observed.messagesReleased());
    assertEquals("Stranded messages mismatch (message stuck in mqp)\n" + comparison, expected.strandedMessages(), observed.strandedMessages());
  }

  private static void assertContract(String scenario, VerificationMetrics expected, VerificationMetrics observed) {
    String header = scenario + "\n" + observed.formatComparison(expected);
    assertEquals("Writes executed mismatch\n" + header, expected.writesExecuted(), observed.writesExecuted());
    assertEquals("Remaining scheduled tasks mismatch\n" + header, expected.remainingScheduledTasks(), observed.remainingScheduledTasks());
    assertEquals("Messages released mismatch\n" + header, expected.messagesReleased(), observed.messagesReleased());
    assertEquals("Cancellations mismatch\n" + header, expected.cancellations(), observed.cancellations());
    assertEquals("Disposal callbacks mismatch\n" + header, expected.disposalCallbacks(), observed.disposalCallbacks());
    assertEquals("Drain callbacks mismatch\n" + header, expected.drainCallbacks(), observed.drainCallbacks());
    assertEquals("Stranded messages mismatch\n" + header, expected.strandedMessages(), observed.strandedMessages());
  }
}
