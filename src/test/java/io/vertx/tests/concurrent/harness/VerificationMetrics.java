package io.vertx.tests.concurrent.harness;

/**
 * Immutable summary of observed queue lifecycle metrics for a single test execution.
 *
 * <p>Uses only JDK primitives so instances can cross the {@link InterleavingClassLoader} boundary.
 */
public record VerificationMetrics(
  int writesExecuted,
  int messagesReleased,
  int cancellations,
  int disposalCallbacks,
  int drainCallbacks,
  int remainingScheduledTasks,
  int strandedMessages,
  boolean writeFutureCompleted,
  boolean writeFutureFailed,
  boolean opWritableAtObservation
) {

  public String formatComparison(VerificationMetrics expected) {
    return new StringBuilder()
      .append(String.format("%-28s | %-10s | %-10s%n", "Metric", "Expected", "Observed"))
      .append("-----------------------------|------------|-----------\n")
      .append(String.format("%-28s | %-10d | %-10d%n", "Writes executed", expected.writesExecuted, writesExecuted))
      .append(String.format("%-28s | %-10d | %-10d%n", "Messages released", expected.messagesReleased, messagesReleased))
      .append(String.format("%-28s | %-10d | %-10d%n", "Cancellations", expected.cancellations, cancellations))
      .append(String.format("%-28s | %-10d | %-10d%n", "Disposal callbacks", expected.disposalCallbacks, disposalCallbacks))
      .append(String.format("%-28s | %-10d | %-10d%n", "Drain callbacks", expected.drainCallbacks, drainCallbacks))
      .append(String.format("%-28s | %-10d | %-10d%n", "Remaining scheduled tasks", expected.remainingScheduledTasks, remainingScheduledTasks))
      .append(String.format("%-28s | %-10d | %-10d%n", "Stranded messages", expected.strandedMessages, strandedMessages))
      .append(String.format("%-28s | %-10s | %-10s%n", "Write future failed", expected.writeFutureFailed, writeFutureFailed))
      .append(String.format("%-28s | %-10s | %-10s%n", "Write future completed", expected.writeFutureCompleted, writeFutureCompleted))
      .toString();
  }
}
