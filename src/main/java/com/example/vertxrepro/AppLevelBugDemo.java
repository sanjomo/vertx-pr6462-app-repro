package com.example.vertxrepro;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.internal.streams.WriteResult;
import io.vertx.core.internal.streams.WriteStreamInternal;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Real Vert.x application-level demonstration of the PR #6462 lost-write bug using
 * {@link NetServer}, {@link NetClient}, {@link NetSocket}, and {@code vertx.executeBlocking(...)}.
 */
public final class AppLevelBugDemo {

  private AppLevelBugDemo() {
  }

  public static void main(String[] args) throws Exception {
    RaceInterleavingAgent.install();
    Vertx vertx = Vertx.vertx();

    try {
      runControlSequentialClose(vertx);
      System.out.println();
      runOverlappingCloseBug(vertx);
    } finally {
      RaceInterleavingAgent.clearHook();
      vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
  }

  private static void runControlSequentialClose(Vertx vertx) throws Exception {
    System.out.println("=== Control: NetSocket closed BEFORE worker writes \"Hello\" ===");
    AtomicReference<NetSocket> serverSocketRef = new AtomicReference<>();
    CountDownLatch serverAccepted = new CountDownLatch(1);
    CountDownLatch clientClosed = new CountDownLatch(1);

    NetServer server = vertx.createNetServer()
      .connectHandler(s -> {
        serverSocketRef.set(s);
        serverAccepted.countDown();
      })
      .listen(0, "127.0.0.1")
      .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    NetClient client = vertx.createNetClient();
    NetSocket clientSocket = client.connect(server.actualPort(), "127.0.0.1")
      .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    clientSocket.closeHandler(v -> clientClosed.countDown());

    await(serverAccepted, "serverAccepted");
    serverSocketRef.get().close();
    await(clientClosed, "clientClosed");

    CountDownLatch callbackRan = new CountDownLatch(1);
    AtomicReference<String> output = new AtomicReference<>("(nothing)");

    Future<Void> writeFuture = vertx.executeBlocking(() -> {
      WriteResult result = ((WriteStreamInternal<Buffer>) clientSocket).write(Buffer.buffer("Hello"));
      result
        .onSuccess(v -> {
          output.set("Sent");
          callbackRan.countDown();
        })
        .onFailure(err -> {
          output.set("Failed (" + err.getClass().getSimpleName() + ": " + err.getMessage() + ")");
          callbackRan.countDown();
        });
      return result;
    }).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    boolean completed = callbackRan.await(2, TimeUnit.SECONDS);
    System.out.println("Callback completed within 2s: " + completed);
    System.out.println("Observed callback output:     " + output.get());
    System.out.println("WriteFuture failed():         " + writeFuture.failed());

    client.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
  }

  private static void runOverlappingCloseBug(Vertx vertx) throws Exception {
    System.out.println("=== Reproduction: worker socket.write(\"Hello\") overlaps TCP peer close ===");
    AtomicReference<NetSocket> serverSocketRef = new AtomicReference<>();
    CountDownLatch serverAccepted = new CountDownLatch(1);
    CountDownLatch clientClosed = new CountDownLatch(1);
    CountDownLatch workerInRaceWindow = new CountDownLatch(1);

    NetServer server = vertx.createNetServer()
      .connectHandler(s -> {
        serverSocketRef.set(s);
        serverAccepted.countDown();
      })
      .listen(0, "127.0.0.1")
      .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    NetClient client = vertx.createNetClient();
    NetSocket clientSocket = client.connect(server.actualPort(), "127.0.0.1")
      .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    clientSocket.closeHandler(v -> clientClosed.countDown());
    await(serverAccepted, "serverAccepted");

    RaceInterleavingAgent.setBeforeOffLoopEnqueueHook(() -> {
      // Only pause this one worker submission right after `if (eventuallyClosed)` passed.
      RaceInterleavingAgent.clearHook();
      workerInRaceWindow.countDown();
      awaitUnchecked(clientClosed, "clientClosed");
    });

    AtomicBoolean sentFired = new AtomicBoolean();
    AtomicBoolean failedFired = new AtomicBoolean();
    AtomicBoolean disposedFired = new AtomicBoolean();
    CountDownLatch callbackRan = new AtomicDownLatchOne().latch;

    Future<WriteResult> blockingCall = vertx.executeBlocking(() -> {
      WriteResult result = ((WriteStreamInternal<Buffer>) clientSocket).write(Buffer.buffer("Hello"));
      result.disposeHandler(v -> disposedFired.set(true));
      result
        .onSuccess(v -> {
          sentFired.set(true);
          System.out.println("Sent");
          callbackRan.countDown();
        })
        .onFailure(err -> {
          failedFired.set(true);
          System.out.println("Failed");
          callbackRan.countDown();
        });
      return result;
    });

    // Wait until the Vert.x worker thread is paused inside OutboundMessageQueue.add()
    // after seeing eventuallyClosed == false, then close the TCP connection from the server.
    await(workerInRaceWindow, "workerInRaceWindow");
    serverSocketRef.get().close();

    // Wait for worker submission to finish after clientSocket.closeHandler released it.
    WriteResult writeResult = blockingCall.toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    // Give the Netty event loop plenty of time to process the scheduled drain task.
    boolean completed = callbackRan.await(2, TimeUnit.SECONDS);

    System.out.println("Expected callback output:     Failed");
    System.out.println("Actual callback completed:    " + completed);
    System.out.println("onSuccess(\"Sent\") fired:      " + sentFired.get());
    System.out.println("onFailure(\"Failed\") fired:    " + failedFired.get());
    System.out.println("WriteResult disposed fired:   " + disposedFired.get());
    System.out.println("WriteResult isComplete():     " + writeResult.isComplete());

    client.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
  }

  private static final class AtomicDownLatchOne {
    final CountDownLatch latch = new CountDownLatch(1);
  }

  private static void await(CountDownLatch latch, String name) throws InterruptedException {
    if (!latch.await(5, TimeUnit.SECONDS)) {
      throw new IllegalStateException("Timed out waiting for " + name);
    }
  }

  private static void awaitUnchecked(CountDownLatch latch, String name) {
    try {
      await(latch, name);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted waiting for " + name, e);
    }
  }
}
