package com.example.vertxrepro;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.internal.streams.WriteResult;
import io.vertx.core.internal.streams.WriteStreamInternal;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetServer;
import io.vertx.core.net.NetSocket;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * App-level Vert.x TCP integration tests using real {@link Vertx}, {@link NetServer},
 * {@link NetClient}, {@link NetSocket}, and {@code vertx.executeBlocking(...)}.
 */
public class NetSocketAppLevelReproTest {

  private Vertx vertx;
  private NetServer server;
  private NetClient client;
  private NetSocket clientSocket;
  private NetSocket serverSocket;
  private CountDownLatch clientClosed;
  private CountDownLatch serverReceivedLatch;
  private AtomicReference<String> serverReceived;

  @BeforeClass
  public static void installAgent() {
    RaceInterleavingAgent.install();
  }

  @Before
  public void setUp() throws Exception {
    RaceInterleavingAgent.clearHook();
    vertx = Vertx.vertx();
    clientClosed = new CountDownLatch(1);
    serverReceivedLatch = new CountDownLatch(1);
    serverReceived = new AtomicReference<>();
    CountDownLatch serverAccepted = new CountDownLatch(1);

    server = vertx.createNetServer()
      .connectHandler(s -> {
        serverSocket = s;
        s.handler(buf -> {
          serverReceived.set(buf.toString());
          serverReceivedLatch.countDown();
        });
        serverAccepted.countDown();
      })
      .listen(0, "127.0.0.1")
      .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    client = vertx.createNetClient();
    clientSocket = client.connect(server.actualPort(), "127.0.0.1")
      .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    clientSocket.closeHandler(v -> clientClosed.countDown());

    assertTrue("Server did not accept connection", serverAccepted.await(5, TimeUnit.SECONDS));
  }

  @After
  public void tearDown() throws Exception {
    RaceInterleavingAgent.clearHook();
    if (client != null) {
      client.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
    if (server != null) {
      server.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
    if (vertx != null) {
      vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }
  }

  @Test
  public void control_workerWriteOnOpenSocketSucceedsAndDeliversData() throws Exception {
    CountDownLatch callbackRan = new CountDownLatch(1);
    AtomicReference<String> outcome = new AtomicReference<>();

    Future<Void> future = vertx.executeBlocking(() -> {
      Future<Void> f = clientSocket.write(Buffer.buffer("Hello"));
      f.onSuccess(v -> {
        outcome.set("Sent");
        callbackRan.countDown();
      }).onFailure(err -> {
        outcome.set("Failed");
        callbackRan.countDown();
      });
      return f;
    }).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertTrue("Write callback did not execute", callbackRan.await(5, TimeUnit.SECONDS));
    assertEquals("Sent", outcome.get());
    assertTrue(future.succeeded());

    assertTrue("Server did not receive payload", serverReceivedLatch.await(5, TimeUnit.SECONDS));
    assertEquals("Hello", serverReceived.get());
  }

  @Test
  public void control_workerWriteAfterSequentialPeerCloseFailsCleanly() throws Exception {
    serverSocket.close();
    assertTrue("Client socket closeHandler did not fire", clientClosed.await(5, TimeUnit.SECONDS));

    CountDownLatch callbackRan = new CountDownLatch(1);
    AtomicReference<String> outcome = new AtomicReference<>();

    WriteResult result = vertx.executeBlocking(() -> {
      WriteResult r = ((WriteStreamInternal<Buffer>) clientSocket).write(Buffer.buffer("Hello"));
      r.onSuccess(v -> {
        outcome.set("Sent");
        callbackRan.countDown();
      }).onFailure(err -> {
        outcome.set("Failed");
        callbackRan.countDown();
      });
      return r;
    }).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

    assertTrue("Failure callback did not execute", callbackRan.await(5, TimeUnit.SECONDS));
    assertEquals("Failed", outcome.get());
    assertTrue(result.failed());
    assertFalse(result.succeeded());
  }

  @Test
  public void regression_workerWriteOverlappingPeerCloseMustFailNotHang() throws Exception {
    CountDownLatch workerInRaceWindow = new CountDownLatch(1);
    CountDownLatch callbackRan = new CountDownLatch(1);
    AtomicReference<String> outcome = new AtomicReference<>("(none — neither callback executed)");
    AtomicBoolean disposed = new AtomicBoolean();

    RaceInterleavingAgent.setBeforeOffLoopEnqueueHook(() -> {
      RaceInterleavingAgent.clearHook();
      workerInRaceWindow.countDown();
      try {
        if (!clientClosed.await(5, TimeUnit.SECONDS)) {
          throw new IllegalStateException("Timed out waiting for peer close");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    });

    Future<WriteResult> blockingWrite = vertx.executeBlocking(() -> {
      WriteResult r = ((WriteStreamInternal<Buffer>) clientSocket).write(Buffer.buffer("Hello"));
      r.disposeHandler(v -> disposed.set(true));
      r.onSuccess(v -> {
        outcome.set("Sent");
        callbackRan.countDown();
      }).onFailure(err -> {
        outcome.set("Failed");
        callbackRan.countDown();
      });
      return r;
    });

    assertTrue("Worker did not reach OutboundMessageQueue race window", workerInRaceWindow.await(5, TimeUnit.SECONDS));
    serverSocket.close();

    WriteResult result = blockingWrite.toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    boolean completed = callbackRan.await(2, TimeUnit.SECONDS);

    assertTrue(
      "Expected socket.write(\"Hello\") callback to fire (\"Failed\"), but observed: "
        + outcome.get() + ", isComplete=" + result.isComplete() + ", disposed=" + disposed.get(),
      completed
    );
    assertEquals("Failed", outcome.get());
    assertTrue(result.failed());
  }
}
