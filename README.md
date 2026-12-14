# Vert.x PR #6462 — App-Level `NetSocket` Hang Reproduction

Application-level reproduction of the `OutboundMessageQueue.java` (lines 85–92) concurrent-closure lost-write bug against the full **Eclipse Vert.x 5.3.0-SNAPSHOT** runtime (`NetServer`, `NetClient`, `NetSocket`, `WriteResult`, and `vertx.executeBlocking(...)` worker threads).

- **Target repository:** `eclipse-vertx/vert.x`
- **Target revision:** `d802cd90fc120348d034c95a1c7bc49331619879` (PR #6462)
- **Companion queue-level regression suite:** `../vertx-pr6462-regression`

---

## What This Project Demonstrates

An application worker submits a normal Vert.x `NetSocket` write:

```java
socket.write(Buffer.buffer("Hello"))
  .onSuccess(v -> System.out.println("Sent"))
  .onFailure(err -> System.out.println("Failed"));
```

While the worker is executing off the connection's Netty `EventLoop`, the remote peer closes the TCP connection (`serverSocket.close()` → TCP FIN → `VertxConnection.handleClosed()` → `outboundWriteQueue.close()`).

| Scenario | Expected Output | Observed Output (`d802cd90fc`) |
|---|---|---|
| Normal write on open `NetSocket` (control) | `Sent` (`succeeded = true`) | `Sent` (`succeeded = true`) |
| Sequential `close()` then worker `write()` (control) | `Failed` (`VertxException: Connection was closed`) | `Failed` (`VertxException: Connection was closed`) |
| Worker `write()` overlapping TCP peer `close()` | `Failed` (`isComplete = true`, `failed = true`) | **(nothing — neither callback executes; `isComplete = false`, `disposed = false`)** |

---

## How Determinism Works

Instead of probabilistic stress loops or `Thread.sleep`, `RaceInterleavingAgent` attaches via `ByteBuddyAgent.install()` and instruments `OutboundMessageQueue.add(Object)` in memory with ASM, inserting a single static hook immediately after `if (eventuallyClosed)` returns `false` (line 85) and before `mqp.add(message)` (line 89):

1. A Vert.x worker (`vertx.executeBlocking(...)`) calls `clientSocket.write(Buffer.buffer("Hello"))`, passes `eventuallyClosed == false`, and pauses at the probe barrier.
2. The `NetServer` calls `serverSocket.close()`, sending a real TCP FIN to `clientSocket`.
3. `clientSocket.closeHandler(...)` fires on the client's Netty `EventLoop` after `VertxConnection.handleClosed()` has called `outboundWriteQueue.close()`, releasing the worker thread.
4. The worker thread executes `mqp.add(...)` and schedules `OutboundMessageQueue.drain()` onto the Netty `EventLoop`.
5. `drain()` sees `if (closed) return;` and exits without draining or releasing the `WritePromise`.
6. Neither `onSuccess` nor `onFailure` ever runs, `WriteResult.disposeHandler` never fires, and `WriteResult.isComplete()` stays `false`.

---

## Reproducible Build & Run Instructions

### 1. Install `io.vertx:vertx-core:5.3.0-SNAPSHOT` at revision `d802cd90fc` (one-time)

Because revision `d802cd90fc120348d034c95a1c7bc49331619879` is a development snapshot not published to Maven Central, install it into `~/.m2` first:

```bash
chmod +x setup-vertx.sh
./setup-vertx.sh
```

*(Requires JDK 17+, Maven 3.9+, `git`, and network access to GitHub on first run.)*

### 2. Run the interactive CLI demo (`AppLevelBugDemo`)

```bash
mvn -q compile exec:java
```

Observed output:

```text
=== Control: NetSocket closed BEFORE worker writes "Hello" ===
Callback completed within 2s: true
Observed callback output:     Failed (VertxException: Connection was closed)
WriteFuture failed():         true

=== Reproduction: worker socket.write("Hello") overlaps TCP peer close ===
Expected callback output:     Failed
Actual callback completed:    false
onSuccess("Sent") fired:      false
onFailure("Failed") fired:    false
WriteResult disposed fired:   false
WriteResult isComplete():     false
```

### 3. Run the JUnit test suite (`NetSocketAppLevelReproTest`)

- Run only the normal-operation controls (expected: **2 passed, 0 failed**):

  ```bash
  mvn test -Dtest='NetSocketAppLevelReproTest#control_*'
  ```

- Run the full suite including the concurrent peer-close regression test (expected on `d802cd90fc`: **2 controls pass, 1 regression test fails** showing `(none — neither callback executed)`):

  ```bash
  mvn test
  ```
