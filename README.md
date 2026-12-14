# Vert.x PR #6462 Reproductions

Reproduction suites for the `OutboundMessageQueue` (`lines 85-92`) concurrent-closure lost-write bug in `eclipse-vertx/vert.x` at revision `d802cd90fc120348d034c95a1c7bc49331619879`.

## Branches

- **`app-level-repro`**: Application-level TCP (`NetServer` / `NetClient` / `NetSocket` / `vertx.executeBlocking`) reproduction against full `vertx-core:5.3.0-SNAPSHOT`.
- **`queue-level-regression`**: Standalone queue-level regression suite for `OutboundMessageQueue` and `OutboundWriteQueue`.
