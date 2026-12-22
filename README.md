# net-socat

Multiprotocol bidirectional byte-stream relay (`SOcket CAT`) in Go 1.27 bridging `TCP`, `TCP-LISTEN`, `UDP`, `UDP-LISTEN`, `UNIX-CONNECT`, `UNIX-LISTEN`, `FILE`, and `STDIO` address descriptors with `fork` concurrency, unidirectional (`-u`/`-U`) pipes, `-x` directional hex traces, and a Go WebAssembly playground.

## System Intention & Functional Specification

`net-socat` generalizes dual-endpoint I/O plumbing so heterogeneous transport channels—network sockets, Unix domain sockets, regular files, and standard I/O pipes—can be composed symmetrically from two declarative address strings:

- **Declarative Endpoint Grammar (`TYPE:TARGET,opt=val,...`):** Parses `TCP` / `TCP-LISTEN`, `UDP` / `UDP-LISTEN`, `UNIX-CONNECT` / `UNIX-LISTEN`, `FILE` / `OPEN`, and `STDIO` (`-`) descriptors along with modifiers (`fork`, `reuseaddr`, `bind=...`, `create`, `append`, `trunc`).
- **Symmetric Channel Abstraction:** Adapts TCP sockets, Unix sockets, UDP datagram sessions, OS file handles, and `io.Reader`/`io.Writer` pairs to a common `Channel` interface supporting independent write half-closes (`CloseWrite()`).
- **Bidirectional & Unidirectional Splicing:** Supports full-duplex bidirectional splicing by default, left-to-right only (`-u`), right-to-left only (`-U`), idle inactivity timers (`-T`), and concurrent multi-client listener forwarding (`fork`).
- **Directional Wire Trace (`-x`):** Emits timestamped `>` and `<` hexadecimal + ASCII frame blocks onto `stderr` without polluting bridged payload streams.

## Architecture & Data Flow

```text
  Address 1 Spec                                 Address 2 Spec
  (e.g. TCP-LISTEN:8080,fork)                    (e.g. UNIX-CONNECT:/run/app.sock)
              |                                                |
              v                                                v
 +-------------------------+                      +-------------------------+
 | spec.Parse(left)        |                      | spec.Parse(right)       |
 +------------+------------+                      +------------+------------+
              |                                                |
              +------------------+          +------------------+
                                 v          v
                      +--------------------------------+
                      | relay.Run & Listener Fork Loop |
                      +---------------+----------------+
                                      |
                                      v
                      +--------------------------------+
                      | relay.Splice (Channel <=> Chan)|
                      | - Full-Duplex or -u / -U       |
                      | - Half-Close (CloseWrite)      |
                      | - Mutex-Synced -x Hex Trace    |
                      +--------------------------------+
```

## Module Responsibilities

| Module / File | Responsibility |
| :--- | :--- |
| `cmd/net-socat/main.go` | CLI flag parsing (`-u`, `-U`, `-x`, `-T`, `-demo`), OS signal handling, and dual-endpoint relay invocation. |
| `internal/spec/address.go` | Socat address grammar parser and option normalizer (`fork`, `reuseaddr`, `bind`, `create`, `append`, `trunc`). |
| `internal/relay/splice.go` | `Channel` adapters (`net.TCPConn`, `net.UnixConn`, files, `STDIO`), listener `fork` orchestration, `Splice` half-close engine, and `-x` hex formatter. |
| `internal/demo/demo.go` | Virtualized dual-endpoint splicing harness driving `spec.Parse` and `relay.Splice` for `make demo` and the Go WASM UI. |
| `cmd/wasm-demo/main.go` | `GOOS=js GOARCH=wasm` bridge exporting live address parsing and stream splicing to `web/`. |
| `internal/relay/splice_test.go` | Unit and integration tests covering `TCP-LISTEN,fork` multi-client port forwarding, `UNIX-LISTEN` domain sockets, and unidirectional `STDIO -> FILE` sinks. |

## Design Decisions & Trade-offs

- **Listener Symmetry Flipping:** Users may place a listening address on either the left (`TCP-LISTEN:8000 STDIO`) or the right (`STDIO TCP-LISTEN:8000`). When the right endpoint is a listener, `relay.Run` inverts `-u`/`-U` directionality and swaps returned byte counters so semantics stay consistent regardless of argument order.
- **Socket File Cleanup on `UNIX-LISTEN`:** Stale filesystem socket nodes prevent `net.Listen("unix", path)` from rebinding after an unclean crash; `runWithListener` unlinks pre-existing paths on startup and removes the socket node on graceful shutdown.
- **Goroutine-Per-Session `fork` vs. Single-Shot Default:** Matching classic `socat`, listeners process a single session and exit unless `,fork` is specified, allowing deterministic one-shot file/pipe transfers in shell pipelines.

## Time & Space Complexity

*Note: Complexity reflects $C$ concurrent `fork` sessions transferring $N$ bytes per session across fixed 32 KiB splice buffers.*

| Operation | Time Complexity | Space Complexity |
| :--- | :--- | :--- |
| Endpoint Descriptor Parsing | $O(L)$ for descriptor string length $L$ | $O(M)$ for $M$ comma-separated options |
| Bidirectional Stream Splice ($N$ bytes) | $O(N)$ across 2 pump goroutines | $O(1)$ per session (two 32 KiB buffers) |
| Multi-Client `fork` Relay | $O(N)$ per concurrent stream | $O(C)$ active goroutine pairs & buffers |

## Edge Cases Handled

- **Asymmetric EOF Across Heterogeneous Transports:** Bridging finite `STDIO` or `FILE` inputs into a `TCP` or `UNIX` socket invokes `CloseWrite()` once input hits `EOF`, allowing the remote daemon to finish transmitting its response before closing the reverse path.
- **Unidirectional Sink Safety (`-u` / `-U`):** Launches only the active directional pump goroutine so write-only `FILE` targets do not trigger immediate read `EOF` teardown on the opposite leg.
- **Concurrent `-x` Trace Interleaving:** Serializes `FormatTraceBlock` writes under a mutex so `>` and `<` hex frames from full-duplex traffic remain intact and readable.

## Usage & Verification Commands

```bash
# Run formatting check, static analysis, and race-detector test suite
make lint
make test

# Run self-contained local CLI multiprotocol relay walkthrough
make demo

# Build standalone binary and static GitHub Pages WASM playground (./dist)
make build
make build-pages

# Forward local port 8080 concurrently to an upstream TCP service with hex tracing
./bin/net-socat -x TCP-LISTEN:8080,fork,reuseaddr,bind=127.0.0.1 TCP:127.0.0.1:9000

# Bridge stdin unidirectionally into an append-only log file
printf "event=deploy_ok\n" | ./bin/net-socat -u - FILE:./audit.log,create,append
```

## Key Engineering Learnings

- **Half-Close Across Unix Domain Sockets:** Like `*net.TCPConn`, Go's `*net.UnixConn` supports `CloseWrite()` (`SHUT_WR`), which is required when speaking HTTP/1.0 over Unix sockets (such as container daemon APIs) that wait for client `EOF` or header completion before replying.
- **Descriptor Grammar Extensibility:** Separating `internal/spec` parsing from `internal/relay` channel opening keeps transport options orthogonal and testable without opening OS sockets during grammar validation.
