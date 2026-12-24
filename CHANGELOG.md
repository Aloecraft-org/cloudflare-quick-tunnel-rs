# Changelog

All notable changes to this project will be documented here. The
format is loosely based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [SemVer](https://semver.org/).

## [Unreleased]

## [0.4.0] — 2026-12-24

First release of the
[Aloecraft-org fork](https://github.com/Aloecraft-org/cloudflare-quick-tunnel-rs),
on top of shadow3aaa's fork of lordmacu's 0.3.1. Released as a git
tag only; it is not published to crates.io.

### Changed

- **Package renamed back to `cloudflare-quick-tunnel`** (shadow3aaa's
  fork had renamed it to `dl-cloudflare-quick-tunnel`), so the library
  is `cloudflare_quick_tunnel` again, matching the README, the tests
  and the example. `repository` / `homepage` and the README badges now
  point at this fork.
- `Cargo.lock` is committed, resolved against the 1.86 MSRV, so CI no
  longer breaks when a dependency publishes a new release.
- `quic_dial` builds its rustls config with an explicit ring provider
  instead of the `ClientConfig::builder()` / `ring::default_provider()`
  calls rustls 0.23.48+ deprecates.

### Restored

- `[dev-dependencies]` and `examples/serve.rs`, which shadow3aaa's fork
  had dropped for embedding in another workspace. The unit and
  integration tests compile again.

### Fixed

- **`shutdown()` could hang forever.** The shutdown signal was a
  `Notify`, which only wakes tasks already waiting on it, so a reactor
  that was mid-connect (an HA leg still registering, or any leg
  reconnecting) missed it. It is now a `watch` channel that stays set,
  and shutdown also interrupts an in-flight connect instead of waiting
  for it.
- **`shutdown()` always took the full grace period (30 seconds by
  default) and never unregistered.** The `unregisterConnection` call
  was queued but the RPC system that sends it was no longer being
  run, so the edge was not told and the wait simply timed out.
  Shutdown now completes as soon as the edge acknowledges, and the
  QUIC connection is closed afterwards with an application code.
- **Responses were only framed correctly with a `Content-Length`.**
  On a keep-alive origin a 204, a 304, the answer to a `HEAD`, or a
  chunked response stalled the stream until the origin timed the
  connection out. Response bodies now end where HTTP says they do.
- **Chunked responses were forwarded with their chunk framing.** The
  body is now decoded and the `Transfer-Encoding` header dropped, as
  cloudflared does. Chunked and bodiless responses also return their
  socket to the keep-alive pool.
- **A pooled socket the origin had closed failed the next request.**
  The pool now discards idle sockets that were closed (or written to)
  by the origin, and a bodiless request that still lands on a dead
  pooled socket is replayed once on a fresh connection.

### Added

- `Pool::take_idle` and `Pool::connect`, the two halves of
  `Pool::acquire`.

### Tests

- Regression tests for each fix above (the `bug_*` tests, plus cases
  for chunk extensions and trailers, close-delimited bodies, the
  stale-socket retry and a WebSocket upgrade). They drive the proxy
  offline against a scripted local origin.
- A live test that serves a chunked, keep-alive response through a
  real tunnel, and a manually triggered "Live tests" workflow that
  runs every live test on a GitHub runner.
- An offline test of graceful unregister against a fake edge. The
  live tests now also fail if `shutdown()` is slow.
- CI builds the documentation with warnings denied and runs the
  offline tests under `tests/`.

### Documentation

- The README no longer claims WebAssembly support or an HTTP/2
  origin proxy, and lists the known issues. `docs/status.md` is
  brought up to date.

### Inherited from shadow3aaa's fork

- WebSocket `Connection` / `Upgrade` headers are re-synthesised after
  the edge strips them.
- Connect-request targets are parsed instead of sliced.
- Response headers are written without an intermediate copy; unused RPC
  scaffolding removed.
- The nested `[workspace]` and the release profiles were removed.

## [0.3.1] — 2026-05-14

### Changed

- **MSRV bumped 1.85 → 1.86.** `icu_*` 2.2.0 (transitive under
  `url` → `idna` → `idna_adapter` 1.2.2) require Rust 1.86. We
  don't pin the transitive — `url` is pulled by both `reqwest`
  and `hickory-resolver` so the only realistic fix is to move
  MSRV. 1.86 has been stable since April 2025.

## [0.3.0] — 2026-05-14

### Added

- **WebSocket Upgrade support.** `proxy_http` now runs the two
  byte halves truly concurrently after the response head is
  parsed, so 101 Switching Protocols connections flow indefinitely
  in both directions until either peer closes. Previously the
  bidi `join!` shape blocked on the request-body pump finishing
  first, which never happens for WS.

- **HA pool.** `QuickTunnelManager::with_ha_connections(n)`
  (default 2, max 4). Spawns N independent reactor tasks, each
  registering on a distinct `conn_index`. The edge load-balances
  inbound requests across the pool, and a single POP outage
  no longer triggers a ~5s downtime window — surviving legs
  keep serving while the dropped one reconnects.

- **TCP keep-alive pool against `127.0.0.1:<port>`.** New
  `pool::Pool` (LIFO idle list with 30s TTL, 16-entry cap)
  reduces per-stream socket-connect overhead. `proxy_http`
  analyses request + response shape — only Content-Length-
  bounded HTTP/1.1 requests with no Upgrade / chunked /
  Connection: close go through the pooled framed-read path.
  WebSocket Upgrades, Transfer-Encoding: chunked, and close-
  bound responses fall back to the bidi-pump and the socket
  is dropped at the end.

### Changed

- **MSRV bumped 1.78 → 1.85.** Two transitive deps
  (`wiremock` 0.6.5, `idna_adapter` 1.2.2) require `edition2024`
  which stabilised in Rust 1.85. The previous `wiremock = "=0.6.4"`
  pin in dev-deps is removed; resolver picks the latest 0.6.x
  again.

- `QuickTunnelHandle::shutdown` now waits for **every** HA reactor
  to drain + unregister, not just one.

- `Drop` for `QuickTunnelHandle` uses `Notify::notify_waiters`
  (one signal → N reactors) instead of a single oneshot.

## [0.2.0] — 2026-05-14

### Changed

- **No more `capnp` build-time dependency.** Cap'n Proto bindings
  are now pre-generated under `src/proto_gen/` and shipped with
  the crate. End users no longer need `capnproto` installed on
  the host to `cargo build` — only the Rust toolchain.

  - `build.rs` removed.
  - `capnpc` dropped from build-dependencies.
  - Maintainers regenerate via `scripts/regen-schemas.sh` after
    bumping the vendored schemas.

  This is a **build-system change**, not a behavioural one: the
  generated bindings are byte-identical to what `0.1.0`'s
  `build.rs` produced. Upgrade is a drop-in `cargo update`.

### Removed

- `0.1.0` was yanked from crates.io with reason
  "build-time `capnp` dependency unnecessary; upgrade to 0.2.0".

## [0.1.0] — 2026-05-14 (yanked)

First public release. End-to-end working: provision a Cloudflare
quick tunnel, dial the `argotunnel` edge over QUIC + Cap'n Proto-RPC,
proxy HTTP/1.1 requests to a local TCP listener, reconnect on edge
drop, unregister cleanly on shutdown.

### Added

- `QuickTunnelManager::new(port).start() -> QuickTunnelHandle` —
  one call surface for spinning up a tunnel.
- POST `/tunnel` client with exponential-backoff retry on 5xx and
  network errors; 4xx + business errors fail fast.
- SRV-based edge discovery against `_v2-origintunneld._tcp.argotunnel.com`
  with a DNS-over-TLS fallback to `1.1.1.1:853`. In-memory cache
  (1h TTL) + per-call shuffle.
- QUIC dial with `quinn` 0.11 + `rustls` 0.23 (ring), pinned
  to the three Cloudflare-internal CAs that sign `*.cftunnel.com`
  + the system trust store. ALPN `argotunnel`, SNI
  `quic.cftunnel.com`.
- Cap'n Proto-RPC `RegisterConnection` over the control stream;
  schemas vendored verbatim from `cloudflared` at the pinned
  commit recorded in `THIRD_PARTY_NOTICES.md`.
- Stub `CloudflaredServer` bootstrap so the edge's liveness probe
  resolves (without it, fresh tunnels return HTTP 530 for the
  full warmup window).
- Per-request HTTP/1.1 stream framing: parse `ConnectRequest`,
  rebuild HTTP head from `HttpMethod` / `HttpHost` /
  `HttpHeader:<Name>` metadata, byte-pump the body bidi to the
  local TCP listener, write `ConnectResponse` back with
  `HttpStatus` + headers.
- Supervisor accept loop returning `SupervisorExit::{Shutdown,
  ConnectionLost}` so the manager's reactor can stitch multiple
  cycles together.
- Reactor with exponential backoff (1s → 2s → 4s → 8s → 16s →
  30s capped) and up to 10 consecutive reconnect attempts.
  Subsequent registers use `replace_existing=true`.
- Graceful shutdown: `handle.shutdown_with(grace)` sends
  `unregisterConnection` with the configured grace period before
  closing the QUIC connection.
- `handle.metrics()` surfacing `streams_total`, `bytes_in`,
  `bytes_out`, and `reconnects` as live atomics.
- `examples/serve.rs` — minimal SIGINT-driven demo binary.

### Tests

- 19 unit tests across `api`, `edge`, `manager`, `proxy`,
  `quic_dial`, `rpc`, `stream`.
- 4 live tests gated on `CFQT_LIVE_TESTS=1`: edge discovery,
  QUIC handshake, full register flow, end-to-end HTTP through
  the tunnel.

### Build prerequisites

`capnp` >= 0.5.2 on the host so `build.rs` can regenerate the
schema bindings. `apt install capnproto` / `brew install capnp` /
`choco install capnproto`.
