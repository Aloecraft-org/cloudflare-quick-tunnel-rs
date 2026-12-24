# Implementation status

## Working end-to-end

The full chain — POST `/tunnel` → edge discovery → QUIC dial →
capnp-RPC `RegisterConnection` (with stub `CloudflaredServer`
bootstrap to satisfy the edge's liveness probe) → reactor loop
owning the inbound stream acceptor and reconnect-with-backoff →
HTTP/1.1 proxy to a local TCP listener → graceful
`unregisterConnection` on shutdown — is green under the gated
live tests. They run on a GitHub runner from the manually triggered
"Live tests" workflow, or locally:

```bash
CFQT_LIVE_TESTS=1 cargo test --lib --tests -- --ignored --nocapture --test-threads=1
# Last green run of live_chunked_response:
#   attempt 22: 200 OK body="chunk one, chunk two, chunk three"
#   streams_total=2 bytes_in=0 bytes_out=66 origin_connections=1
#   reactor: clean shutdown
```

## Module status

| Module           | Status | Notes |
|------------------|--------|-------|
| `api.rs`         | ✅     | POST /tunnel, exp-backoff retry, wiremock tests. |
| `edge.rs`        | ✅     | SRV + DoT fallback, 1h cache, shuffle. |
| `quic_dial.rs`   | ✅     | rustls + 3 CF CAs, ALPN argotunnel, SNI quic.cftunnel.com. |
| `rpc.rs`         | ✅     | RegisterConnection + stub server bootstrap + graceful unregister. ControlSession lives on its own thread (capnp-rpc is !Send). |
| `stream.rs`      | ✅     | Per-stream signature + version + capnp ConnectRequest/Response codecs. |
| `proxy.rs`       | ✅     | HTTP rebuild + httparse response; response bodies framed by length, chunked (decoded) or close; keep-alive pool with one retry on a stale socket. |
| `supervisor.rs`  | ✅     | accept_bi loop returning `SupervisorExit::{Shutdown, ConnectionLost}` so the reactor can stitch cycles. |
| `manager.rs`     | ✅     | Wires POST + first connect + one reactor per HA connection (2 by default); QuickTunnelHandle with metrics + shutdown / shutdown_with. |

## Resilience

- **Reconnect on edge close:** reactor exp backoff 1s → 2s → 4s →
  8s → 16s → 30s (capped). Up to 10 consecutive failures before
  the reactor exits. Reconnect uses `replace_existing=true` so the
  edge accepts the new register for that `conn_index`. `reconnects`
  metric counts successful re-registers.
- **Graceful shutdown:** `shutdown()` fires `unregisterConnection`,
  waits up to 30s for the edge to acknowledge it (normally well
  under a second), then closes the QUIC connection. A shutdown
  requested while a connection is still dialling or reconnecting
  interrupts it. Dropping the handle does the same in the
  background, without waiting.
- **Keepalive:** QUIC `keep_alive_interval = 1s`. Edge's
  `MaxIdleTimeout = 5s`; we stay well inside it.

## Known gaps

1. **A connection that cannot reconnect gives up silently.** After
   `MAX_RECONNECT_ATTEMPTS` (10) consecutive failures its reactor
   exits with only a log line. `QuickTunnelHandle` has no way to
   report that, so a tunnel whose connections have all given up
   looks healthy. `TunnelError::PermanentFailure` exists for this
   but is not produced yet.

2. **Shutdown does not drain.** Requests still in flight when
   `shutdown()` is called are cut off once the edge has been told
   to stop routing.

3. **Origin is `127.0.0.1:<port>` only**, with no timeout on the
   origin's response head and no explicit cap on concurrent
   streams (quinn's default of 100 per connection applies).

4. **Chunked request bodies and interim `1xx` responses are
   untested.** Response framing is covered; the request side and
   `100 Continue` are not.

5. **The two HA connections are not forced onto different edge
   regions.** Each picks from a fresh shuffle, so they usually
   differ in address but can land in the same data centre.

6. **No per-stream timing / status histogram.** Only
   `streams_total + bytes_in + bytes_out + reconnects` surface
   today.

7. **Status code 530 warmup (≈ 20-90s).** CF-side anycast routing
   propagation latency on a fresh quick tunnel. Reconnect doesn't
   change it — even named tunnels have this. Documented in the
   live test's poll deadline (120s).

8. **No dedicated reconnect simulation test.** The reactor's
   reconnect arm is exercised mechanically (supervisor exit
   matching + backoff curve unit test) but we don't have a test
   that forces a mid-flight connection drop and asserts the
   reactor re-acquires.

## Verified live runs

- `live_full_flow`: register, edge replies with a `bog01`
  connection UUID. Always green.
- `live_serve_http`: spawns local origin, brings up tunnel, polls
  public URL until echoed body returns. Green; ~40–90s end-to-end
  depending on edge warmup.
- `live_chunked_response`: a chunked, keep-alive origin through a
  real tunnel; the public body is the decoded payload and the second
  request reuses the pooled origin socket. Green.
- Manual curl through a sustained tunnel: ✅.
