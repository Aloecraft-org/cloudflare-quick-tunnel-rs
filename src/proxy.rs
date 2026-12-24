//! Per-request HTTP/1.1 proxy: bridge an inbound capnp-framed
//! stream from the edge to the local TCP listener the caller
//! wants to expose at `https://<sub>.trycloudflare.com`.
//!
//! Two code paths share the same entry point:
//!
//! - **Pooled HTTP/1.1** — for plain requests with no Upgrade /
//!   chunked request body / Connection: close. Acquires a keep-alive
//!   socket from [`crate::pool::Pool`], forwards the request, then
//!   forwards the response body according to its framing (length,
//!   chunked, or until close) and releases the socket back to the pool when
//!   the response ended on a clean message boundary. Slashes
//!   per-request socket connect cost.
//!
//! - **Bidi-pump fallback** — WebSocket Upgrades (101 Switching
//!   Protocols), chunked request bodies, and close-bound requests
//!   run the two directions concurrently. The socket is dropped at
//!   the end; no pooling.
//!
//! Either way the edge receives the response *payload*: chunked
//! transfer coding is decoded here, as cloudflared's HTTP client does,
//! because it is a property of the origin connection only.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::{AsyncReadExt, AsyncWriteExt};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tracing::{debug, warn};

use crate::error::TunnelError;
use crate::pool::Pool;
#[cfg(test)]
use crate::stream::HTTP_HEADER_KEY;
use crate::stream::{
    self, ConnectRequest, ConnectionType, HTTP_HOST_KEY, HTTP_METHOD_KEY, HTTP_STATUS_KEY,
};

/// Byte counters the supervisor accumulates across all streams.
#[derive(Debug, Default, Clone)]
pub struct StreamCounters {
    pub bytes_in: Arc<AtomicU64>,
    pub bytes_out: Arc<AtomicU64>,
}

/// How long we wait for the local TCP listener to accept the first
/// byte. Quick tunnels often run alongside a process that just
/// finished booting; 5s gives a generous margin.
pub const LOCAL_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Hard cap on the response header section.
const MAX_HEADER_BYTES: usize = 32 * 1024;

/// Hard cap on one chunk-size line or trailer line of a chunked body.
const MAX_CHUNK_LINE_BYTES: u64 = 8 * 1024;

/// Drive one inbound request stream to completion. Reads the
/// `ConnectRequest`, dispatches by type, writes the
/// `ConnectResponse` back, pumps the body.
pub async fn handle_inbound_stream(
    local_port: u16,
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    counters: StreamCounters,
    pool: Arc<Pool>,
) -> Result<(), TunnelError> {
    let (mut reader, mut writer) = stream::split(send, recv);
    let req = stream::read_connect_request(&mut reader).await?;
    debug!(dest = %req.dest, ty = ?req.conn_type, "inbound stream");

    match req.conn_type {
        ConnectionType::Http | ConnectionType::Websocket => {
            proxy_http(local_port, req, reader, writer, counters, pool).await
        }
        ConnectionType::Tcp => {
            proxy_tcp(local_port, &req, &mut reader, &mut writer, &counters).await
        }
    }
}

// ── Request shape analysis ───────────────────────────────────────────────────

#[derive(Debug, Clone, Copy)]
struct RequestShape {
    /// Either a known body length (`Some(n)`) or `None` when the
    /// request advertises no body (no Content-Length, no Transfer-
    /// Encoding).
    content_length: Option<u64>,
    /// `Transfer-Encoding: chunked` on the request.
    is_chunked: bool,
    /// Has `Connection: upgrade` or `Upgrade:` header.
    is_upgrade: bool,
    /// Edge / client asked for explicit close on this request.
    wants_close: bool,
}

impl RequestShape {
    fn poolable(&self) -> bool {
        !self.is_chunked && !self.is_upgrade && !self.wants_close
    }
}

const HTTP_HEADER_PREFIX: &str = "HttpHeader:";

fn analyse_request(req: &ConnectRequest) -> RequestShape {
    let mut shape = RequestShape {
        content_length: None,
        is_chunked: false,
        is_upgrade: false,
        wants_close: false,
    };
    for (k, v) in &req.metadata {
        let Some(name) = k.strip_prefix(HTTP_HEADER_PREFIX) else {
            continue;
        };
        let lname = name.to_ascii_lowercase();
        let lval = v.to_ascii_lowercase();
        match lname.as_str() {
            "content-length" => {
                shape.content_length = v.parse().ok();
            }
            "transfer-encoding" if lval.contains("chunked") => {
                shape.is_chunked = true;
            }
            "upgrade" => {
                shape.is_upgrade = true;
            }
            "connection" => {
                if lval.contains("upgrade") {
                    shape.is_upgrade = true;
                }
                if lval.contains("close") {
                    shape.wants_close = true;
                }
            }
            _ => {}
        }
    }
    if matches!(req.conn_type, ConnectionType::Websocket) {
        shape.is_upgrade = true;
    }
    shape
}

#[derive(Debug, Clone)]
struct ResponseShape {
    content_length: Option<u64>,
    is_chunked: bool,
    is_upgrade: bool, // status 101 or `Connection: upgrade`
    wants_close: bool,
}

impl ResponseShape {
    /// Whether the origin intends to keep the connection usable for
    /// another request once this response has been read in full.
    fn poolable(&self) -> bool {
        !self.is_upgrade && !self.wants_close
    }
}

/// How the end of a response body is determined (RFC 9112 §6.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyFraming {
    /// The response has no body, whatever its headers say: it answers
    /// a `HEAD` request, or its status is 204 or 304.
    Empty,
    /// `Transfer-Encoding: chunked`; ends at the zero-length chunk.
    Chunked,
    /// Exactly `Content-Length` bytes.
    Length(u64),
    /// No framing information: the body runs until the origin closes
    /// the connection. Also used once a connection has been upgraded,
    /// when it is an opaque byte tunnel.
    UntilClose,
}

fn response_framing(is_head: bool, status: u16, shape: &ResponseShape) -> BodyFraming {
    if shape.is_upgrade {
        BodyFraming::UntilClose
    } else if is_head || status == 204 || status == 304 {
        BodyFraming::Empty
    } else if shape.is_chunked {
        // Takes precedence over Content-Length when both are present.
        BodyFraming::Chunked
    } else if let Some(n) = shape.content_length {
        BodyFraming::Length(n)
    } else {
        BodyFraming::UntilClose
    }
}

fn is_head_request(req: &ConnectRequest) -> bool {
    req.meta(HTTP_METHOD_KEY)
        .is_some_and(|m| m.eq_ignore_ascii_case("HEAD"))
}

fn analyse_response(status: u16, headers: &[(String, String)]) -> ResponseShape {
    let mut shape = ResponseShape {
        content_length: None,
        is_chunked: false,
        is_upgrade: status == 101,
        wants_close: false,
    };
    for (name, value) in headers {
        let lname = name.to_ascii_lowercase();
        let lval = value.to_ascii_lowercase();
        match lname.as_str() {
            "content-length" => shape.content_length = value.parse().ok(),
            "transfer-encoding" if lval.contains("chunked") => {
                shape.is_chunked = true;
            }
            "connection" => {
                if lval.contains("close") {
                    shape.wants_close = true;
                }
                if lval.contains("upgrade") {
                    shape.is_upgrade = true;
                }
            }
            "upgrade" => shape.is_upgrade = true,
            _ => {}
        }
    }
    shape
}

// ── HTTP path ────────────────────────────────────────────────────────────────

async fn proxy_http<R, W>(
    local_port: u16,
    request: ConnectRequest,
    from_edge: R,
    mut to_edge: W,
    counters: StreamCounters,
    pool: Arc<Pool>,
) -> Result<(), TunnelError>
where
    R: futures::io::AsyncRead + Unpin,
    W: futures::io::AsyncWrite + Unpin,
{
    let req_shape = analyse_request(&request);
    let is_head = is_head_request(&request);

    // Acquire socket (pool hit or fresh connect).
    let (tcp, reused) = match pool.take_idle().await {
        Some(tcp) => (tcp, true),
        None => match connect_origin(&pool, &mut to_edge, local_port).await? {
            Some(tcp) => (tcp, false),
            None => return Ok(()),
        },
    };

    // Synthesise the HTTP/1.1 request head.
    let head = build_request_head(&request, req_shape.poolable());

    if req_shape.poolable() {
        // ── Pooled framed path ──
        run_pooled(
            req_shape, is_head, &head, tcp, reused, from_edge, to_edge, counters, &pool, local_port,
        )
        .await
    } else {
        // ── Bidi pump fallback (WS / chunked / close-bound) ──
        let (tcp_read, mut tcp_write) = tcp.into_split();
        tcp_write
            .write_all(head.as_bytes())
            .await
            .map_err(|e| TunnelError::Internal(format!("tcp write head: {e}")))?;
        run_bidi(is_head, from_edge, to_edge, tcp_read, tcp_write, counters).await
    }
}

/// Open a fresh connection to the local origin. On failure the matching
/// error response has already been written to the edge and `None` is
/// returned, so the caller just stops.
async fn connect_origin<W>(
    pool: &Pool,
    to_edge: &mut W,
    local_port: u16,
) -> Result<Option<TcpStream>, TunnelError>
where
    W: futures::io::AsyncWrite + Unpin,
{
    match tokio::time::timeout(LOCAL_CONNECT_TIMEOUT, pool.connect()).await {
        Ok(Ok(tcp)) => Ok(Some(tcp)),
        Ok(Err(e)) => {
            warn!(error = %e, local_port, "TCP connect refused");
            write_error_response(to_edge, 502, &format!("local connect: {e}")).await?;
            Ok(None)
        }
        Err(_) => {
            warn!(local_port, "TCP connect timed out");
            write_error_response(to_edge, 504, "local connect timed out").await?;
            Ok(None)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_pooled<R, W>(
    req_shape: RequestShape,
    is_head: bool,
    head: &str,
    mut tcp: TcpStream,
    reused: bool,
    mut from_edge: R,
    mut to_edge: W,
    counters: StreamCounters,
    pool: &Pool,
    local_port: u16,
) -> Result<(), TunnelError>
where
    R: futures::io::AsyncRead + Unpin,
    W: futures::io::AsyncWrite + Unpin,
{
    // 1. Send the request and read the response head. The socket is
    //    never shut down for writing: it has to stay usable for the
    //    next request from the pool.
    //
    //    A pooled socket can die between the pool's liveness check and
    //    our write (the origin timing out an idle connection is the
    //    usual cause). If it yields no response at all and the request
    //    has no body we would have to replay, try once more on a fresh
    //    connection.
    let body_len = req_shape.content_length.unwrap_or(0);
    let mut may_retry = reused && body_len == 0;
    let (status, headers, leftover) = loop {
        let attempt =
            send_request(&mut tcp, head, body_len, &mut from_edge, &counters.bytes_in).await;
        match attempt {
            Ok(response) => break response,
            Err(e) if may_retry && e.no_response => {
                debug!(error = %e.error, "pooled origin socket was dead; retrying on a fresh one");
                may_retry = false;
                tcp = match connect_origin(pool, &mut to_edge, local_port).await? {
                    Some(tcp) => tcp,
                    None => return Ok(()),
                };
            }
            Err(e) => return Err(e.error),
        }
    };
    debug!(status, header_count = headers.len(), "origin response");
    let resp_shape = analyse_response(status, &headers);
    let framing = response_framing(is_head, status, &resp_shape);

    // 2. Echo status + headers back to edge.
    let headers = headers_for_edge(headers, framing);
    write_origin_response(&mut to_edge, status, &headers).await?;

    // 3. Forward the body. A body that runs until the origin closes
    //    can end in a reset rather than a clean EOF; that still ends
    //    the response, so it is not treated as a failure.
    let on_boundary = match forward_response_body(
        &mut tcp,
        leftover,
        framing,
        &mut to_edge,
        &counters.bytes_out,
    )
    .await
    {
        Ok(on_boundary) => on_boundary,
        Err(_) if framing == BodyFraming::UntilClose => false,
        Err(e) => return Err(e),
    };
    to_edge
        .close()
        .await
        .map_err(|e| TunnelError::Internal(format!("close to_edge: {e}")))?;

    // 4. Keep the socket only if the origin is willing and we stopped
    //    exactly at the end of the response.
    if on_boundary && resp_shape.poolable() {
        pool.release(tcp).await;
    }
    Ok(())
}

/// Write the request head plus `body_len` body bytes from the edge to
/// the origin, then read the response head.
async fn send_request<R>(
    tcp: &mut TcpStream,
    head: &str,
    body_len: u64,
    from_edge: &mut R,
    in_counter: &AtomicU64,
) -> Result<ResponseHead, HeadError>
where
    R: futures::io::AsyncRead + Unpin,
{
    if let Err(e) = tcp.write_all(head.as_bytes()).await {
        return Err(HeadError {
            error: TunnelError::Internal(format!("tcp write head: {e}")),
            no_response: true,
        });
    }
    if body_len > 0 {
        pump_n_futures_to_tokio(from_edge, tcp, body_len, in_counter)
            .await
            .map_err(HeadError::from)?;
    }
    read_http_response_head(tcp).await
}

/// Drop the headers that describe framing we undo before forwarding.
fn headers_for_edge(headers: Vec<(String, String)>, framing: BodyFraming) -> Vec<(String, String)> {
    if framing != BodyFraming::Chunked {
        return headers;
    }
    headers
        .into_iter()
        .filter(|(name, _)| !name.eq_ignore_ascii_case("transfer-encoding"))
        .collect()
}

/// Forward a response body from the origin to the edge according to
/// `framing`. `leftover` holds the bytes that were read past the end
/// of the response head.
///
/// Returns whether the origin connection was left exactly on a message
/// boundary, i.e. the whole body was consumed and nothing else has
/// been read from the socket.
async fn forward_response_body<R, W>(
    origin: &mut R,
    leftover: Vec<u8>,
    framing: BodyFraming,
    to_edge: &mut W,
    out_counter: &AtomicU64,
) -> Result<bool, TunnelError>
where
    R: tokio::io::AsyncRead + Unpin,
    W: futures::io::AsyncWrite + Unpin,
{
    let leftover_len = leftover.len() as u64;
    let mut reader = tokio::io::BufReader::new(tokio::io::AsyncReadExt::chain(
        std::io::Cursor::new(leftover),
        origin,
    ));
    match framing {
        BodyFraming::Empty => {}
        BodyFraming::Length(n) => {
            pump_n_tokio_to_futures(&mut reader, to_edge, n, out_counter).await?;
        }
        BodyFraming::Chunked => {
            pump_chunked_tokio_to_futures(&mut reader, to_edge, out_counter).await?;
        }
        BodyFraming::UntilClose => {
            pump_tokio_to_futures_counted(&mut reader, to_edge, out_counter).await?;
            return Ok(false);
        }
    }
    let (leftover, _) = reader.get_ref().get_ref();
    Ok(reader.buffer().is_empty() && leftover.position() == leftover_len)
}

async fn run_bidi<R, W>(
    is_head: bool,
    mut from_edge: R,
    mut to_edge: W,
    mut tcp_read: tokio::net::tcp::OwnedReadHalf,
    mut tcp_write: tokio::net::tcp::OwnedWriteHalf,
    counters: StreamCounters,
) -> Result<(), TunnelError>
where
    R: futures::io::AsyncRead + Unpin,
    W: futures::io::AsyncWrite + Unpin,
{
    // Two concurrent halves. The request half terminates when the edge
    // EOFs; the response half when the response body ends (for an
    // upgraded connection, when the origin closes). Used for WebSocket
    // Upgrades (where both directions flow indefinitely) and for
    // non-pool-friendly HTTP (chunked request body / close-bound).
    let in_counter = counters.bytes_in.clone();
    let out_counter = counters.bytes_out.clone();
    let edge_to_local = async {
        let _ = pump_futures_to_tokio_counted(&mut from_edge, &mut tcp_write, &in_counter).await;
        let _ = tcp_write.shutdown().await;
        Ok::<(), TunnelError>(())
    };
    let local_to_edge = async {
        let (status, headers, leftover) = read_http_response_head(&mut tcp_read).await?;
        debug!(
            status,
            header_count = headers.len(),
            "origin response (bidi)"
        );
        let resp_shape = analyse_response(status, &headers);
        let framing = response_framing(is_head, status, &resp_shape);
        let headers = headers_for_edge(headers, framing);
        write_origin_response(&mut to_edge, status, &headers).await?;
        forward_response_body(&mut tcp_read, leftover, framing, &mut to_edge, &out_counter)
            .await
            .map(|_| ())
    };

    let (_, response_result) = tokio::join!(edge_to_local, local_to_edge);
    response_result?;
    to_edge
        .close()
        .await
        .map_err(|e| TunnelError::Internal(format!("close to_edge: {e}")))?;
    Ok(())
}

// ── HTTP head builder ───────────────────────────────────────────────────────

fn build_request_head(req: &ConnectRequest, keep_alive: bool) -> String {
    let method = req.meta(HTTP_METHOD_KEY).unwrap_or("GET");
    let host = req.meta(HTTP_HOST_KEY).unwrap_or("");
    let path = extract_path(&req.dest);

    let mut head = String::with_capacity(256);
    head.push_str(method);
    head.push(' ');
    head.push_str(&path);
    head.push_str(" HTTP/1.1\r\n");
    if !host.is_empty() {
        head.push_str("Host: ");
        head.push_str(host);
        head.push_str("\r\n");
    }

    let mut saw_connection = false;
    let mut saw_upgrade = false;
    for (k, v) in &req.metadata {
        if let Some(name) = k.strip_prefix(HTTP_HEADER_PREFIX) {
            if name.eq_ignore_ascii_case("host") {
                continue;
            }
            if name.eq_ignore_ascii_case("connection") {
                saw_connection = true;
            }
            if name.eq_ignore_ascii_case("upgrade") {
                saw_upgrade = true;
            }
            head.push_str(name);
            head.push_str(": ");
            head.push_str(v);
            head.push_str("\r\n");
        }
    }
    // The Cloudflare edge strips the hop-by-hop `Connection` / `Upgrade`
    // headers, so a WebSocket connection must have them re-synthesised here or
    // the local origin never sees an upgrade and replies with plain HTTP.
    if matches!(req.conn_type, ConnectionType::Websocket) {
        if !saw_connection {
            head.push_str("Connection: Upgrade\r\n");
        }
        if !saw_upgrade {
            head.push_str("Upgrade: websocket\r\n");
        }
    } else if !saw_connection {
        // Tell the local server whether to keep the socket alive.
        if keep_alive {
            head.push_str("Connection: keep-alive\r\n");
        } else {
            head.push_str("Connection: close\r\n");
        }
    }
    head.push_str("\r\n");
    head
}

/// Request-target (path + query) for an inbound connect destination.
///
/// Absolute-form `http`/`https` URIs keep path and query. Other schemes are
/// not rewritten to `/`. Origin-form targets that already start with `/` are
/// kept, including their query string. Anything else defaults to `/`.
fn extract_path(dest: &str) -> String {
    if let Some(scheme) = scheme_of(dest) {
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return dest.to_string();
        }
        return path_and_query(dest).unwrap_or_else(|| "/".to_string());
    }
    if dest.starts_with('/') {
        dest.to_string()
    } else {
        "/".into()
    }
}

fn scheme_of(dest: &str) -> Option<&str> {
    let (scheme, rest) = dest.split_once("://")?;
    if scheme.is_empty() || rest.is_empty() {
        return None;
    }
    if scheme
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'-' || b == b'.')
    {
        Some(scheme)
    } else {
        None
    }
}

fn path_and_query(dest: &str) -> Option<String> {
    let rest = dest.split_once("://")?.1;
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    if authority_end == 0 {
        return None;
    }
    let after_authority = &rest[authority_end..];
    let without_fragment = after_authority
        .split_once('#')
        .map(|(path, _)| path)
        .unwrap_or(after_authority);
    if without_fragment.is_empty() {
        return Some("/".to_string());
    }
    if without_fragment.starts_with('?') {
        return Some(format!("/{without_fragment}"));
    }
    Some(without_fragment.to_string())
}

async fn write_error_response<W>(writer: &mut W, status: u16, msg: &str) -> Result<(), TunnelError>
where
    W: futures::io::AsyncWrite + Unpin,
{
    let status_value = status.to_string();
    stream::write_connect_response(writer, msg, &[(HTTP_STATUS_KEY, status_value.as_str())])
        .await?;
    Ok(())
}

/// Write `HttpStatus` and each raw origin header as `HttpHeader:<Name>`.
/// Each key is copied into the capnp message immediately, so there is no
/// owned metadata vector and no second pass that reborrows it.
async fn write_origin_response<W>(
    writer: &mut W,
    status: u16,
    headers: &[(String, String)],
) -> Result<(), TunnelError>
where
    W: futures::io::AsyncWrite + Unpin,
{
    use capnp::message::Builder;
    use capnp_futures::serialize;

    writer
        .write_all(&stream::DATA_STREAM_SIGNATURE)
        .await
        .map_err(|e| TunnelError::Internal(format!("write signature: {e}")))?;
    writer
        .write_all(&stream::PROTOCOL_V1)
        .await
        .map_err(|e| TunnelError::Internal(format!("write version: {e}")))?;

    let status_value = status.to_string();
    let mut message = Builder::new_default();
    {
        let mut root: crate::quic_metadata_protocol_capnp::connect_response::Builder =
            message.init_root();
        root.set_error("");
        let mut meta = root.init_metadata((headers.len() + 1) as u32);
        {
            let mut entry = meta.reborrow().get(0);
            entry.set_key(HTTP_STATUS_KEY);
            entry.set_val(&status_value);
        }
        for (i, (name, value)) in headers.iter().enumerate() {
            let mut key = String::with_capacity(HTTP_HEADER_PREFIX.len() + name.len());
            key.push_str(HTTP_HEADER_PREFIX);
            key.push_str(name);
            let mut entry = meta.reborrow().get((i + 1) as u32);
            entry.set_key(&key);
            entry.set_val(value);
        }
    }
    serialize::write_message(&mut *writer, &message)
        .await
        .map_err(|e| TunnelError::Internal(format!("write capnp: {e}")))?;
    writer
        .flush()
        .await
        .map_err(|e| TunnelError::Internal(format!("flush: {e}")))?;
    Ok(())
}

/// Status, headers, and any bytes read past the end of the head.
type ResponseHead = (u16, Vec<(String, String)>, Vec<u8>);

/// Why a response head could not be obtained.
struct HeadError {
    error: TunnelError,
    /// The connection failed before a single response byte arrived.
    /// On a reused keep-alive socket that almost always means the
    /// origin had already closed it.
    no_response: bool,
}

impl From<TunnelError> for HeadError {
    fn from(error: TunnelError) -> Self {
        Self {
            error,
            no_response: false,
        }
    }
}

impl From<HeadError> for TunnelError {
    fn from(e: HeadError) -> Self {
        e.error
    }
}

async fn read_http_response_head(
    tcp: &mut (impl tokio::io::AsyncRead + Unpin),
) -> Result<ResponseHead, HeadError> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];
    loop {
        let n = match tcp.read(&mut tmp).await {
            Ok(n) => n,
            Err(e) => {
                return Err(HeadError {
                    error: TunnelError::Internal(format!("tcp read head: {e}")),
                    no_response: buf.is_empty(),
                })
            }
        };
        if n == 0 {
            return Err(HeadError {
                error: TunnelError::Internal(
                    "local origin closed before sending response head".into(),
                ),
                no_response: buf.is_empty(),
            });
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.len() > MAX_HEADER_BYTES {
            return Err(TunnelError::Internal(format!(
                "response header exceeds {MAX_HEADER_BYTES} bytes"
            ))
            .into());
        }
        let mut headers = [httparse::EMPTY_HEADER; 64];
        let mut resp = httparse::Response::new(&mut headers);
        match resp
            .parse(&buf)
            .map_err(|e| TunnelError::Internal(format!("httparse: {e}")))?
        {
            httparse::Status::Complete(consumed) => {
                let status = resp
                    .code
                    .ok_or_else(|| TunnelError::Internal("response had no status code".into()))?;
                let pairs = resp
                    .headers
                    .iter()
                    .map(|h| {
                        let v = String::from_utf8_lossy(h.value).into_owned();
                        (h.name.to_string(), v)
                    })
                    .collect::<Vec<_>>();
                let leftover = buf.split_off(consumed);
                return Ok((status, pairs, leftover));
            }
            httparse::Status::Partial => {}
        }
    }
}

// ── TCP path ────────────────────────────────────────────────────────────────

async fn proxy_tcp<R, W>(
    local_port: u16,
    _request: &ConnectRequest,
    from_edge: &mut R,
    to_edge: &mut W,
    counters: &StreamCounters,
) -> Result<(), TunnelError>
where
    R: futures::io::AsyncRead + Unpin,
    W: futures::io::AsyncWrite + Unpin,
{
    let tcp = TcpStream::connect(("127.0.0.1", local_port))
        .await
        .map_err(|e| TunnelError::Internal(format!("tcp connect: {e}")))?;
    let (mut r, mut w) = tcp.into_split();
    stream::write_connect_response(to_edge, "", &[]).await?;
    let edge_to_local = pump_futures_to_tokio_counted(from_edge, &mut w, &counters.bytes_in);
    let local_to_edge = pump_tokio_to_futures_counted(&mut r, to_edge, &counters.bytes_out);
    let _ = futures::future::join(edge_to_local, local_to_edge).await;
    Ok(())
}

// ── Byte pumps ──────────────────────────────────────────────────────────────

async fn pump_futures_to_tokio_counted<R, W>(
    mut src: R,
    dst: &mut W,
    counter: &AtomicU64,
) -> Result<(), TunnelError>
where
    R: futures::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = src
            .read(&mut buf)
            .await
            .map_err(|e| TunnelError::Internal(format!("read: {e}")))?;
        if n == 0 {
            break;
        }
        dst.write_all(&buf[..n])
            .await
            .map_err(|e| TunnelError::Internal(format!("write: {e}")))?;
        counter.fetch_add(n as u64, Ordering::Relaxed);
    }
    Ok(())
}

async fn pump_tokio_to_futures_counted<R, W>(
    src: &mut R,
    dst: &mut W,
    counter: &AtomicU64,
) -> Result<(), TunnelError>
where
    R: tokio::io::AsyncRead + Unpin,
    W: futures::io::AsyncWrite + Unpin,
{
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = src
            .read(&mut buf)
            .await
            .map_err(|e| TunnelError::Internal(format!("read: {e}")))?;
        if n == 0 {
            break;
        }
        dst.write_all(&buf[..n])
            .await
            .map_err(|e| TunnelError::Internal(format!("write: {e}")))?;
        counter.fetch_add(n as u64, Ordering::Relaxed);
    }
    Ok(())
}

/// Forward exactly `n` bytes from futures-io source to tokio-io
/// dest. Fails if the source EOFs early.
async fn pump_n_futures_to_tokio<R, W>(
    src: &mut R,
    dst: &mut W,
    mut n: u64,
    counter: &AtomicU64,
) -> Result<(), TunnelError>
where
    R: futures::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut buf = [0u8; 16 * 1024];
    while n > 0 {
        let want = std::cmp::min(buf.len() as u64, n) as usize;
        let read = src
            .read(&mut buf[..want])
            .await
            .map_err(|e| TunnelError::Internal(format!("read: {e}")))?;
        if read == 0 {
            return Err(TunnelError::Internal(format!(
                "source EOF with {n} bytes still expected"
            )));
        }
        dst.write_all(&buf[..read])
            .await
            .map_err(|e| TunnelError::Internal(format!("write: {e}")))?;
        counter.fetch_add(read as u64, Ordering::Relaxed);
        n -= read as u64;
    }
    Ok(())
}

/// Forward exactly `n` bytes from tokio-io source to futures-io
/// dest. Same shape as the request-side helper.
async fn pump_n_tokio_to_futures<R, W>(
    src: &mut R,
    dst: &mut W,
    mut n: u64,
    counter: &AtomicU64,
) -> Result<(), TunnelError>
where
    R: tokio::io::AsyncRead + Unpin,
    W: futures::io::AsyncWrite + Unpin,
{
    let mut buf = [0u8; 16 * 1024];
    while n > 0 {
        let want = std::cmp::min(buf.len() as u64, n) as usize;
        let read = src
            .read(&mut buf[..want])
            .await
            .map_err(|e| TunnelError::Internal(format!("read: {e}")))?;
        if read == 0 {
            return Err(TunnelError::Internal(format!(
                "tcp EOF with {n} bytes still expected"
            )));
        }
        dst.write_all(&buf[..read])
            .await
            .map_err(|e| TunnelError::Internal(format!("write: {e}")))?;
        counter.fetch_add(read as u64, Ordering::Relaxed);
        n -= read as u64;
    }
    Ok(())
}

/// Decode a `Transfer-Encoding: chunked` body from the origin and
/// forward its payload to the edge. Stops after the terminating
/// zero-length chunk and its (discarded) trailer section, leaving the
/// source positioned at the end of the response.
async fn pump_chunked_tokio_to_futures<R, W>(
    src: &mut R,
    dst: &mut W,
    counter: &AtomicU64,
) -> Result<(), TunnelError>
where
    R: tokio::io::AsyncBufRead + Unpin,
    W: futures::io::AsyncWrite + Unpin,
{
    loop {
        let line = read_chunk_line(src).await?;
        // `<hex size>[;extension…]`
        let size = line.split(';').next().unwrap_or("").trim();
        let size = u64::from_str_radix(size, 16)
            .map_err(|_| TunnelError::Internal(format!("bad chunk size line: {line:?}")))?;
        if size == 0 {
            break;
        }
        pump_n_tokio_to_futures(src, dst, size, counter).await?;
        if !read_chunk_line(src).await?.is_empty() {
            return Err(TunnelError::Internal(
                "chunk data not followed by CRLF".into(),
            ));
        }
    }
    // Trailer section: zero or more header lines, then an empty line.
    while !read_chunk_line(src).await?.is_empty() {}
    Ok(())
}

/// Read one CRLF-terminated line of chunked framing, without the
/// line ending.
async fn read_chunk_line<R>(src: &mut R) -> Result<String, TunnelError>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    let mut line = Vec::new();
    src.take(MAX_CHUNK_LINE_BYTES)
        .read_until(b'\n', &mut line)
        .await
        .map_err(|e| TunnelError::Internal(format!("read chunk line: {e}")))?;
    if line.pop() != Some(b'\n') {
        return Err(TunnelError::Internal(
            "chunked body ended or overflowed inside a framing line".into(),
        ));
    }
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    String::from_utf8(line)
        .map_err(|_| TunnelError::Internal("chunk framing line is not UTF-8".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_path_strips_scheme() {
        assert_eq!(
            extract_path("https://abc.trycloudflare.com/path?q=1"),
            "/path?q=1"
        );
        assert_eq!(extract_path("https://abc.trycloudflare.com"), "/");
        assert_eq!(extract_path("/relative/x"), "/relative/x");
        assert_eq!(extract_path("/relative/x?q=1&b=2"), "/relative/x?q=1&b=2");
        assert_eq!(
            extract_path("https://abc.trycloudflare.com/path?q=a%20b#frag"),
            "/path?q=a%20b"
        );
        assert_eq!(
            extract_path("ws://abc.trycloudflare.com/socket"),
            "ws://abc.trycloudflare.com/socket"
        );
        assert_eq!(extract_path("not a url"), "/");
    }

    #[test]
    fn build_head_includes_method_host_path() {
        let req = ConnectRequest {
            dest: "https://abc.trycloudflare.com/foo".into(),
            conn_type: ConnectionType::Http,
            metadata: vec![
                (HTTP_METHOD_KEY.into(), "POST".into()),
                (HTTP_HOST_KEY.into(), "abc.trycloudflare.com".into()),
                (format!("{HTTP_HEADER_KEY}:User-Agent"), "x/1".into()),
                (format!("{HTTP_HEADER_KEY}:X-Stuff"), "yo".into()),
            ],
        };
        let head = build_request_head(&req, true);
        assert!(head.starts_with("POST /foo HTTP/1.1\r\n"));
        assert!(head.contains("Host: abc.trycloudflare.com\r\n"));
        assert!(head.contains("User-Agent: x/1\r\n"));
        assert!(head.contains("X-Stuff: yo\r\n"));
        assert!(head.contains("Connection: keep-alive\r\n"));
        assert!(head.ends_with("\r\n\r\n"));
    }

    #[test]
    fn poolable_request_default() {
        let req = ConnectRequest {
            dest: "https://x/".into(),
            conn_type: ConnectionType::Http,
            metadata: vec![
                (HTTP_METHOD_KEY.into(), "GET".into()),
                (HTTP_HOST_KEY.into(), "x".into()),
            ],
        };
        let s = analyse_request(&req);
        assert!(s.poolable());
        assert_eq!(s.content_length, None);
    }

    #[test]
    fn websocket_request_not_poolable() {
        let req = ConnectRequest {
            dest: "https://x/ws".into(),
            conn_type: ConnectionType::Websocket,
            metadata: vec![
                (HTTP_METHOD_KEY.into(), "GET".into()),
                (HTTP_HOST_KEY.into(), "x".into()),
                (format!("{HTTP_HEADER_KEY}:Upgrade"), "websocket".into()),
                (format!("{HTTP_HEADER_KEY}:Connection"), "Upgrade".into()),
            ],
        };
        let s = analyse_request(&req);
        assert!(s.is_upgrade);
        assert!(!s.poolable());
    }

    #[test]
    fn chunked_request_not_poolable() {
        let req = ConnectRequest {
            dest: "https://x/upload".into(),
            conn_type: ConnectionType::Http,
            metadata: vec![
                (HTTP_METHOD_KEY.into(), "POST".into()),
                (
                    format!("{HTTP_HEADER_KEY}:Transfer-Encoding"),
                    "chunked".into(),
                ),
            ],
        };
        let s = analyse_request(&req);
        assert!(s.is_chunked);
        assert!(!s.poolable());
    }

    #[test]
    fn response_with_content_length_is_poolable() {
        let hs = vec![("Content-Length".into(), "42".into())];
        let s = analyse_response(200, &hs);
        assert!(s.poolable());
        assert_eq!(s.content_length, Some(42));
    }

    #[test]
    fn response_101_never_poolable() {
        let hs = vec![("Upgrade".into(), "websocket".into())];
        let s = analyse_response(101, &hs);
        assert!(s.is_upgrade);
        assert!(!s.poolable());
    }

    // ── Regression tests ────────────────────────────────────────────────────
    //
    // Each `bug_*` test below pins down a defect the keep-alive path
    // used to have; the doc comments describe the old behaviour. They
    // drive `proxy_http` against a scripted TCP origin on 127.0.0.1,
    // with an in-memory buffer standing in for the edge.
    // Run just these with `cargo test --lib bug_`.

    use tokio::net::TcpListener;

    /// How long a single proxied request may take before we call it hung.
    /// Everything here is loopback, so a healthy run takes milliseconds.
    const HANG_DEADLINE: Duration = Duration::from_secs(2);

    /// Origin that answers every request head with the same canned
    /// `response`. With `close_after_response` it drops the socket after
    /// each answer (without having advertised `Connection: close`);
    /// otherwise it keeps the connection open for the next request, like
    /// any keep-alive HTTP/1.1 server.
    async fn spawn_origin(response: &'static [u8], close_after_response: bool) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut seen = Vec::new();
                    let mut tmp = [0u8; 1024];
                    loop {
                        // Wait for one complete request head.
                        while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                            match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => seen.extend_from_slice(&tmp[..n]),
                            }
                        }
                        seen.clear();
                        if sock.write_all(response).await.is_err() || close_after_response {
                            return;
                        }
                    }
                });
            }
        });
        port
    }

    fn bodiless_request(method: &str) -> ConnectRequest {
        ConnectRequest {
            dest: "https://abc.trycloudflare.com/probe".into(),
            conn_type: ConnectionType::Http,
            metadata: vec![
                (HTTP_METHOD_KEY.into(), method.into()),
                (HTTP_HOST_KEY.into(), "abc.trycloudflare.com".into()),
            ],
        }
    }

    /// What the proxy wrote towards the edge for one request.
    struct EdgeOutput {
        status: u16,
        /// Lower-cased names of the response headers sent to the edge.
        header_names: Vec<String>,
        body: Vec<u8>,
    }

    /// Proxy one bodiless request to the origin on `port`. `Err` carries a
    /// description of what went wrong (hang or proxy error) so each test
    /// can fail with a readable message.
    async fn proxy_once(pool: &Arc<Pool>, port: u16, method: &str) -> Result<EdgeOutput, String> {
        let mut out: Vec<u8> = Vec::new();
        let from_edge = futures::io::Cursor::new(Vec::<u8>::new());
        let outcome = tokio::time::timeout(
            HANG_DEADLINE,
            proxy_http(
                port,
                bodiless_request(method),
                from_edge,
                &mut out,
                StreamCounters::default(),
                pool.clone(),
            ),
        )
        .await;
        match outcome {
            Err(_) => Err(format!(
                "proxy_http did not finish within {HANG_DEADLINE:?}"
            )),
            Ok(Err(e)) => Err(format!("proxy_http failed: {e}")),
            Ok(Ok(())) => Ok(decode_edge_output(&out)),
        }
    }

    /// Split the bytes written to the edge into the `ConnectResponse`
    /// status and the body bytes that follow it.
    fn decode_edge_output(out: &[u8]) -> EdgeOutput {
        assert!(out.len() >= 8, "nothing was written to the edge");
        assert_eq!(&out[..6], &stream::DATA_STREAM_SIGNATURE);
        let mut rest = &out[8..];
        let msg = capnp::serialize::read_message(&mut rest, capnp::message::ReaderOptions::new())
            .expect("ConnectResponse capnp message");
        let root: crate::quic_metadata_protocol_capnp::connect_response::Reader =
            msg.get_root().expect("ConnectResponse root");
        let mut status = None;
        let mut header_names = Vec::new();
        for m in root.get_metadata().expect("metadata").iter() {
            let key = m.get_key().unwrap().to_string().unwrap();
            if key == HTTP_STATUS_KEY {
                status = m.get_val().unwrap().to_string().unwrap().parse().ok();
            } else if let Some(name) = key.strip_prefix(HTTP_HEADER_PREFIX) {
                header_names.push(name.to_ascii_lowercase());
            }
        }
        EdgeOutput {
            status: status.expect("HttpStatus metadata entry"),
            header_names,
            body: rest.to_vec(),
        }
    }

    /// A 204 has no body and no Content-Length. On a keep-alive origin
    /// the proxy must finish after the head; today it reads until the
    /// origin closes the socket, which a keep-alive origin does not do.
    #[tokio::test]
    async fn bug_keepalive_204_without_content_length_hangs() {
        let port = spawn_origin(b"HTTP/1.1 204 No Content\r\n\r\n", false).await;
        let pool = Arc::new(Pool::new(port));
        let out = proxy_once(&pool, port, "GET").await.expect("204 response");
        assert_eq!(out.status, 204);
        assert!(out.body.is_empty());
    }

    /// A HEAD response advertises the Content-Length of the body it is
    /// *not* sending. Today the proxy waits for those bytes forever.
    #[tokio::test]
    async fn bug_head_response_waits_for_a_body_that_never_comes() {
        let port = spawn_origin(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n", false).await;
        let pool = Arc::new(Pool::new(port));
        let out = proxy_once(&pool, port, "HEAD")
            .await
            .expect("HEAD response");
        assert_eq!(out.status, 200);
        assert!(out.body.is_empty());
    }

    /// A chunked response ends at its terminating zero-length chunk.
    /// Today the proxy ignores the framing and reads until the origin
    /// closes the socket, so a keep-alive origin stalls the stream.
    #[tokio::test]
    async fn bug_keepalive_chunked_response_hangs() {
        let port = spawn_origin(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
            false,
        )
        .await;
        let pool = Arc::new(Pool::new(port));
        let out = proxy_once(&pool, port, "GET")
            .await
            .expect("chunked response");
        assert_eq!(out.status, 200);
    }

    /// The edge should receive the decoded payload, as it does from
    /// cloudflared (whose Go HTTP client strips chunked framing before
    /// the body reaches the tunnel). Today the chunk-size lines and CRLFs
    /// are forwarded as if they were body bytes. The origin closes after
    /// answering here, so this test isolates the framing from the hang.
    ///
    /// NOTE: the expectation mirrors cloudflared; it has not been checked
    /// against the live edge.
    #[tokio::test]
    async fn bug_chunked_response_is_forwarded_with_chunk_framing() {
        let port = spawn_origin(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
            true,
        )
        .await;
        let pool = Arc::new(Pool::new(port));
        let out = proxy_once(&pool, port, "GET")
            .await
            .expect("chunked response");
        assert_eq!(String::from_utf8_lossy(&out.body), "hello");
    }

    /// An origin may close an idle keep-alive socket at any time. The
    /// next request that draws that dead socket from the pool should be
    /// served on a fresh connection; today it fails outright and nothing
    /// is written back to the edge.
    #[tokio::test]
    async fn bug_stale_pooled_socket_fails_the_next_request() {
        let port = spawn_origin(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", true).await;
        let pool = Arc::new(Pool::new(port));

        // First request succeeds and parks its socket in the pool; the
        // origin then closes its end.
        let first = proxy_once(&pool, port, "GET").await.expect("first request");
        assert_eq!(first.body, b"ok");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let second = proxy_once(&pool, port, "GET")
            .await
            .expect("second request, after the origin closed the pooled socket");
        assert_eq!(second.status, 200);
        assert_eq!(second.body, b"ok");
    }

    /// Chunk extensions and trailers are framing, not payload. The
    /// `Transfer-Encoding` header goes with them, and since the body
    /// ended on a message boundary the socket is kept for reuse.
    #[tokio::test]
    async fn chunked_response_is_decoded_and_its_socket_reused() {
        let port = spawn_origin(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n\
              3;ext=1\r\nfoo\r\nA\r\n0123456789\r\n0\r\nX-Trailer: 1\r\n\r\n",
            false,
        )
        .await;
        let pool = Arc::new(Pool::new(port));
        let out = proxy_once(&pool, port, "GET")
            .await
            .expect("chunked response");
        assert_eq!(String::from_utf8_lossy(&out.body), "foo0123456789");
        assert_eq!(out.header_names, ["content-type"]);
        assert!(pool.take_idle().await.is_some(), "socket was not pooled");
    }

    /// A response delimited by the origin closing the connection is
    /// forwarded whole, and its socket is not offered for reuse.
    #[tokio::test]
    async fn close_delimited_response_is_forwarded_and_not_pooled() {
        let port = spawn_origin(b"HTTP/1.1 200 OK\r\n\r\nuntil close", true).await;
        let pool = Arc::new(Pool::new(port));
        let out = proxy_once(&pool, port, "GET")
            .await
            .expect("close-delimited response");
        assert_eq!(out.body, b"until close");
        assert!(pool.take_idle().await.is_none(), "socket was pooled");
    }

    /// Listener whose connections are closed as soon as they are
    /// accepted, plus a client socket connected to it: a stand-in for
    /// a pooled socket the origin dropped after the liveness check.
    async fn dead_socket() -> TcpStream {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let _ = listener.accept().await;
            }
        });
        let tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        tcp
    }

    /// Drive `run_pooled` with a dead socket and a pool that points
    /// at a healthy origin.
    async fn run_pooled_on_dead_socket(reused: bool) -> Result<EdgeOutput, TunnelError> {
        let port = spawn_origin(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", false).await;
        let pool = Pool::new(port);
        let request = bodiless_request("GET");
        let mut out: Vec<u8> = Vec::new();
        run_pooled(
            analyse_request(&request),
            false,
            &build_request_head(&request, true),
            dead_socket().await,
            reused,
            futures::io::Cursor::new(Vec::<u8>::new()),
            &mut out,
            StreamCounters::default(),
            &pool,
            port,
        )
        .await?;
        Ok(decode_edge_output(&out))
    }

    /// The pool's liveness check cannot see a socket that dies after
    /// it was handed out. A bodiless request on such a socket is
    /// replayed once on a fresh connection.
    #[tokio::test]
    async fn dead_reused_socket_is_retried_on_a_fresh_connection() {
        let out = run_pooled_on_dead_socket(true).await.expect("retried");
        assert_eq!(out.status, 200);
        assert_eq!(out.body, b"ok");
    }

    /// A connection we just opened that dies is a real origin failure,
    /// not a stale keep-alive socket, so it is reported, not retried.
    #[tokio::test]
    async fn dead_fresh_socket_is_not_retried() {
        assert!(run_pooled_on_dead_socket(false).await.is_err());
    }

    /// After a 101 the connection is an opaque tunnel: bytes flow both
    /// ways untouched until the peers close.
    #[tokio::test]
    async fn websocket_upgrade_tunnels_bytes_both_ways() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut seen = Vec::new();
            let mut tmp = [0u8; 1024];
            let head_end = loop {
                if let Some(at) = seen.windows(4).position(|w| w == b"\r\n\r\n") {
                    break at + 4;
                }
                let n = sock.read(&mut tmp).await.unwrap();
                seen.extend_from_slice(&tmp[..n]);
            };
            let head = String::from_utf8_lossy(&seen[..head_end]).to_ascii_lowercase();
            assert!(head.contains("upgrade: websocket"), "no upgrade header");
            sock.write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n",
            )
            .await
            .unwrap();
            // Echo the client's 4-byte message, which may have arrived
            // in the same read as the request head.
            while seen.len() < head_end + 4 {
                let n = sock.read(&mut tmp).await.unwrap();
                assert_ne!(n, 0, "client closed before sending its message");
                seen.extend_from_slice(&tmp[..n]);
            }
            sock.write_all(b"got ").await.unwrap();
            sock.write_all(&seen[head_end..head_end + 4]).await.unwrap();
        });

        let request = ConnectRequest {
            dest: "https://abc.trycloudflare.com/ws".into(),
            conn_type: ConnectionType::Websocket,
            metadata: vec![
                (HTTP_METHOD_KEY.into(), "GET".into()),
                (HTTP_HOST_KEY.into(), "abc.trycloudflare.com".into()),
            ],
        };
        let mut out: Vec<u8> = Vec::new();
        tokio::time::timeout(
            HANG_DEADLINE,
            proxy_http(
                port,
                request,
                futures::io::Cursor::new(b"ping".to_vec()),
                &mut out,
                StreamCounters::default(),
                Arc::new(Pool::new(port)),
            ),
        )
        .await
        .expect("tunnel finished")
        .expect("tunnel ok");
        let out = decode_edge_output(&out);
        assert_eq!(out.status, 101);
        assert_eq!(out.body, b"got ping");
    }
}
