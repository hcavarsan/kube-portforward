use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool,
    Ordering,
};
use std::task::{
    Context,
    Poll,
};

use bytes::{
    Buf,
    Bytes,
    BytesMut,
};
use tokio::io::{
    AsyncBufRead,
    AsyncRead,
    AsyncWrite,
    ReadBuf,
};
use tokio::sync::mpsc;
use tokio_util::sync::PollSender;

use crate::mux::{
    MuxCommand,
    MuxHandle,
    SendWindow,
    StreamRegistration,
};

/// Bidirectional SPDY/3.1 stream pair: a writable "data" stream plus an
/// "error" stream half-closed at open time. The shape suits any peer that
/// uses paired streams (Kubernetes port-forward is one such peer; the
/// multiplexer treats the headers as opaque).
///
/// Streams are **lazily opened on the wire**: `MuxHandle::open_stream_pair`
/// reserves a session slot and creates the per-stream channels, but no
/// SPDY `SYN_STREAM` frame is sent until the consumer reads, writes, or
/// shuts down the stream. This avoids the idle-upstream-close race for
/// peers that dial an upstream connection eagerly on `SYN_STREAM` while
/// preserving the pre-opened spare-stream throughput optimization.
///
/// Implements `AsyncRead + AsyncWrite` on the data half. The error half is
/// available via `split()`. Without a split, a read that reaches the data
/// half's EOF waits for the error half to close and fails with the peer's
/// error message when it sent one.
pub struct Stream {
    state: StreamState,
}

enum StreamState {
    /// Pair reserved, channels created, but no SPDY stream IDs allocated
    /// and no `SYN_STREAM` on the wire yet. Transitions to `Opened` on the
    /// first non-empty write, real read, or write-half shutdown.
    Unopened {
        error_headers: Vec<(String, String)>,
        data_headers: Vec<(String, String)>,
        mux: MuxHandle,
        data_rx: mpsc::Receiver<Bytes>,
        error_rx: mpsc::Receiver<Bytes>,
        /// Sender handed to the data worker at realize time. `Option` so it
        /// can be moved out without re-creating the channel.
        pending_data_tx: Option<mpsc::Sender<Bytes>>,
        pending_error_tx: Option<mpsc::Sender<Bytes>>,
        max_frame_size: u32,
        read_buf: Option<Bytes>,
        read_eof: bool,
        /// Guard that releases `active_pairs` on drop. Always present in
        /// the Unopened state.
        release_guard: Option<PairReleaseGuard>,
    },
    Opened {
        data_id: u32,
        data_rx: mpsc::Receiver<Bytes>,
        error_rx: mpsc::Receiver<Bytes>,
        write_tx: PollSender<MuxCommand>,
        send_window: Arc<SendWindow>,
        error_send_window: Arc<SendWindow>,
        max_frame_size: u32,
        read_buf: Option<Bytes>,
        read_eof: bool,
        /// Bytes received on the error stream, reported once the data half
        /// reaches EOF.
        error_msg: Vec<u8>,
        graceful_shutdown: Arc<AtomicBool>,
        guard: StreamGuard,
    },
    /// Terminal state used while moving out of `Unopened` during realize.
    /// Shouldn't be seen by a user.
    Transitioning,
}

/// Guards the session's `active_pairs` counter for unopened streams.
/// Once the stream realizes, the counter is owned by `StreamGuard` instead
/// and this guard is disarmed so drop becomes a no-op.
struct PairReleaseGuard {
    mux: MuxHandle,
    armed: bool,
}

impl PairReleaseGuard {
    const fn new(mux: MuxHandle) -> Self {
        Self { mux, armed: true }
    }

    /// Disarm without releasing. Use when ownership of the pair counter
    /// transfers to a `StreamGuard`.
    const fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PairReleaseGuard {
    fn drop(&mut self) {
        if self.armed {
            self.mux.release_pair();
        }
    }
}

/// Open-stream guard owning the IDs, drop permits, and graceful-shutdown
/// flag. Replaces the previous `StreamGuard` and carries the same RST /
/// worker-close contract.
struct StreamGuard {
    data_id: u32,
    error_id: u32,
    mux: MuxHandle,
    ctrl_permit_error: Option<mpsc::OwnedPermit<MuxCommand>>,
    ctrl_permit_data: Option<mpsc::OwnedPermit<MuxCommand>>,
    close_reg_permit_error: Option<mpsc::OwnedPermit<StreamRegistration>>,
    close_reg_permit_data: Option<mpsc::OwnedPermit<StreamRegistration>>,
    /// Set to true when `poll_shutdown()` sends DATA+FIN (graceful half-close).
    /// When true, `Drop` skips RST_STREAM for the data stream. The peer
    /// already knows we're done writing and will close its end naturally.
    /// This mirrors TCP semantics: shutdown(SHUT_WR) + close() sends FIN,
    /// not RST.
    graceful_shutdown: Arc<AtomicBool>,
}

/// RST_STREAM status code for CANCEL.
const RST_STATUS_CANCEL: u32 = 5;

impl Drop for StreamGuard {
    fn drop(&mut self) {
        // guaranteed path: use pre-reserved permits for infallible delivery.
        // OwnedPermit::send() is synchronous, so no async is needed in Drop.
        let graceful = self.graceful_shutdown.load(Ordering::Acquire);

        // the error stream is already half-closed at open time: the
        // `OpenStreamPair` writer command emitted an empty
        // DATA+FIN on `error_id` right after the two SYN_STREAM frames
        // (matching kubectl's `errorStream.Close()` behavior). Sending
        // RST_STREAM here would be wrong — we never use the error stream
        // for writes after open, and the peer interprets RST_STREAM as
        // an abnormal termination. Drop the permit unused.
        //
        // data stream: skip RST if poll_shutdown() already sent DATA+FIN
        // (graceful half-close).
        let _ = self.ctrl_permit_error.take();
        if !graceful && let Some(permit) = self.ctrl_permit_data.take() {
            permit.send(MuxCommand::CloseStream {
                stream_id: self.data_id,
                status: RST_STATUS_CANCEL,
            });
        }

        // 2. notify workers via close-reg channels (stream entry cleanup and
        //    send-window poisoning).
        if let Some(permit) = self.close_reg_permit_error.take() {
            permit.send(StreamRegistration::Close {
                stream_id: self.error_id,
            });
        }
        if let Some(permit) = self.close_reg_permit_data.take() {
            permit.send(StreamRegistration::Close {
                stream_id: self.data_id,
            });
        }

        // 3. release the session slot.
        self.mux.release_pair();
    }
}

/// Runtime handles needed to construct a lazily-opened SPDY stream.
pub(crate) struct UnopenedStreamParts {
    pub error_headers: Vec<(String, String)>,
    pub data_headers: Vec<(String, String)>,
    pub mux: MuxHandle,
    pub data_rx: mpsc::Receiver<Bytes>,
    pub error_rx: mpsc::Receiver<Bytes>,
    pub pending_data_tx: mpsc::Sender<Bytes>,
    pub pending_error_tx: mpsc::Sender<Bytes>,
    pub max_frame_size: u32,
}

/// Result of a successful realize call: the wire-visible bits a stream
/// needs to switch into `Opened` state.
pub(crate) struct OpenedStreamParts {
    pub data_id: u32,
    pub error_id: u32,
    pub send_window: Arc<SendWindow>,
    /// Error stream's window; only its `read_fin` flag is read, to tell a
    /// FIN on the error stream from a reset or a dead transport.
    pub error_send_window: Arc<SendWindow>,
    pub ctrl_permit_error: mpsc::OwnedPermit<MuxCommand>,
    pub ctrl_permit_data: mpsc::OwnedPermit<MuxCommand>,
    pub close_reg_permit_error: mpsc::OwnedPermit<StreamRegistration>,
    pub close_reg_permit_data: mpsc::OwnedPermit<StreamRegistration>,
}

impl Stream {
    pub(crate) fn new_unopened(parts: UnopenedStreamParts) -> Self {
        let UnopenedStreamParts {
            error_headers,
            data_headers,
            mux,
            data_rx,
            error_rx,
            pending_data_tx,
            pending_error_tx,
            max_frame_size,
        } = parts;
        let release_guard = PairReleaseGuard::new(mux.clone());
        Self {
            state: StreamState::Unopened {
                error_headers,
                data_headers,
                mux,
                data_rx,
                error_rx,
                pending_data_tx: Some(pending_data_tx),
                pending_error_tx: Some(pending_error_tx),
                max_frame_size,
                read_buf: None,
                read_eof: false,
                release_guard: Some(release_guard),
            },
        }
    }

    /// Returns true if this stream's read side is closed or its
    /// unopened pair belongs to a closed mux.
    pub fn is_read_closed(&self) -> bool {
        match &self.state {
            StreamState::Unopened {
                read_eof,
                data_rx,
                mux,
                ..
            } => *read_eof || data_rx.is_closed() || mux.is_closed(),
            StreamState::Opened {
                read_eof, data_rx, ..
            } => *read_eof || data_rx.is_closed(),
            StreamState::Transitioning => false,
        }
    }

    /// Split into data half (AsyncRead + AsyncWrite) and error half
    /// (AsyncRead).
    ///
    /// Splitting an unopened stream is supported: both halves share the
    /// same underlying open state, and whichever side reads or writes
    /// first drives the (synchronous) realize call.
    pub fn split(self) -> (DataStream, ErrorStream) {
        match self.state {
            StreamState::Unopened {
                error_headers,
                data_headers,
                mux,
                data_rx,
                error_rx,
                pending_data_tx,
                pending_error_tx,
                max_frame_size,
                read_buf,
                read_eof,
                release_guard,
                ..
            } => {
                let shared = Arc::new(parking_lot::Mutex::new(SharedSplitState::Unopened(
                    UnopenedShared {
                        error_headers,
                        data_headers,
                        mux,
                        pending_data_tx,
                        pending_error_tx,
                        release_guard,
                    },
                )));
                (
                    DataStream {
                        data_rx,
                        max_frame_size,
                        read_buf,
                        read_eof,
                        shared: Arc::clone(&shared),
                    },
                    ErrorStream {
                        error_rx,
                        error_buf: None,
                        error_eof: false,
                        shared,
                    },
                )
            }
            StreamState::Opened {
                data_id,
                data_rx,
                error_rx,
                write_tx,
                send_window,
                error_send_window,
                max_frame_size,
                read_buf,
                read_eof,
                error_msg,
                graceful_shutdown,
                guard,
            } => {
                let opened = OpenedShared {
                    data_id,
                    write_tx,
                    send_window,
                    error_send_window,
                    graceful_shutdown,
                    guard,
                };
                let shared = Arc::new(parking_lot::Mutex::new(SharedSplitState::Opened(opened)));
                (
                    DataStream {
                        data_rx,
                        max_frame_size,
                        read_buf,
                        read_eof,
                        shared: Arc::clone(&shared),
                    },
                    ErrorStream {
                        error_rx,
                        error_buf: (!error_msg.is_empty()).then(|| Bytes::from(error_msg)),
                        error_eof: false,
                        shared,
                    },
                )
            }
            StreamState::Transitioning => {
                unreachable!("split() called on transitioning stream")
            }
        }
    }
}

impl Unpin for Stream {}

/// Shared `poll_read` logic for channel-backed streams.
///
/// `peer_fin` tells a closed channel that followed a FIN (clean EOF) from one
/// that did not (`BrokenPipe`).
fn poll_read_channel(
    rx: &mut mpsc::Receiver<Bytes>, read_buf: &mut Option<Bytes>, read_eof: &mut bool,
    peer_fin: impl FnOnce() -> bool, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>,
) -> Poll<io::Result<()>> {
    if *read_eof {
        return Poll::Ready(Ok(()));
    }

    // drain buffered data first
    if let Some(ref mut remaining) = *read_buf {
        let to_copy = remaining.len().min(buf.remaining());
        buf.put_slice(&remaining[..to_copy]);
        if to_copy >= remaining.len() {
            *read_buf = None;
        } else {
            *remaining = remaining.slice(to_copy..);
        }
        return Poll::Ready(Ok(()));
    }

    // poll channel for more data
    match rx.poll_recv(cx) {
        Poll::Ready(Some(data)) => {
            let to_copy = data.len().min(buf.remaining());
            buf.put_slice(&data[..to_copy]);
            if to_copy < data.len() {
                *read_buf = Some(data.slice(to_copy..));
            }
            Poll::Ready(Ok(()))
        }
        Poll::Ready(None) => {
            if !peer_fin() {
                return Poll::Ready(Err(closed_without_fin()));
            }
            *read_eof = true;
            Poll::Ready(Ok(()))
        }
        Poll::Pending => Poll::Pending,
    }
}

/// Drain the error stream of an unsplit `Stream` once its data half hit
/// EOF. Waits for the error stream to close, then returns the peer's error
/// message (kubelet: "error forwarding port ...") if it sent one, so a failed
/// forward is not read as an empty response.
fn poll_error_after_eof(
    error_rx: &mut mpsc::Receiver<Bytes>, error_msg: &mut Vec<u8>, cx: &mut Context<'_>,
) -> Poll<io::Result<()>> {
    loop {
        match error_rx.poll_recv(cx) {
            Poll::Ready(Some(b)) => error_msg.extend_from_slice(&b),
            Poll::Ready(None) if error_msg.is_empty() => return Poll::Ready(Ok(())),
            Poll::Ready(None) => {
                let msg = String::from_utf8_lossy(&std::mem::take(error_msg)).into_owned();
                return Poll::Ready(Err(io::Error::other(msg)));
            }
            Poll::Pending => return Poll::Pending,
        }
    }
}

/// Shared `consume` logic for `AsyncBufRead`.
fn consume_channel_buf(read_buf: &mut Option<Bytes>, amt: usize) {
    if let Some(ref mut bytes) = *read_buf {
        let consumed = amt.min(bytes.len());
        bytes.advance(consumed);
        if bytes.is_empty() {
            *read_buf = None;
        }
    }
}

/// Shared `poll_fill_buf` logic for channel-backed streams.
///
/// `peer_fin` tells a closed channel that followed a FIN (clean EOF) from one
/// that did not (`BrokenPipe`).
fn poll_fill_buf_channel<'a>(
    rx: &'a mut mpsc::Receiver<Bytes>, read_buf: &'a mut Option<Bytes>, read_eof: &'a mut bool,
    peer_fin: impl FnOnce() -> bool, cx: &mut Context<'_>,
) -> Poll<io::Result<&'a [u8]>> {
    loop {
        if read_buf.as_ref().is_some_and(|b| !b.is_empty()) {
            return Poll::Ready(Ok(read_buf.as_deref().unwrap()));
        }
        if read_buf.is_some() {
            *read_buf = None;
        }
        if *read_eof {
            return Poll::Ready(Ok(&[]));
        }
        match rx.poll_recv(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(None) => {
                if !peer_fin() {
                    return Poll::Ready(Err(closed_without_fin()));
                }
                *read_eof = true;
                return Poll::Ready(Ok(&[]));
            }
            Poll::Ready(Some(b)) => {
                *read_buf = Some(b);
            }
        }
    }
}

/// Send DATA+FIN on a fully opened stream and mark the guard graceful so
/// `Drop` skips RST_STREAM for the data half.
fn poll_shutdown_opened(
    graceful_shutdown: &AtomicBool, write_tx: &mut PollSender<MuxCommand>, data_id: u32,
    cx: &mut Context<'_>,
) -> Poll<io::Result<()>> {
    if graceful_shutdown.load(Ordering::Acquire) {
        return Poll::Ready(Ok(()));
    }
    match write_tx.poll_reserve(cx) {
        Poll::Pending => return Poll::Pending,
        Poll::Ready(Err(_)) => return Poll::Ready(Err(broken_pipe())),
        Poll::Ready(Ok(())) => {}
    }
    if write_tx
        .send_item(MuxCommand::SendData {
            stream_id: data_id,
            payload: Bytes::new(),
            fin: true,
        })
        .is_err()
    {
        return Poll::Ready(Err(broken_pipe()));
    }
    graceful_shutdown.store(true, Ordering::Release);
    Poll::Ready(Ok(()))
}

fn broken_pipe() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "mux closed")
}

/// The stream's channel closed without a FIN: the peer reset it, or the mux
/// died. Reporting it as EOF would make a cut response look complete.
fn closed_without_fin() -> io::Error {
    io::Error::new(
        io::ErrorKind::BrokenPipe,
        "stream closed without FIN (reset or transport closed)",
    )
}

/// Build a complete SPDY DATA frame in a single allocation and send it as a
/// pre-encoded raw frame, enforcing per-stream send window flow control.
///
/// Session-level send window isn't enforced on purpose. The peer (kubelet
/// apiserver) never sends session-level WINDOW_UPDATE with stream_id=0, so
/// enforcing it would deadlock once the initial window drains. Per-stream
/// windows still provide proper backpressure.
///
/// Clamps write size to max_frame_size - 8 (the 8-byte SPDY DATA header).
///
/// Ordering invariant (prevents window leak on Pending):
///   1. `poll_reserve` cmd_tx permit (may return Pending; no side effects)
///   2. Read send window, compute n = min(buf.len(), stream_window,
///      max_payload)
///   3. If n == 0: register waker, return Pending
///   4. `stream_window.consume(n)`: debit committed
///   5. `send_item(frame)`: infallible after successful reserve
///   6. return Ready(Ok(n))
fn poll_write_via_sender(
    write_tx: &mut PollSender<MuxCommand>, stream_id: u32, send_window: &SendWindow,
    max_frame_size: u32, cx: &mut Context<'_>, buf: &[u8],
) -> Poll<io::Result<usize>> {
    // early check: stream was closed (window poisoned by reader)
    if send_window.is_closed() {
        return Poll::Ready(Err(broken_pipe()));
    }

    // acquire cmd_tx permit. No side effects on Pending.
    match write_tx.poll_reserve(cx) {
        Poll::Ready(Ok(())) => {}
        Poll::Ready(Err(_)) => return Poll::Ready(Err(broken_pipe())),
        Poll::Pending => return Poll::Pending,
    }

    // maximum DATA payload is max_frame_size - 8 (8-byte SPDY DATA header).
    let max_payload = (max_frame_size as usize).saturating_sub(8);
    let max_payload = if max_payload == 0 {
        buf.len()
    } else {
        max_payload
    };

    // compute write size, clamped to per-stream window AND max_frame_size.
    let stream_avail = send_window.available().max(0) as usize;
    let mut n = buf.len().min(stream_avail).min(max_payload);

    if n == 0 {
        // per-stream window exhausted. Register waker.
        send_window.register_waker(cx.waker());

        // re-check for poisoning
        if send_window.is_closed() {
            return Poll::Ready(Err(broken_pipe()));
        }
        // re-check window after registering waker (lost wake guard)
        let stream_avail = send_window.available().max(0) as usize;
        n = buf.len().min(stream_avail).min(max_payload);
        if n == 0 {
            return Poll::Pending;
        }
    }

    // debit per-stream window via CAS.
    if !send_window.consume(n) {
        return Poll::Ready(Err(broken_pipe()));
    }

    // build DATA frame and send via the reserved permit.
    let write_buf = &buf[..n];
    let mut frame = BytesMut::with_capacity(8 + n);
    frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
    let flags_len = (n as u32) & 0x00FF_FFFF;
    frame.extend_from_slice(&flags_len.to_be_bytes());
    frame.extend_from_slice(write_buf);

    let cmd = MuxCommand::SendRawFrame {
        frame: frame.freeze(),
    };
    match write_tx.send_item(cmd) {
        Ok(()) => Poll::Ready(Ok(n)),
        Err(_) => Poll::Ready(Err(broken_pipe())),
    }
}

/// Realize a stream pair's open on the wire if it hasn't happened yet.
/// `MuxHandle::realize_stream_pair` synchronizes purely through a
/// `parking_lot::Mutex` with no `.await` in its critical section, so this
/// always completes within a single call — there is no in-flight future to
/// store, poll again, or wake waiters for.
fn ensure_realized(
    mux: &MuxHandle, error_headers: &mut Vec<(String, String)>,
    data_headers: &mut Vec<(String, String)>, pending_data_tx: &mut Option<mpsc::Sender<Bytes>>,
    pending_error_tx: &mut Option<mpsc::Sender<Bytes>>,
) -> io::Result<OpenedStreamParts> {
    // if pending senders have already been consumed by a previous failed
    // open try, the stream is permanently broken: nothing left to
    // register with the workers.
    let (Some(data_tx), Some(error_tx)) = (pending_data_tx.take(), pending_error_tx.take()) else {
        return Err(broken_pipe());
    };
    mux.realize_stream_pair(
        std::mem::take(error_headers),
        std::mem::take(data_headers),
        data_tx,
        error_tx,
    )
    .map_err(|_| broken_pipe())
}

fn finish_unopened_stream(this: &mut Stream, parts: OpenedStreamParts) {
    let old = std::mem::replace(&mut this.state, StreamState::Transitioning);
    let StreamState::Unopened {
        mux,
        data_rx,
        error_rx,
        max_frame_size,
        read_buf,
        read_eof,
        mut release_guard,
        ..
    } = old
    else {
        unreachable!()
    };
    if let Some(g) = release_guard.as_mut() {
        g.disarm();
    }
    let graceful_shutdown = Arc::new(AtomicBool::new(false));
    let guard = StreamGuard {
        data_id: parts.data_id,
        error_id: parts.error_id,
        mux: mux.clone(),
        ctrl_permit_error: Some(parts.ctrl_permit_error),
        ctrl_permit_data: Some(parts.ctrl_permit_data),
        close_reg_permit_error: Some(parts.close_reg_permit_error),
        close_reg_permit_data: Some(parts.close_reg_permit_data),
        graceful_shutdown: Arc::clone(&graceful_shutdown),
    };
    let write_tx = PollSender::new(mux.cmd_sender());
    this.state = StreamState::Opened {
        data_id: parts.data_id,
        data_rx,
        error_rx,
        write_tx,
        send_window: parts.send_window,
        error_send_window: parts.error_send_window,
        max_frame_size,
        read_buf,
        read_eof,
        error_msg: Vec::new(),
        graceful_shutdown,
        guard,
    };
    drop(release_guard);
}

fn ensure_open(this: &mut Stream) -> io::Result<()> {
    let parts = match &mut this.state {
        StreamState::Unopened {
            error_headers,
            data_headers,
            mux,
            pending_data_tx,
            pending_error_tx,
            ..
        } => ensure_realized(
            mux,
            error_headers,
            data_headers,
            pending_data_tx,
            pending_error_tx,
        )?,
        _ => return Ok(()),
    };
    finish_unopened_stream(this, parts);
    Ok(())
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if let Err(e) = ensure_open(this) {
            return Poll::Ready(Err(e));
        }
        match &mut this.state {
            StreamState::Opened {
                data_rx,
                error_rx,
                read_buf,
                read_eof,
                error_msg,
                send_window,
                ..
            } => {
                let filled = buf.filled().len();
                let res = poll_read_channel(
                    data_rx,
                    read_buf,
                    read_eof,
                    || send_window.read_fin(),
                    cx,
                    buf,
                );
                if matches!(res, Poll::Ready(Ok(()))) && *read_eof && buf.filled().len() == filled {
                    return poll_error_after_eof(error_rx, error_msg, cx);
                }
                res
            }
            StreamState::Unopened { .. } | StreamState::Transitioning => unreachable!(),
        }
    }
}

impl AsyncBufRead for Stream {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let this = self.get_mut();
        if let Err(e) = ensure_open(this) {
            return Poll::Ready(Err(e));
        }
        match &mut this.state {
            StreamState::Opened {
                data_rx,
                error_rx,
                read_buf,
                read_eof,
                error_msg,
                send_window,
                ..
            } => {
                match poll_fill_buf_channel(
                    data_rx,
                    read_buf,
                    read_eof,
                    || send_window.read_fin(),
                    cx,
                ) {
                    Poll::Ready(Ok([])) => {}
                    other => return other,
                }
                poll_error_after_eof(error_rx, error_msg, cx).map_ok(|()| &[][..])
            }
            StreamState::Unopened { .. } | StreamState::Transitioning => unreachable!(),
        }
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        let this = self.get_mut();
        match &mut this.state {
            StreamState::Unopened { read_buf, .. } => consume_channel_buf(read_buf, amt),
            StreamState::Opened { read_buf, .. } => consume_channel_buf(read_buf, amt),
            StreamState::Transitioning => unreachable!(),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();

        // empty writes are a no-op; never trigger lazy open.
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }

        if let Err(e) = ensure_open(this) {
            return Poll::Ready(Err(e));
        }

        match &mut this.state {
            StreamState::Opened {
                data_id,
                write_tx,
                send_window,
                max_frame_size,
                graceful_shutdown,
                ..
            } => {
                if graceful_shutdown.load(Ordering::Acquire) {
                    return Poll::Ready(Err(broken_pipe()));
                }
                poll_write_via_sender(write_tx, *data_id, send_window, *max_frame_size, cx, buf)
            }
            StreamState::Unopened { .. } => unreachable!("handled above"),
            StreamState::Transitioning => unreachable!(),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Err(e) = ensure_open(this) {
            return Poll::Ready(Err(e));
        }
        match &mut this.state {
            StreamState::Opened {
                graceful_shutdown,
                write_tx,
                data_id,
                ..
            } => poll_shutdown_opened(graceful_shutdown, write_tx, *data_id, cx),
            StreamState::Unopened { .. } => unreachable!("handled above"),
            StreamState::Transitioning => unreachable!(),
        }
    }
}

/// State shared between `DataStream` and `ErrorStream` after `split()`.
/// The data half drives lazy open; the error half participates via a single
/// guard reference once the stream is realized.
enum SharedSplitState {
    Unopened(UnopenedShared),
    Opened(OpenedShared),
    /// Used while transferring fields out during the Unopened -> Opened
    /// transition. Shouldn't be seen by user code because the
    /// transition is performed under the parking_lot guard.
    Transitioning,
}

struct UnopenedShared {
    error_headers: Vec<(String, String)>,
    data_headers: Vec<(String, String)>,
    mux: MuxHandle,
    pending_data_tx: Option<mpsc::Sender<Bytes>>,
    pending_error_tx: Option<mpsc::Sender<Bytes>>,
    release_guard: Option<PairReleaseGuard>,
}

struct OpenedShared {
    data_id: u32,
    write_tx: PollSender<MuxCommand>,
    send_window: Arc<SendWindow>,
    error_send_window: Arc<SendWindow>,
    graceful_shutdown: Arc<AtomicBool>,
    /// Kept alive for its `Drop` impl, which sends RST_STREAM (or skips on
    /// graceful shutdown) and notifies the workers. Never read directly.
    #[allow(dead_code)]
    guard: StreamGuard,
}

fn finish_shared_open(guard: &mut SharedSplitState, parts: OpenedStreamParts) {
    let old = std::mem::replace(guard, SharedSplitState::Transitioning);
    let SharedSplitState::Unopened(mut u) = old else {
        unreachable!()
    };
    if let Some(g) = u.release_guard.as_mut() {
        g.disarm();
    }
    let graceful_shutdown = Arc::new(AtomicBool::new(false));
    let stream_guard = StreamGuard {
        data_id: parts.data_id,
        error_id: parts.error_id,
        mux: u.mux.clone(),
        ctrl_permit_error: Some(parts.ctrl_permit_error),
        ctrl_permit_data: Some(parts.ctrl_permit_data),
        close_reg_permit_error: Some(parts.close_reg_permit_error),
        close_reg_permit_data: Some(parts.close_reg_permit_data),
        graceful_shutdown: Arc::clone(&graceful_shutdown),
    };
    let write_tx = PollSender::new(u.mux.cmd_sender());
    *guard = SharedSplitState::Opened(OpenedShared {
        data_id: parts.data_id,
        write_tx,
        send_window: parts.send_window,
        error_send_window: parts.error_send_window,
        graceful_shutdown,
        guard: stream_guard,
    });
    drop(u.release_guard);
}

fn ensure_shared_open(shared: &parking_lot::Mutex<SharedSplitState>) -> io::Result<()> {
    let mut guard = shared.lock();
    let parts = match &mut *guard {
        SharedSplitState::Unopened(u) => ensure_realized(
            &u.mux,
            &mut u.error_headers,
            &mut u.data_headers,
            &mut u.pending_data_tx,
            &mut u.pending_error_tx,
        )?,
        _ => return Ok(()),
    };
    finish_shared_open(&mut guard, parts);
    Ok(())
}

/// Whether the peer half-closed the data stream with FIN. Only meaningful
/// once the stream is opened, which every read guarantees before polling.
fn shared_peer_fin(shared: &parking_lot::Mutex<SharedSplitState>) -> bool {
    match &*shared.lock() {
        SharedSplitState::Opened(o) => o.send_window.read_fin(),
        SharedSplitState::Unopened(_) | SharedSplitState::Transitioning => unreachable!(),
    }
}

/// Whether the peer half-closed the error stream with FIN.
fn shared_error_fin(shared: &parking_lot::Mutex<SharedSplitState>) -> bool {
    match &*shared.lock() {
        SharedSplitState::Opened(o) => o.error_send_window.read_fin(),
        SharedSplitState::Unopened(_) | SharedSplitState::Transitioning => unreachable!(),
    }
}

/// Data half of a split SPDY stream: AsyncRead (from pod) + AsyncWrite (to
/// pod). Lazy open fires on the first real read, non-empty write, or
/// shutdown through this half.
pub struct DataStream {
    data_rx: mpsc::Receiver<Bytes>,
    max_frame_size: u32,
    read_buf: Option<Bytes>,
    read_eof: bool,
    shared: Arc<parking_lot::Mutex<SharedSplitState>>,
}

impl Unpin for DataStream {}

impl AsyncRead for DataStream {
    fn poll_read(
        self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if let Err(e) = ensure_shared_open(&this.shared) {
            return Poll::Ready(Err(e));
        }
        poll_read_channel(
            &mut this.data_rx,
            &mut this.read_buf,
            &mut this.read_eof,
            || shared_peer_fin(&this.shared),
            cx,
            buf,
        )
    }
}

impl AsyncBufRead for DataStream {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let this = self.get_mut();
        if let Err(e) = ensure_shared_open(&this.shared) {
            return Poll::Ready(Err(e));
        }
        poll_fill_buf_channel(
            &mut this.data_rx,
            &mut this.read_buf,
            &mut this.read_eof,
            || shared_peer_fin(&this.shared),
            cx,
        )
    }

    fn consume(self: Pin<&mut Self>, amt: usize) {
        consume_channel_buf(&mut self.get_mut().read_buf, amt);
    }
}

impl AsyncWrite for DataStream {
    fn poll_write(
        self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if let Err(e) = ensure_shared_open(&this.shared) {
            return Poll::Ready(Err(e));
        }
        let mut guard = this.shared.lock();
        match &mut *guard {
            SharedSplitState::Opened(o) => {
                if o.graceful_shutdown.load(Ordering::Acquire) {
                    return Poll::Ready(Err(broken_pipe()));
                }
                poll_write_via_sender(
                    &mut o.write_tx,
                    o.data_id,
                    &o.send_window,
                    this.max_frame_size,
                    cx,
                    buf,
                )
            }
            SharedSplitState::Unopened(_) => unreachable!("handled above"),
            SharedSplitState::Transitioning => unreachable!(),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Err(e) = ensure_shared_open(&this.shared) {
            return Poll::Ready(Err(e));
        }
        let mut guard = this.shared.lock();
        match &mut *guard {
            SharedSplitState::Opened(o) => {
                poll_shutdown_opened(&o.graceful_shutdown, &mut o.write_tx, o.data_id, cx)
            }
            SharedSplitState::Unopened(_) => unreachable!("handled above"),
            SharedSplitState::Transitioning => unreachable!(),
        }
    }
}

/// Error half of a split SPDY stream: AsyncRead only (pod error messages).
/// A read through this half can also trigger the shared lazy open.
pub struct ErrorStream {
    error_rx: mpsc::Receiver<Bytes>,
    error_buf: Option<Bytes>,
    error_eof: bool,
    shared: Arc<parking_lot::Mutex<SharedSplitState>>,
}

impl Unpin for ErrorStream {}

impl AsyncRead for ErrorStream {
    fn poll_read(
        self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if let Err(e) = ensure_shared_open(&this.shared) {
            return Poll::Ready(Err(e));
        }
        poll_read_channel(
            &mut this.error_rx,
            &mut this.error_buf,
            &mut this.error_eof,
            || shared_error_fin(&this.shared),
            cx,
            buf,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::AsyncBufReadExt;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::io::DuplexStream;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::codec::Frame;
    use crate::codec::SpdyCodec;
    use crate::mux::MuxConfig;
    use crate::transport::split_raw_spdy;

    const TEST_MAX_FRAME: u32 = 1024 * 1024;
    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    fn test_config() -> MuxConfig {
        MuxConfig {
            ping_timeout: TEST_TIMEOUT,
            write_timeout: TEST_TIMEOUT,
            ..MuxConfig::default()
        }
    }

    struct TestPeer {
        events: mpsc::UnboundedReceiver<Frame>,
        cmds: mpsc::UnboundedSender<Vec<u8>>,
    }

    impl TestPeer {
        async fn recv(&mut self) -> Frame {
            tokio::time::timeout(TEST_TIMEOUT, self.events.recv())
                .await
                .expect("timed out waiting for a frame from the client")
                .expect("peer event channel closed")
        }

        async fn recv_syn_stream(&mut self) -> u32 {
            match self.recv().await {
                Frame::SynStream { stream_id, .. } => stream_id,
                other => panic!("expected SynStream, got {other:?}"),
            }
        }

        fn send_data(&self, stream_id: u32, payload: &[u8], fin: bool) {
            let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
            let frame = codec.encode_data(stream_id, payload, fin);
            self.cmds.send(frame).expect("peer task still running");
        }

        fn send_control(&self, frame: Vec<u8>) {
            self.cmds.send(frame).expect("peer task still running");
        }
    }

    /// Opens a stream with an 8-byte send window, fills it, and returns the
    /// stream with the data stream id once the peer has seen the bytes.
    async fn stream_with_exhausted_window() -> (MuxHandle, TestPeer, Stream, u32) {
        let config = MuxConfig {
            initial_window_size: 8,
            ..test_config()
        };
        let (mux, mut peer) = spawn_test_peer(config).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let peer_fut = async {
            peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            peer.recv().await; // error stream half-close
            match peer.recv().await {
                Frame::Data {
                    stream_id, payload, ..
                } => {
                    assert_eq!(stream_id, data_id);
                    assert_eq!(&payload[..], b"01234567");
                }
                other => panic!("expected DATA, got {other:?}"),
            }
            data_id
        };
        let (write_result, data_id) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(stream.write_all(b"01234567"), peer_fut)
        })
        .await
        .expect("filling the send window did not complete");
        write_result.expect("write failed");
        (mux, peer, stream, data_id)
    }

    async fn assert_blocked_write_resumes_after(
        peer: &mut TestPeer, stream: &mut Stream, unblock: Vec<u8>,
    ) {
        let mut write = std::pin::pin!(stream.write(b"tail"));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut write)
                .await
                .is_err(),
            "write must wait while the send window is empty"
        );
        peer.send_control(unblock);
        let n = tokio::time::timeout(TEST_TIMEOUT, write)
            .await
            .expect("blocked write never resumed after the peer opened the window")
            .expect("write failed");
        assert_eq!(n, 4);
        match peer.recv().await {
            Frame::Data { payload, .. } => assert_eq!(&payload[..], b"tail"),
            other => panic!("expected DATA, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn window_update_resumes_a_write_blocked_on_the_send_window() {
        let (_mux, mut peer, mut stream, data_id) = stream_with_exhausted_window().await;
        let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        let update = codec.encode_window_update(data_id, 8);
        assert_blocked_write_resumes_after(&mut peer, &mut stream, update).await;
    }

    #[tokio::test]
    async fn settings_initial_window_raise_resumes_a_blocked_write() {
        let (_mux, mut peer, mut stream, _) = stream_with_exhausted_window().await;
        let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        let settings = codec.encode_settings(&[(crate::codec::SETTINGS_INITIAL_WINDOW_SIZE, 16)]);
        assert_blocked_write_resumes_after(&mut peer, &mut stream, settings).await;
    }

    async fn run_test_peer(
        server: DuplexStream, event_tx: mpsc::UnboundedSender<Frame>,
        mut cmd_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    ) {
        let (mut read_half, mut write_half) = tokio::io::split(server);
        let mut codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        let mut buf = BytesMut::with_capacity(16 * 1024);
        let mut chunk = [0u8; 4096];
        loop {
            tokio::select! {
                biased;
                cmd = cmd_rx.recv() => {
                    match cmd {
                        Some(bytes) => {
                            if write_half.write_all(&bytes).await.is_err() {
                                return;
                            }
                        }
                        None => return,
                    }
                }
                n = read_half.read(&mut chunk) => {
                    let n = match n {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&chunk[..n]);
                    loop {
                        match codec.decode_frame(&mut buf) {
                            Ok(Some(frame)) => {
                                if let Frame::Ping { id } = &frame {
                                    let pong = codec.encode_ping(*id);
                                    if write_half.write_all(&pong).await.is_err() {
                                        return;
                                    }
                                    continue;
                                }
                                if matches!(frame, Frame::Settings { .. }) {
                                    continue;
                                }
                                if event_tx.send(frame).is_err() {
                                    return;
                                }
                            }
                            Ok(None) => break,
                            Err(_) => return,
                        }
                    }
                }
            }
        }
    }

    async fn spawn_test_peer(config: MuxConfig) -> (MuxHandle, TestPeer) {
        let (client, server) = tokio::io::duplex(256 * 1024);
        let (ws_write, ws_read) = split_raw_spdy(client);
        let cancel = CancellationToken::new();

        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        tokio::spawn(run_test_peer(server, event_tx, cmd_rx));

        let mux = MuxHandle::spawn(ws_write, ws_read, cancel, config)
            .await
            .expect("mux handshake");
        (
            mux,
            TestPeer {
                events: event_rx,
                cmds: cmd_tx,
            },
        )
    }

    #[tokio::test]
    async fn silent_peer_closes_the_session_after_ping_timeout() {
        let (client, server) = tokio::io::duplex(256 * 1024);
        let (ws_write, ws_read) = split_raw_spdy(client);
        // answers the handshake PING, then reads and never replies again
        tokio::spawn(async move {
            let (mut read_half, mut write_half) = tokio::io::split(server);
            let mut codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
            let mut buf = BytesMut::with_capacity(16 * 1024);
            let mut chunk = [0u8; 4096];
            let mut answered_first_ping = false;
            loop {
                let n = match read_half.read(&mut chunk).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => n,
                };
                buf.extend_from_slice(&chunk[..n]);
                while let Ok(Some(frame)) = codec.decode_frame(&mut buf) {
                    if let Frame::Ping { id } = frame {
                        if !answered_first_ping {
                            answered_first_ping = true;
                            let pong = codec.encode_ping(id);
                            let _ = write_half.write_all(&pong).await;
                        }
                    }
                }
            }
        });
        let config = MuxConfig {
            idle_timeout: Duration::from_millis(200),
            ping_timeout: Duration::from_millis(200),
            ping_interval: Duration::from_secs(3600),
            write_timeout: TEST_TIMEOUT,
            ..MuxConfig::default()
        };
        let mux = MuxHandle::spawn(ws_write, ws_read, CancellationToken::new(), config)
            .await
            .expect("mux handshake");
        tokio::time::timeout(Duration::from_secs(2), async {
            while !mux.is_closed() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("session still open 2s after the idle probe went unanswered");
    }

    #[tokio::test]
    async fn server_first_read_wakes_unsplit_stream_without_client_write() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");

        let mut buf = [0u8; 16];
        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            match peer.recv().await {
                Frame::Data {
                    stream_id,
                    payload,
                    fin,
                } => {
                    assert_eq!(stream_id, error_id);
                    assert!(payload.is_empty());
                    assert!(fin);
                }
                other => panic!("expected error half-close DATA+FIN, got {other:?}"),
            }
            peer.send_data(data_id, b"hello", false);
        };

        let (read_result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(stream.read(&mut buf), peer_fut)
        })
        .await
        .expect("read did not complete: server-first read still blocks forever");

        let n = read_result.expect("read failed");
        assert_eq!(&buf[..n], b"hello");
    }

    #[tokio::test]
    async fn server_first_fill_buf_wakes_unsplit_stream_without_client_write() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");

        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, .. } if stream_id == error_id
            ));
            peer.send_data(data_id, b"greeting", false);
        };

        let (data, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            let read_fut = async {
                let bytes = stream.fill_buf().await.expect("fill_buf failed");
                let owned = bytes.to_vec();
                stream.consume(owned.len());
                owned
            };
            tokio::join!(read_fut, peer_fut)
        })
        .await
        .expect("fill_buf did not complete: server-first fill_buf still blocks forever");

        assert_eq!(data, b"greeting");
    }

    /// Kubelet failure path: error message + FIN on the error stream, then an
    /// empty DATA+FIN on the data stream.
    async fn open_and_fail_forward(
        peer: &mut TestPeer, stream: &mut Stream, error_payload: &'static [u8],
    ) {
        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            peer.send_data(error_id, error_payload, true);
            peer.send_data(data_id, b"", true);
        };
        let (write, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(stream.write_all(b"GET / HTTP/1.1\r\n\r\n"), peer_fut)
        })
        .await
        .expect("open timed out");
        write.expect("write failed");
    }

    const FORWARD_ERR: &[u8] = b"error forwarding port 8080: connection refused";

    #[tokio::test]
    async fn unsplit_read_reports_error_stream_message() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux.open_stream_pair(vec![], vec![]).expect("reserve");
        open_and_fail_forward(&mut peer, &mut stream, FORWARD_ERR).await;

        let mut out = Vec::new();
        let err = tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut out))
            .await
            .expect("read timed out")
            .expect_err("failed forward read as clean eof");
        assert_eq!(out, b"");
        assert!(err.to_string().contains("connection refused"), "{err}");
    }

    #[tokio::test]
    async fn unsplit_fill_buf_reports_error_stream_message() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux.open_stream_pair(vec![], vec![]).expect("reserve");
        open_and_fail_forward(&mut peer, &mut stream, FORWARD_ERR).await;

        let err = tokio::time::timeout(TEST_TIMEOUT, stream.fill_buf())
            .await
            .expect("fill_buf timed out")
            .expect_err("failed forward read as clean eof");
        assert!(
            err.to_string().contains("error forwarding port 8080"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn unsplit_read_is_clean_eof_when_error_stream_empty() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux.open_stream_pair(vec![], vec![]).expect("reserve");
        open_and_fail_forward(&mut peer, &mut stream, b"").await;

        let mut out = Vec::new();
        let n = tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut out))
            .await
            .expect("read timed out")
            .expect("empty error stream must read as clean eof");
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn split_data_stream_still_reads_clean_eof_with_error_message() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux.open_stream_pair(vec![], vec![]).expect("reserve");
        open_and_fail_forward(&mut peer, &mut stream, FORWARD_ERR).await;
        let (mut data, mut error) = stream.split();

        let mut out = Vec::new();
        let mut msg = Vec::new();
        tokio::time::timeout(TEST_TIMEOUT, async {
            data.read_to_end(&mut out).await.expect("split data read");
            error.read_to_end(&mut msg).await.expect("split error read");
        })
        .await
        .expect("split reads timed out");
        assert_eq!(out, b"");
        assert_eq!(msg, FORWARD_ERR);
    }

    #[tokio::test]
    async fn server_first_read_wakes_split_data_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let (mut data_stream, _error_stream) = stream.split();

        let mut buf = [0u8; 16];
        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, .. } if stream_id == error_id
            ));
            peer.send_data(data_id, b"pod-out", false);
        };

        let (read_result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(data_stream.read(&mut buf), peer_fut)
        })
        .await
        .expect("split DataStream read did not trigger the lazy open");

        let n = read_result.expect("read failed");
        assert_eq!(&buf[..n], b"pod-out");
    }

    #[tokio::test]
    async fn server_first_read_wakes_split_error_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let (_data_stream, mut error_stream) = stream.split();

        let mut buf = [0u8; 16];
        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let _data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin, .. } if stream_id == error_id && fin
            ));
            peer.send_data(error_id, b"pod not found", false);
        };

        let (read_result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(error_stream.read(&mut buf), peer_fut)
        })
        .await
        .expect("split ErrorStream read did not trigger the lazy open");

        let n = read_result.expect("read failed");
        assert_eq!(&buf[..n], b"pod not found");
    }

    #[tokio::test]
    async fn concurrent_read_and_write_open_the_stream_exactly_once() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let (mut data_stream, mut error_stream) = stream.split();

        let write_payload: &[u8] = b"race-safe-payload";
        let mut err_buf = [0u8; 8];

        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin, .. } if stream_id == error_id && fin
            ));
            match peer.recv().await {
                Frame::Data {
                    stream_id, payload, ..
                } => {
                    assert_eq!(stream_id, data_id);
                    assert_eq!(&payload[..], write_payload);
                }
                other => panic!("expected the client's write payload, got {other:?}"),
            }
            peer.send_data(error_id, b"ack", false);
        };

        let (read_result, write_result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(
                error_stream.read(&mut err_buf),
                data_stream.write_all(write_payload),
                peer_fut,
            )
        })
        .await
        .expect("concurrent read+write did not settle: possible duplicate open or hang");

        let n = read_result.expect("error stream read failed");
        assert_eq!(&err_buf[..n], b"ack");
        write_result.expect("write_all failed");
    }

    #[tokio::test]
    async fn unused_unopened_stream_never_opens_and_releases_capacity() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        assert_eq!(mux.active_pairs(), 0);

        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        assert_eq!(mux.active_pairs(), 1);

        drop(stream);
        assert_eq!(mux.active_pairs(), 0);

        let saw_nothing = tokio::time::timeout(Duration::from_millis(200), peer.recv())
            .await
            .is_err();
        assert!(
            saw_nothing,
            "an unused, dropped stream must never send SYN_STREAM"
        );
    }

    #[tokio::test]
    async fn dropped_stream_after_read_triggered_open_sends_rst() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");

        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin, .. } if stream_id == error_id && fin
            ));
            (peer, data_id)
        };

        let mut buf = [0u8; 4];
        let read_fut = stream.read(&mut buf);
        let (mut peer, data_id) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::select! {
                _ = read_fut => panic!("read resolved without a greeting from the peer"),
                result = peer_fut => result,
            }
        })
        .await
        .expect("open via read did not complete before the timeout");

        drop(stream);

        match tokio::time::timeout(TEST_TIMEOUT, peer.recv())
            .await
            .expect("timed out waiting for RST_STREAM after drop")
        {
            Frame::RstStream { stream_id, status } => {
                assert_eq!(stream_id, data_id);
                assert_eq!(status, RST_STATUS_CANCEL);
            }
            other => panic!("expected RST_STREAM for the data stream, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn first_write_after_lazy_open_is_bounded_by_frame_size() {
        let config = MuxConfig {
            max_frame_size: 16,
            ..test_config()
        };
        let (mux, mut peer) = spawn_test_peer(config).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");

        let payload = b"0123456789ABCDEFGHIJ";

        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin, .. } if stream_id == error_id && fin
            ));
            match peer.recv().await {
                Frame::Data {
                    stream_id, payload, ..
                } => {
                    assert_eq!(stream_id, data_id);
                    assert_eq!(&payload[..], &b"01234567"[..]);
                }
                other => panic!("expected the first DATA frame after lazy open, got {other:?}"),
            }
        };

        let (write_result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(stream.write(payload), peer_fut)
        })
        .await
        .expect("first write did not complete");

        let n = write_result.expect("write failed");
        assert_eq!(n, 8, "first write must be bounded by max_frame_size - 8");
    }

    #[tokio::test]
    async fn tokio_io_split_write_then_read_open_stream_exactly_once() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let (mut read_half, mut write_half) = tokio::io::split(stream);

        let write_payload: &[u8] = b"via-tokio-split-write-first";
        let mut read_buf = [0u8; 8];

        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin, .. } if stream_id == error_id && fin
            ));
            match peer.recv().await {
                Frame::Data {
                    stream_id, payload, ..
                } => {
                    assert_eq!(stream_id, data_id);
                    assert_eq!(&payload[..], write_payload);
                }
                other => panic!("expected the write payload exactly once, got {other:?}"),
            }
            peer.send_data(data_id, b"greeting", false);
        };

        let (write_result, read_result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(
                write_half.write_all(write_payload),
                read_half.read(&mut read_buf),
                peer_fut,
            )
        })
        .await
        .expect("tokio::io::split write-then-read race did not settle");

        write_result.expect("write_all failed");
        let n = read_result.expect("read failed");
        assert_eq!(&read_buf[..n], b"greeting");
    }

    #[tokio::test]
    async fn tokio_io_split_read_then_write_open_stream_exactly_once() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let (mut read_half, mut write_half) = tokio::io::split(stream);

        let write_payload: &[u8] = b"via-tokio-split-read-first";
        let mut read_buf = [0u8; 8];

        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin, .. } if stream_id == error_id && fin
            ));
            peer.send_data(data_id, b"greeting", false);
            match peer.recv().await {
                Frame::Data {
                    stream_id, payload, ..
                } => {
                    assert_eq!(stream_id, data_id);
                    assert_eq!(&payload[..], write_payload);
                }
                other => panic!("expected the write payload exactly once, got {other:?}"),
            }
        };

        let (read_result, write_result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(
                read_half.read(&mut read_buf),
                write_half.write_all(write_payload),
                peer_fut,
            )
        })
        .await
        .expect("tokio::io::split read-then-write race did not settle");

        let n = read_result.expect("read failed");
        assert_eq!(&read_buf[..n], b"greeting");
        write_result.expect("write_all failed");
    }

    #[tokio::test]
    async fn write_then_read_open_split_stream_exactly_once() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let (mut data_stream, mut error_stream) = stream.split();

        let write_payload: &[u8] = b"write-branch-first";
        let mut err_buf = [0u8; 8];

        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin, .. } if stream_id == error_id && fin
            ));
            match peer.recv().await {
                Frame::Data {
                    stream_id, payload, ..
                } => {
                    assert_eq!(stream_id, data_id);
                    assert_eq!(&payload[..], write_payload);
                }
                other => panic!("expected the client's write payload exactly once, got {other:?}"),
            }
            peer.send_data(error_id, b"ack", false);
        };

        let (write_result, read_result, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(
                data_stream.write_all(write_payload),
                error_stream.read(&mut err_buf),
                peer_fut,
            )
        })
        .await
        .expect("concurrent write+read did not settle: possible duplicate open or hang");

        write_result.expect("write_all failed");
        let n = read_result.expect("error stream read failed");
        assert_eq!(&err_buf[..n], b"ack");
    }

    #[tokio::test]
    async fn three_way_race_does_not_lose_a_wake() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let (data_stream, mut error_stream) = stream.split();
        let (mut data_read_half, mut data_write_half) = tokio::io::split(data_stream);

        let write_payload: &[u8] = b"three-way-race";
        let mut data_buf = [0u8; 8];
        let mut err_buf = [0u8; 8];

        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin, .. } if stream_id == error_id && fin
            ));
            match peer.recv().await {
                Frame::Data {
                    stream_id, payload, ..
                } => {
                    assert_eq!(stream_id, data_id);
                    assert_eq!(&payload[..], write_payload);
                }
                other => panic!("expected the write payload exactly once, got {other:?}"),
            }
            peer.send_data(data_id, b"pod-out", false);
            peer.send_data(error_id, b"pod-err", false);
        };

        let (write_result, data_read_result, err_read_result, ()) =
            tokio::time::timeout(TEST_TIMEOUT, async {
                tokio::join!(
                    data_write_half.write_all(write_payload),
                    data_read_half.read(&mut data_buf),
                    error_stream.read(&mut err_buf),
                    peer_fut,
                )
            })
            .await
            .expect("three-way race did not settle: a waiter lost its wakeup");

        write_result.expect("write_all failed");
        let n = data_read_result.expect("data read failed");
        assert_eq!(&data_buf[..n], b"pod-out");
        let n = err_read_result.expect("error read failed");
        assert_eq!(&err_buf[..n], b"pod-err");
    }

    #[tokio::test]
    async fn zero_length_read_does_not_open_unsplit_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");

        let mut empty = [0u8; 0];
        let n = tokio::time::timeout(TEST_TIMEOUT, stream.read(&mut empty))
            .await
            .expect("zero-length read must resolve immediately")
            .expect("zero-length read must not error");
        assert_eq!(n, 0);

        let saw_nothing = tokio::time::timeout(Duration::from_millis(200), peer.recv())
            .await
            .is_err();
        assert!(
            saw_nothing,
            "a zero-length read must never trigger SYN_STREAM"
        );
        assert_eq!(
            mux.active_pairs(),
            1,
            "the reserved pair stays unopened, not released"
        );
    }

    #[tokio::test]
    async fn zero_length_read_does_not_open_split_data_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let (mut data_stream, _error_stream) = stream.split();

        let mut empty = [0u8; 0];
        let n = tokio::time::timeout(TEST_TIMEOUT, data_stream.read(&mut empty))
            .await
            .expect("zero-length read must resolve immediately")
            .expect("zero-length read must not error");
        assert_eq!(n, 0);

        let saw_nothing = tokio::time::timeout(Duration::from_millis(200), peer.recv())
            .await
            .is_err();
        assert!(
            saw_nothing,
            "a zero-length read on the split data half must never trigger SYN_STREAM"
        );
        assert_eq!(mux.active_pairs(), 1);
    }

    async fn exercise_write_shutdown(
        mut stream: impl AsyncRead + AsyncWrite + Unpin, peer: &mut TestPeer,
    ) {
        let request = b"request-before-fin".repeat(128);
        let reply = b"response-after-fin".repeat(128);
        let client = async {
            stream.write_all(&request).await.unwrap();
            stream.shutdown().await.unwrap();
            stream.shutdown().await.unwrap();
            assert_eq!(
                stream.write(b"not-sent").await.unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
            let mut received = Vec::new();
            stream.read_to_end(&mut received).await.unwrap();
            assert_eq!(received, reply);
        };
        let server = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin: true, .. } if stream_id == error_id
            ));
            let mut received = Vec::new();
            loop {
                match peer.recv().await {
                    Frame::Data {
                        stream_id,
                        payload,
                        fin,
                    } if stream_id == data_id => {
                        received.extend_from_slice(&payload);
                        if fin {
                            break;
                        }
                    }
                    frame => panic!("unexpected frame before write-side FIN: {frame:?}"),
                }
            }
            assert_eq!(received, request);
            peer.send_data(error_id, b"", true);
            peer.send_data(data_id, &reply, true);
        };
        tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(client, server);
        })
        .await
        .expect("write shutdown must preserve response reads");
    }

    #[tokio::test]
    async fn write_shutdown_preserves_unsplit_response_reads() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux.open_stream_pair(vec![], vec![]).unwrap();
        exercise_write_shutdown(stream, &mut peer).await;
    }

    #[tokio::test]
    async fn write_shutdown_preserves_split_response_reads() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let (stream, _errors) = mux.open_stream_pair(vec![], vec![]).unwrap().split();
        exercise_write_shutdown(stream, &mut peer).await;
    }

    async fn exercise_empty_request_shutdown(
        mut stream: impl AsyncRead + AsyncWrite + Unpin, peer: &mut TestPeer,
    ) {
        let reply = b"response-to-empty-request".repeat(64);
        let client = async {
            stream.shutdown().await.unwrap();
            stream.shutdown().await.unwrap();
            let mut received = Vec::new();
            stream.read_to_end(&mut received).await.unwrap();
            assert_eq!(received, reply);
        };
        let server = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            assert!(matches!(
                peer.recv().await,
                Frame::Data { stream_id, fin: true, .. } if stream_id == error_id
            ));
            match peer.recv().await {
                Frame::Data {
                    stream_id,
                    payload,
                    fin,
                } if stream_id == data_id => {
                    assert!(payload.is_empty(), "empty request must carry no bytes");
                    assert!(
                        fin,
                        "shutdown before any write must still send FIN so the peer sees EOF"
                    );
                }
                frame => panic!("expected empty DATA+FIN for data_id, got {frame:?}"),
            }
            peer.send_data(error_id, b"", true);
            peer.send_data(data_id, &reply, true);
        };
        tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(client, server);
        })
        .await
        .expect("empty-request shutdown must realize the stream and preserve response reads");
    }

    #[tokio::test]
    async fn empty_request_shutdown_realizes_unsplit_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let stream = mux.open_stream_pair(vec![], vec![]).unwrap();
        exercise_empty_request_shutdown(stream, &mut peer).await;
    }

    #[tokio::test]
    async fn empty_request_shutdown_realizes_split_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let (stream, _errors) = mux.open_stream_pair(vec![], vec![]).unwrap().split();
        exercise_empty_request_shutdown(stream, &mut peer).await;
    }

    async fn wait_until(mut condition: impl FnMut() -> bool, timeout: Duration) -> bool {
        let start = tokio::time::Instant::now();
        loop {
            if condition() {
                return true;
            }
            if start.elapsed() >= timeout {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn shutdown_before_realize_fails_once_mux_is_closed() {
        let (mux, peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");

        drop(peer);
        assert!(
            wait_until(|| mux.is_closed(), TEST_TIMEOUT).await,
            "mux must observe the transport break"
        );

        let err = tokio::time::timeout(TEST_TIMEOUT, stream.shutdown())
            .await
            .expect("shutdown on a dead mux must not hang")
            .expect_err("shutdown on an already-closed mux must not silently succeed");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn peer_settings_cannot_raise_the_incoming_frame_limit() {
        let config = MuxConfig {
            max_frame_size: 64,
            ..test_config()
        };
        let (mux, mut peer) = spawn_test_peer(config).await;
        let (mut data, _errors) = mux.open_stream_pair(vec![], vec![]).unwrap().split();

        let peer_fut = async {
            let _error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
            let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
            peer.cmds
                .send(codec.encode_settings(&[(5, 1024 * 1024)]))
                .unwrap();
            peer.send_data(data_id, &[7u8; 4096], false);
            match peer.recv().await {
                Frame::RstStream { stream_id, .. } => assert_eq!(stream_id, data_id),
                other => panic!("expected RST_STREAM for the oversized DATA, got {other:?}"),
            }
        };
        let mut buf = [0u8; 8192];
        let (read, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(data.read(&mut buf), peer_fut)
        })
        .await
        .expect("no RST_STREAM for the oversized DATA frame");
        if let Ok(n) = read {
            panic!("accepted a {n}-byte DATA payload past the configured 64-byte max_frame_size");
        }
    }

    #[tokio::test]
    async fn transport_break_mid_response_reads_broken_pipe() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let mut first = [0u8; 16];
        let peer_fut = async {
            let _error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
            peer.send_data(data_id, b"partial", false);
        };
        let (read, ()) = tokio::join!(stream.read(&mut first), peer_fut);
        assert_eq!(&first[..read.unwrap()], b"partial");

        drop(peer);
        let result = tokio::time::timeout(TEST_TIMEOUT, async {
            let mut rest = Vec::new();
            stream.read_to_end(&mut rest).await.map(|_| rest)
        })
        .await
        .expect("read_to_end timed out");
        assert!(mux.is_closed());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn transport_break_mid_response_reads_broken_pipe_on_split_data_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let (mut data, _errors) = mux.open_stream_pair(vec![], vec![]).unwrap().split();
        let mut first = [0u8; 16];
        let peer_fut = async {
            let _error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
            peer.send_data(data_id, b"partial", false);
        };
        let (read, ()) = tokio::join!(data.read(&mut first), peer_fut);
        assert_eq!(&first[..read.unwrap()], b"partial");

        drop(peer);
        let result = tokio::time::timeout(TEST_TIMEOUT, data.fill_buf())
            .await
            .expect("fill_buf timed out");
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn transport_break_reads_broken_pipe_on_split_error_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let (_data, mut errors) = mux.open_stream_pair(vec![], vec![]).unwrap().split();
        let peer_fut = async {
            let _error_id = peer.recv_syn_stream().await;
            let _data_id = peer.recv_syn_stream().await;
            drop(peer);
        };
        let mut out = Vec::new();
        let (result, ()) = tokio::join!(
            tokio::time::timeout(TEST_TIMEOUT, errors.read_to_end(&mut out)),
            peer_fut
        );
        let result = result.expect("read_to_end timed out");
        assert!(mux.is_closed());
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn fin_on_split_error_stream_reads_message_then_clean_eof() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let (_data, mut errors) = mux.open_stream_pair(vec![], vec![]).unwrap().split();
        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let _data_id = peer.recv_syn_stream().await;
            peer.send_data(error_id, b"error forwarding port", true);
            peer
        };
        let mut out = Vec::new();
        let (result, peer) = tokio::join!(
            tokio::time::timeout(TEST_TIMEOUT, errors.read_to_end(&mut out)),
            peer_fut
        );
        drop(peer);
        assert_eq!(result.expect("read_to_end timed out").unwrap(), 21);
        assert_eq!(out, b"error forwarding port");
    }

    #[tokio::test]
    async fn peer_rst_stream_fails_the_next_write_with_broken_pipe() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let peer_fut = async {
            let _error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
            data_id
        };
        let (written, data_id) = tokio::join!(stream.write(b"before"), peer_fut);
        assert_eq!(written.expect("write before the reset"), 6);

        let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        peer.send_control(codec.encode_rst_stream(data_id, 5));
        // the reset is handled by a worker task, so retry until it lands
        let err = tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                match stream.write(b"after").await {
                    Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
                    Err(err) => return err,
                }
            }
        })
        .await
        .expect("writes kept succeeding after the peer reset the stream");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn fin_before_transport_break_still_reads_clean_eof() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let mut first = [0u8; 16];
        let peer_fut = async {
            let _error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
            peer.send_data(data_id, b"complete", true);
        };
        let (read, ()) = tokio::join!(stream.read(&mut first), peer_fut);
        assert_eq!(&first[..read.unwrap()], b"complete");

        drop(peer);
        assert!(
            wait_until(|| mux.is_closed(), TEST_TIMEOUT).await,
            "mux must observe the transport break"
        );
        let mut rest = Vec::new();
        let n = tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut rest))
            .await
            .expect("read_to_end timed out")
            .expect("a FIN received before the break is a clean EOF");
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn goaway_below_an_open_stream_fails_its_write_and_read() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let peer_fut = async {
            let _error_id = peer.recv_syn_stream().await;
            let _data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
        };
        let (write, ()) = tokio::time::timeout(TEST_TIMEOUT, async {
            tokio::join!(stream.write_all(b"req"), peer_fut)
        })
        .await
        .expect("open timed out");
        write.expect("write before GOAWAY failed");

        let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        peer.send_control(codec.encode_goaway(0, 0));
        let write_failed = tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                if stream.write_all(b"more").await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            write_failed.is_ok(),
            "write still succeeds on a stream the peer refused"
        );

        let mut rest = Vec::new();
        let read = tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut rest))
            .await
            .expect("read_to_end hung after GOAWAY");
        assert!(read.is_err(), "refused stream read as clean eof");
    }

    #[tokio::test]
    async fn open_after_goaway_fails_without_syn_stream() {
        let (mux, mut peer) = spawn_test_peer(test_config()).await;
        let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        peer.send_control(codec.encode_goaway(0, 0));

        let refused = tokio::time::timeout(TEST_TIMEOUT, async {
            loop {
                // opens are lazy: one accepted before GOAWAY lands and dropped
                // unused sends nothing.
                if let Err(err) = mux.open_stream_pair(vec![], vec![]) {
                    break err;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("open still accepted after GOAWAY");
        assert!(
            matches!(refused, crate::error::Error::MuxClosed),
            "{refused:?}"
        );
        let sent = tokio::time::timeout(Duration::from_millis(100), peer.events.recv()).await;
        assert!(
            !matches!(sent, Ok(Some(Frame::SynStream { .. }))),
            "SYN_STREAM sent after GOAWAY: {sent:?}"
        );
    }

    #[tokio::test]
    async fn burst_in_one_transport_read_keeps_every_frame() {
        let config = MuxConfig {
            stream_data_buffer: 1024,
            ..test_config()
        };
        let (mux, mut peer) = spawn_test_peer(config).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let mut first = [0u8; 16];
        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
            peer.send_data(error_id, b"", true);
            peer.send_data(data_id, b"start", false);
            data_id
        };
        let (read, data_id) = tokio::join!(stream.read(&mut first), peer_fut);
        assert_eq!(&first[..read.expect("first read")], b"start");

        // more frames than `worker_queue_size`, delivered in one transport
        // write
        let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        let frames = test_config().worker_queue_size * 2 + 44;
        let mut wire = Vec::new();
        let mut expected = Vec::new();
        for i in 0..frames {
            let chunk = [(i % 251) as u8; 10];
            wire.extend_from_slice(&codec.encode_data(data_id, &chunk, i == frames - 1));
            expected.extend_from_slice(&chunk);
        }
        peer.cmds.send(wire).expect("peer task still running");

        let mut rest = Vec::new();
        tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut rest))
            .await
            .expect("read must finish")
            .expect("read must end cleanly");
        assert_eq!(rest.len(), expected.len(), "stream was truncated");
        assert_eq!(rest, expected);
    }

    /// Opens a stream pair with a small receive window and has the peer send
    /// one DATA frame larger than half of it on the data stream. Returns the
    /// peer, the data stream id and the payload size.
    async fn peer_sends_past_half_window() -> (MuxHandle, Stream, TestPeer, u32, u32) {
        const WINDOW: u32 = 4096;
        let config = MuxConfig {
            initial_window_size: WINDOW,
            ..test_config()
        };
        let (mux, mut peer) = spawn_test_peer(config).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let payload = vec![7u8; (WINDOW / 2 + 1000) as usize];
        let peer_fut = async {
            let _error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
            peer.send_data(data_id, &payload, false);
            data_id
        };
        let mut buf = vec![0u8; payload.len()];
        let (read, data_id) = tokio::join!(stream.read_exact(&mut buf), peer_fut);
        read.expect("read the payload");
        (mux, stream, peer, data_id, payload.len() as u32)
    }

    async fn recv_window_update(peer: &mut TestPeer, want_id: u32) -> u32 {
        loop {
            if let Frame::WindowUpdate {
                stream_id,
                delta_window_size,
            } = peer.recv().await
                && stream_id == want_id
            {
                return delta_window_size;
            }
        }
    }

    #[tokio::test]
    async fn stream_window_update_follows_consumed_data() {
        let (_mux, _stream, mut peer, data_id, sent) = peer_sends_past_half_window().await;
        assert_eq!(recv_window_update(&mut peer, data_id).await, sent);
    }

    #[tokio::test]
    async fn session_window_update_follows_consumed_data() {
        let (_mux, _stream, mut peer, _data_id, sent) = peer_sends_past_half_window().await;
        assert_eq!(recv_window_update(&mut peer, 0).await, sent);
    }

    /// Opens a stream pair, lets the peer answer, then has the peer send
    /// `frames` DATA frames of `chunk_len` bytes and a FIN while nobody reads.
    /// Returns the stream and the bytes sent.
    async fn send_unread_frames(
        config: MuxConfig, frames: usize, chunk_len: usize,
    ) -> (Stream, Vec<u8>, MuxHandle, TestPeer) {
        let (mux, mut peer) = spawn_test_peer(config).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        stream.write_all(b"x").await.expect("open stream");
        let error_id = peer.recv_syn_stream().await;
        let data_id = peer.recv_syn_stream().await;
        let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        let mut wire = codec.encode_data(error_id, b"", true);
        let mut expected = Vec::new();
        for i in 0..frames {
            let chunk = vec![(i % 251) as u8; chunk_len];
            wire.extend_from_slice(&codec.encode_data(data_id, &chunk, i == frames - 1));
            expected.extend_from_slice(&chunk);
        }
        peer.cmds.send(wire).expect("peer task still running");
        // let the worker route every frame before the first read.
        tokio::time::sleep(Duration::from_millis(200)).await;
        (stream, expected, mux, peer)
    }

    #[tokio::test]
    async fn frames_past_the_stream_buffer_are_kept_until_read() {
        let config = MuxConfig {
            stream_data_buffer: 4,
            ..test_config()
        };
        let (mut stream, expected, _mux, _peer) = send_unread_frames(config, 100, 1).await;
        let mut rest = Vec::new();
        tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut rest))
            .await
            .expect("read must finish")
            .expect("read must end cleanly");
        assert_eq!(rest, expected, "stream was truncated or reordered");
    }

    #[tokio::test]
    async fn peer_past_the_recv_window_reads_an_error_not_eof() {
        let config = MuxConfig {
            stream_data_buffer: 1,
            initial_window_size: 16,
            ..test_config()
        };
        let (mut stream, _expected, _mux, _peer) = send_unread_frames(config, 10, 4).await;
        let mut rest = Vec::new();
        let result = tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut rest))
            .await
            .expect("read must finish");
        assert!(
            result.is_err(),
            "undeliverable data must not read as a clean EOF"
        );
    }

    #[tokio::test]
    async fn oversized_frame_split_across_reads_is_skipped_whole() {
        let config = MuxConfig {
            max_frame_size: 16,
            ..test_config()
        };
        let (mux, mut peer) = spawn_test_peer(config).await;
        let mut stream = mux
            .open_stream_pair(vec![], vec![])
            .expect("reserve stream pair");
        let mut first = [0u8; 16];
        let peer_fut = async {
            let error_id = peer.recv_syn_stream().await;
            let data_id = peer.recv_syn_stream().await;
            let _ = peer.recv().await;
            peer.send_data(data_id, b"start", false);
            (error_id, data_id)
        };
        let (read, (error_id, data_id)) = tokio::join!(stream.read(&mut first), peer_fut);
        assert_eq!(&first[..read.expect("first read")], b"start");

        // an oversized DATA frame whose payload hides a valid DATA frame
        let codec = SpdyCodec::with_max_frame_size(TEST_MAX_FRAME);
        let mut payload = vec![0u8; 18];
        payload.extend_from_slice(&codec.encode_data(data_id, b"evil", false));
        let bad = codec.encode_data(1001, &payload, false);
        assert!(bad.len() > 26);
        peer.cmds
            .send(bad[..26].to_vec())
            .expect("peer task still running");
        tokio::time::sleep(Duration::from_millis(100)).await;
        peer.cmds
            .send(bad[26..].to_vec())
            .expect("peer task still running");
        // an unsplit stream reads EOF once the error stream closes too
        peer.send_data(error_id, b"", true);
        peer.send_data(data_id, b"good", true);

        let mut rest = Vec::new();
        tokio::time::timeout(TEST_TIMEOUT, stream.read_to_end(&mut rest))
            .await
            .expect("read must finish")
            .expect("read must end cleanly");
        assert_eq!(
            rest, b"good",
            "payload bytes of a rejected frame were decoded as a frame"
        );
    }
}
