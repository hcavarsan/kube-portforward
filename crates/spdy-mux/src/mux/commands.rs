use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool,
    Ordering,
};

use bytes::Bytes;
use tokio::sync::{
    mpsc,
    oneshot,
};
use tokio_util::sync::CancellationToken;

use super::window::SendWindow;

/// Tells the end of a data stream's read side that follows a FIN from the
/// end that doesn't.
///
/// The worker drops the stream's data sender both on a FIN and when the
/// session goes away, and the receiver sees the same closed channel in both
/// cases. The worker marks the FIN before it drops the sender, so a closed
/// channel with no FIN on a closed session means the response was cut.
#[derive(Clone)]
pub(crate) struct ReadEnd {
    fin: Arc<AtomicBool>,
    closed: CancellationToken,
}

impl ReadEnd {
    pub(crate) fn new(closed: CancellationToken) -> Self {
        Self {
            fin: Arc::new(AtomicBool::new(false)),
            closed,
        }
    }

    pub(crate) fn mark_fin(&self) {
        self.fin.store(true, Ordering::Release);
    }

    /// True when the data channel closed without a FIN because the session
    /// closed.
    pub(crate) fn is_cut(&self) -> bool {
        !self.fin.load(Ordering::Acquire) && self.closed.is_cancelled()
    }
}

/// Command sent to the writer task via `cmd_tx`.
pub(crate) enum MuxCommand {
    /// Open a paired stream: an "error" stream half-closed at open time
    /// (empty DATA+FIN right after its SYN_STREAM) plus a "data" stream
    /// that carries application bytes once the caller writes to it.
    OpenStreamPair {
        error_id: u32,
        data_id: u32,
        error_headers: Vec<(String, String)>,
        data_headers: Vec<(String, String)>,
    },
    /// Send a DATA frame
    SendData {
        stream_id: u32,
        payload: Bytes,
        fin: bool,
    },
    ///SPDY DATA frame, Bypasses the codec and sent directly.
    SendRawFrame { frame: Bytes },
    /// Close a stream with a RST_STREAM frame.
    CloseStream { stream_id: u32, status: u32 },
    /// Encode and send an SPDY PING.
    EncodePing { id: u32 },
    /// Send a WebSocket-level PONG.
    SendWsPong { payload: Bytes },
    /// Encode and send a WINDOW_UPDATE frame.
    EncodeWindowUpdate { stream_id: u32, delta: u32 },
    /// Send a GOAWAY frame and prepare for graceful shutdown.
    /// Used by the open path for stream ID exhaustion and available for
    /// external graceful shutdown triggers.
    GoAway { last_good_stream_id: u32 },
}

/// Sent by the caller to the appropriate frame worker before OpenStream goes
/// to the writer, or to notify the worker that a stream has been closed from
/// the client side.
pub(crate) enum StreamRegistration {
    /// Register a new stream with the worker.
    Open {
        stream_id: u32,
        data_tx: mpsc::Sender<Bytes>,
        /// Marks a FIN on the data stream; `None` for the error stream.
        read_end: Option<ReadEnd>,
        reply_tx: oneshot::Sender<Result<(), crate::error::Error>>,
        send_window: Arc<SendWindow>,
    },
    /// Notify the worker that a stream was closed by the client.
    Close { stream_id: u32 },
    /// Broadcast from reader when peer SETTINGS changes initial_window_size.
    /// Each worker applies the delta to its streams' send_windows.
    SettingsWindowDelta { delta: i64 },
    /// Broadcast from reader when GOAWAY is received. Each worker cleans up
    /// streams with id > last_good_stream_id in its shard.
    GoAway {
        last_good_stream_id: u32,
        status: u32,
    },
}

/// State protected by the per-handle open sequencer. Holds the SPDY
/// stream ID counter. Wrapped in a `parking_lot::Mutex`: allocation,
/// worker registration, and writer enqueue while holding it are all
/// synchronous `try_send`/`try_reserve_owned` calls, never `.await`.
pub(super) struct OpenState {
    /// Next client stream ID. spdy requires client
    /// streams to be odd and monotonically increasing.
    pub next_stream_id: u32,
}
