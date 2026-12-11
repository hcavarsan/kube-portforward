//! Per-stream inbound queue with receive-window flow control.
//!
//! A frame worker pushes each DATA payload into the queue with a synchronous
//! [`InboundTx::send`] that never drops it. The queue is bounded by the
//! flow-control window, not by a frame count: the peer may have at most
//! `window` bytes outstanding, and credit (WINDOW_UPDATE) is granted only
//! when the reader consumes bytes from the [`InboundRx`]. A slow reader
//! therefore stalls the peer instead of losing data, and a peer that sends
//! past the window is a protocol violation: the send fails with
//! [`SendError::Overrun`] and the reader sees an error instead of an EOF.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool,
    AtomicU32,
    AtomicU64,
    Ordering,
};
use std::task::{
    Context,
    Poll,
};

use bytes::Bytes;
use tokio::sync::mpsc;

use super::commands::MuxCommand;

struct Shared {
    /// Receive window the peer was told about (SETTINGS_INITIAL_WINDOW_SIZE).
    window: u64,
    /// Consumed bytes at which a WINDOW_UPDATE is sent.
    update_threshold: u64,
    /// Dedicated WINDOW_UPDATE channel of the session.
    update_tx: mpsc::Sender<MuxCommand>,
    /// SPDY stream id, set when the worker registers the stream (0 before).
    stream_id: AtomicU32,
    /// Bytes received and not yet covered by a WINDOW_UPDATE: what the peer
    /// has used up of its window.
    unacked: AtomicU64,
    /// Set before the sender is dropped when the peer overran the window.
    overrun: AtomicBool,
}

/// Why [`InboundTx::send`] refused a payload.
pub(crate) enum SendError {
    /// The peer sent more than the window allows.
    Overrun,
    /// The reader is gone.
    Closed,
}

/// Worker side of the queue.
pub(crate) struct InboundTx {
    tx: mpsc::UnboundedSender<Bytes>,
    shared: Arc<Shared>,
}

/// Reader side of the queue.
pub(crate) struct InboundRx {
    rx: mpsc::UnboundedReceiver<Bytes>,
    shared: Arc<Shared>,
    /// Bytes the reader consumed that no WINDOW_UPDATE covers yet.
    ungranted: u64,
}

/// Creates a queue for a stream whose peer may have `window` bytes
/// outstanding. Credit goes out on `update_tx`.
pub(crate) fn channel(window: u32, update_tx: mpsc::Sender<MuxCommand>) -> (InboundTx, InboundRx) {
    let (tx, rx) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared {
        window: u64::from(window),
        update_threshold: u64::from(window / 2),
        update_tx,
        stream_id: AtomicU32::new(0),
        unacked: AtomicU64::new(0),
        overrun: AtomicBool::new(false),
    });
    (
        InboundTx {
            tx,
            shared: Arc::clone(&shared),
        },
        InboundRx {
            rx,
            shared,
            ungranted: 0,
        },
    )
}

impl InboundTx {
    /// Names the stream the queue belongs to, for its WINDOW_UPDATE frames.
    pub(crate) fn bind(&self, stream_id: u32) {
        self.shared.stream_id.store(stream_id, Ordering::Release);
    }

    /// Queues a payload. Never drops it: it is either queued or rejected
    /// with the reason.
    pub(crate) fn send(&self, payload: Bytes) -> Result<(), SendError> {
        let len = payload.len() as u64;
        let unacked = self.shared.unacked.fetch_add(len, Ordering::AcqRel) + len;
        if unacked > self.shared.window {
            self.shared.overrun.store(true, Ordering::Release);
            return Err(SendError::Overrun);
        }
        self.tx.send(payload).map_err(|_| SendError::Closed)
    }
}

impl InboundRx {
    /// Next payload. `Ok(None)` is the end of the queue, after every queued
    /// payload was delivered; an error means the peer overran the window.
    pub(crate) fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Bytes>>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(data)) => Poll::Ready(Ok(Some(data))),
            Poll::Ready(None) if self.shared.overrun.load(Ordering::Acquire) => {
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "peer overran the stream flow-control window",
                )))
            }
            Poll::Ready(None) => Poll::Ready(Ok(None)),
            Poll::Pending => Poll::Pending,
        }
    }

    /// Records that the reader consumed `n` bytes and grants the peer credit
    /// once enough accumulated. A full WINDOW_UPDATE channel keeps the credit
    /// for the next call: deltas are additive.
    pub(crate) fn release(&mut self, n: usize) {
        self.ungranted += n as u64;
        // nothing more can arrive after the sender is gone (FIN, reset,
        // overrun, dead session), so credit would be moot.
        if self.ungranted < self.shared.update_threshold || self.rx.is_closed() {
            return;
        }
        let update = MuxCommand::EncodeWindowUpdate {
            stream_id: self.shared.stream_id.load(Ordering::Acquire),
            // `ungranted` is bounded by `unacked`, which is bounded by the
            // `u32` window.
            delta: self.ungranted as u32,
        };
        if self.shared.update_tx.try_send(update).is_ok() {
            self.shared
                .unacked
                .fetch_sub(self.ungranted, Ordering::AcqRel);
            self.ungranted = 0;
        }
    }

    /// True once the worker dropped the sender (FIN, reset, dead session).
    pub(crate) fn is_closed(&self) -> bool {
        self.rx.is_closed()
    }
}
