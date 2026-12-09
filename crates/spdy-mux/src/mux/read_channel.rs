//! Per-stream receive channel that records why it ended.
//!
//! A closed `mpsc` channel alone cannot tell a peer FIN from a RST_STREAM,
//! a GOAWAY or a dead session. The worker records the reason on the shared
//! `OnceLock` before it drops the sender, and the receiver turns a closed
//! channel into `Ok(None)` (clean EOF) only after a FIN. Every other end is
//! an I/O error, so a cut response never looks complete.

use std::io;
use std::sync::{
    Arc,
    OnceLock,
};
use std::task::{
    Context,
    Poll,
};

use bytes::Bytes;
use tokio::sync::mpsc;

/// Why the peer side of a stream's receive channel ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadEnd {
    /// The peer half-closed the stream (DATA+FIN or SYN_REPLY+FIN).
    Fin,
    /// The peer aborted the stream with RST_STREAM.
    Reset,
    /// The peer sent GOAWAY for a stream above its last good stream id.
    GoAway,
}

/// Creates a bounded receive channel for one stream.
pub(crate) fn channel(buffer: usize) -> (ReadSender, ReadReceiver) {
    let (tx, rx) = mpsc::channel(buffer);
    let end = Arc::new(OnceLock::new());
    (
        ReadSender {
            tx,
            end: Arc::clone(&end),
        },
        ReadReceiver { rx, end },
    )
}

/// Worker side of the channel.
pub(crate) struct ReadSender {
    tx: mpsc::Sender<Bytes>,
    end: Arc<OnceLock<ReadEnd>>,
}

impl ReadSender {
    pub(crate) fn try_send(&self, data: Bytes) -> Result<(), mpsc::error::TrySendError<Bytes>> {
        self.tx.try_send(data)
    }

    /// Records `end` and closes the channel. The first recorded reason wins;
    /// a sender dropped without calling this reads as a dead session.
    pub(crate) fn finish(self, end: ReadEnd) {
        let _ = self.end.set(end);
    }
}

/// Stream side of the channel.
pub(crate) struct ReadReceiver {
    rx: mpsc::Receiver<Bytes>,
    end: Arc<OnceLock<ReadEnd>>,
}

impl ReadReceiver {
    /// Polls for the next chunk. `Ok(None)` is a clean EOF after a FIN;
    /// queued chunks are always delivered before the end is reported.
    pub(crate) fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Bytes>>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(data)) => Poll::Ready(Ok(Some(data))),
            Poll::Ready(None) => Poll::Ready(match self.end.get() {
                Some(ReadEnd::Fin) => Ok(None),
                Some(ReadEnd::Reset) => Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "stream reset by peer",
                )),
                Some(ReadEnd::GoAway) => Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "peer sent GOAWAY before the stream finished",
                )),
                None => Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "mux closed before the stream finished",
                )),
            }),
            Poll::Pending => Poll::Pending,
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.rx.is_closed()
    }
}
