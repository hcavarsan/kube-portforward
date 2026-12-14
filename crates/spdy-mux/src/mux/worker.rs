use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicU64,
    Ordering,
};

use bytes::Bytes;
use tokio::sync::{
    mpsc,
    oneshot,
};
use tokio_util::sync::CancellationToken;

use super::commands::{
    MuxCommand,
    StreamRegistration,
};
use super::window::SendWindow;
use super::{
    RST_STATUS_CANCEL,
    RST_STATUS_FLOW_CONTROL,
    RST_STATUS_INVALID_STREAM,
};
use crate::codec::Frame;
use crate::error::Error;

/// Per-stream state owned exclusively by one frame worker.
pub(super) struct StreamState {
    /// Data sender. `None` after remote FIN (half-close).
    data_tx: Option<mpsc::Sender<Bytes>>,
    send_window: Arc<SendWindow>,
    /// Bytes delivered to the per-stream channel since the last
    /// WINDOW_UPDATE was sent.
    consumed_since_update: u64,
    /// Set once the data channel was found full. From then on every payload
    /// goes through the overflow queue, so ordering is kept.
    overflow: Option<Overflow>,
}

/// Queue in front of a full per-stream data channel. A spawned forwarder
/// moves its payloads into the channel as the consumer reads, and sends the
/// per-stream WINDOW_UPDATEs for them.
struct Overflow {
    tx: mpsc::UnboundedSender<Bytes>,
    /// Bytes queued and not yet in the data channel. Bounded by the
    /// per-stream recv window: those bytes were never acknowledged.
    pending: Arc<AtomicU64>,
}

impl Overflow {
    fn spawn(
        stream_id: u32, data_tx: mpsc::Sender<Bytes>, window_tx: mpsc::Sender<MuxCommand>,
        initial_window_size: u32,
    ) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<Bytes>();
        let pending = Arc::new(AtomicU64::new(0));
        let forwarder_pending = Arc::clone(&pending);
        tokio::spawn(async move {
            let mut consumed: u64 = 0;
            while let Some(payload) = rx.recv().await {
                let len = payload.len() as u64;
                if data_tx.send(payload).await.is_err() {
                    return;
                }
                forwarder_pending.fetch_sub(len, Ordering::AcqRel);
                consumed += len;
                if consumed >= u64::from(initial_window_size / 2)
                    && window_tx
                        .try_send(MuxCommand::EncodeWindowUpdate {
                            stream_id,
                            delta: consumed as u32,
                        })
                        .is_ok()
                {
                    consumed = 0;
                }
            }
        });
        Self { tx, pending }
    }

    /// Queues `payload`. Returns `false` when the peer sent more than the
    /// recv window allows, which is a flow-control violation.
    fn push(&self, payload: Bytes, initial_window_size: u32) -> bool {
        let len = payload.len() as u64;
        let pending = self.pending.fetch_add(len, Ordering::AcqRel) + len;
        pending <= u64::from(initial_window_size) && self.tx.send(payload).is_ok()
    }
}

/// Owns a shard of streams partitioned by `stream_id % FRAME_WORKERS`.
/// No shared mutable state across workers.
///
/// Drains `close_reg_rx` (close registrations) before `reg_rx` (open
/// registrations) so teardown is never blocked by a burst of opens.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_frame_worker(
    worker_id: usize, mut frame_rx: mpsc::Receiver<Frame>,
    mut reg_rx: mpsc::Receiver<StreamRegistration>,
    mut close_reg_rx: mpsc::Receiver<StreamRegistration>, control_tx: mpsc::Sender<MuxCommand>,
    window_tx: mpsc::Sender<MuxCommand>, cancel: CancellationToken, initial_window_size: u32,
) {
    let mut streams: HashMap<u32, StreamState> = HashMap::new();
    let mut pending_replies: HashMap<u32, oneshot::Sender<Result<(), Error>>> = HashMap::new();

    loop {
        // drain close registrations first (non-blocking, priority).
        while let Ok(reg) = close_reg_rx.try_recv() {
            apply_registration(reg, &mut streams, &mut pending_replies, &control_tx);
        }
        // drain any pending open registrations (non-blocking) to ensure
        // Open registrations are applied before any frames for that stream.
        while let Ok(reg) = reg_rx.try_recv() {
            apply_registration(reg, &mut streams, &mut pending_replies, &control_tx);
        }

        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            // close registrations have priority over opens.
            reg = close_reg_rx.recv() => match reg {
                Some(r) => apply_registration(r, &mut streams, &mut pending_replies, &control_tx),
                None => break,
            },
            // open registrations checked before frames.
            reg = reg_rx.recv() => match reg {
                Some(r) => apply_registration(r, &mut streams, &mut pending_replies, &control_tx),
                None => break,
            },
            frame = frame_rx.recv() => match frame {
                Some(f) => dispatch_frame_in_worker(
                    f, &mut streams, &mut pending_replies,
                    &control_tx, &window_tx, initial_window_size,
                ),
                None => break,
            },
        }
    }

    // shutdown: fail all pending replies, poison all send windows.
    let orphaned_streams = streams.len();
    let orphaned_replies = pending_replies.len();
    if orphaned_streams > 0 || orphaned_replies > 0 {
        tracing::debug!(
            worker_id,
            orphaned_streams,
            orphaned_replies,
            "worker shutting down with in-flight streams"
        );
    }
    for (_, reply_tx) in pending_replies.drain() {
        let _ = reply_tx.send(Err(Error::MuxClosed));
    }
    for (_, state) in streams.drain() {
        state.send_window.close();
    }
}

/// Dispatches a decoded SPDY frame within a worker. Handles only stream-keyed
/// frames. Entirely synchronous and never blocks.
pub(super) fn dispatch_frame_in_worker(
    frame: Frame, streams: &mut HashMap<u32, StreamState>,
    pending_replies: &mut HashMap<u32, oneshot::Sender<Result<(), Error>>>,
    cmd_tx: &mpsc::Sender<MuxCommand>, window_tx: &mpsc::Sender<MuxCommand>,
    initial_window_size: u32,
) {
    match frame {
        Frame::Data {
            stream_id,
            payload,
            fin,
        } => {
            if !payload.is_empty() {
                let payload_len = payload.len() as u64;

                // session-level recv window is tracked by the reader (not
                // here).
                let mut remove = false;

                if let Some(state) = streams.get_mut(&stream_id) {
                    // Only send data if the data_tx is still open (not
                    // half-closed)
                    if let Some(overflow) = &state.overflow {
                        remove = !overflow.push(payload, initial_window_size);
                    } else if let Some(data_tx) = &state.data_tx {
                        match data_tx.try_send(payload) {
                            Ok(()) => {
                                // track consumed bytes since last per-stream
                                // WINDOW_UPDATE.
                                state.consumed_since_update += payload_len;
                                if state.consumed_since_update >= (initial_window_size / 2) as u64 {
                                    let delta = state.consumed_since_update as u32;
                                    // only reset on success; if the channel is
                                    // full,
                                    // accumulate and retry on the next DATA
                                    // frame.
                                    if window_tx
                                        .try_send(MuxCommand::EncodeWindowUpdate {
                                            stream_id,
                                            delta,
                                        })
                                        .is_ok()
                                    {
                                        state.consumed_since_update = 0;
                                    }
                                }
                            }
                            Err(mpsc::error::TrySendError::Full(payload)) => {
                                // on buffer-full: queue the payload instead of
                                // dropping it. Queued bytes are only
                                // acknowledged once the consumer makes room,
                                // so the peer pauses once the recv window is
                                // used up, and a peer that goes past it gets
                                // RST_STREAM.
                                tracing::debug!(
                                    stream_id,
                                    "SPDY stream buffer full, queueing until the consumer reads"
                                );
                                let overflow = Overflow::spawn(
                                    stream_id,
                                    data_tx.clone(),
                                    window_tx.clone(),
                                    initial_window_size,
                                );
                                remove = !overflow.push(payload, initial_window_size);
                                state.overflow = Some(overflow);
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                remove = true;
                            }
                        }
                    }
                    // if data_tx is None (half-closed), silently ignore. The
                    // stream entry is kept for WINDOW_UPDATE processing.
                } else {
                    // trace level: routinely fires during connection teardown
                    // when late DATA frames arrive for
                    // streams we've already closed.
                    // the RST_STREAM response is correct per SPDY spec; only
                    // the log noise is undesirable at
                    // DEBUG.
                    tracing::trace!(
                        stream_id,
                        "SPDY DATA for unknown stream, sending RST_STREAM"
                    );
                    let _ = cmd_tx.try_send(MuxCommand::CloseStream {
                        stream_id,
                        status: RST_STATUS_INVALID_STREAM,
                    });
                }

                if remove {
                    // poison the send window so a pending or later write on
                    // the reset stream returns BrokenPipe.
                    if let Some(state) = streams.remove(&stream_id) {
                        state.send_window.close();
                    }
                    let _ = cmd_tx.try_send(MuxCommand::CloseStream {
                        stream_id,
                        status: RST_STATUS_FLOW_CONTROL,
                    });
                    return;
                }
            }

            // half-close: remote FIN means peer is done sending. Close our data
            // Sender so the consumer reads EOF, but keep the stream
            // entry alive for outgoing WINDOW_UPDATE processing.
            // Full cleanup happens when StreamGuard fires Close.
            if fin {
                if let Some(state) = streams.get_mut(&stream_id) {
                    tracing::debug!(stream_id, "SPDY DATA FIN received, half-closing read side");
                    state.send_window.mark_read_fin();
                    state.data_tx = None;
                    // the forwarder delivers what is queued, then drops its
                    // sender, so the consumer reads every byte before EOF.
                    state.overflow = None;
                }
            }
        }
        Frame::SynReply {
            stream_id,
            headers,
            fin,
        } => {
            tracing::debug!(
                stream_id,
                num_headers = headers.len(),
                fin,
                "SPDY SYN_REPLY received"
            );
            if let Some(reply_tx) = pending_replies.remove(&stream_id) {
                let _ = reply_tx.send(Ok(()));
            } else if !streams.contains_key(&stream_id) {
                let _ = cmd_tx.try_send(MuxCommand::CloseStream {
                    stream_id,
                    status: RST_STATUS_INVALID_STREAM,
                });
            }
            // half-close on SYN_REPLY with FIN
            if fin {
                if let Some(state) = streams.get_mut(&stream_id) {
                    state.send_window.mark_read_fin();
                    state.data_tx = None;
                }
            }
        }
        Frame::RstStream { stream_id, status } => {
            // poison the send window so any in-progress poll_write on this
            // stream returns BrokenPipe immediately. Critical for the
            // no-SYN_REPLY-wait path: if the server rejects the stream
            // via RST_STREAM, the caller learns through the poisoned window,
            // not through an awaited oneshot.
            tracing::debug!(stream_id, status, "SPDY RST_STREAM received");
            if let Some(state) = streams.remove(&stream_id) {
                state.send_window.close();
            }
            if let Some(reply_tx) = pending_replies.remove(&stream_id) {
                let _ = reply_tx.send(Err(Error::StreamReset(stream_id, status)));
            }
        }
        Frame::WindowUpdate {
            stream_id,
            delta_window_size,
        } => {
            // only per-stream WINDOW_UPDATEs reach workers (stream_id == 0
            // is handled by the reader directly).
            if let Some(state) = streams.get(&stream_id) {
                state.send_window.replenish(delta_window_size);
            }
            // else: stream already closed, harmless.
        }
        // other frame types should not reach workers.
        _ => {}
    }
}

pub(super) fn apply_registration(
    reg: StreamRegistration, streams: &mut HashMap<u32, StreamState>,
    pending_replies: &mut HashMap<u32, oneshot::Sender<Result<(), Error>>>,
    cmd_tx: &mpsc::Sender<MuxCommand>,
) {
    match reg {
        StreamRegistration::Open {
            stream_id,
            data_tx,
            reply_tx,
            send_window,
        } => {
            streams.insert(
                stream_id,
                StreamState {
                    data_tx: Some(data_tx),
                    send_window,
                    consumed_since_update: 0,
                    overflow: None,
                },
            );
            pending_replies.insert(stream_id, reply_tx);
        }
        StreamRegistration::Close { stream_id } => {
            if let Some(state) = streams.remove(&stream_id) {
                state.send_window.close();
            }
            pending_replies.remove(&stream_id);
        }
        StreamRegistration::SettingsWindowDelta { delta } => {
            for state in streams.values() {
                state.send_window.apply_delta(delta);
            }
        }
        StreamRegistration::GoAway {
            last_good_stream_id,
            status,
        } => {
            // clean up streams with id > last_good_stream_id in this shard.
            let bad_ids: Vec<u32> = streams
                .keys()
                .filter(|&&id| id > last_good_stream_id)
                .copied()
                .collect();

            for id in bad_ids {
                if let Some(state) = streams.remove(&id) {
                    state.send_window.close();
                }
                if let Some(reply_tx) = pending_replies.remove(&id) {
                    let _ = reply_tx.send(Err(Error::GoAway {
                        last_good_stream_id,
                        status,
                    }));
                }
                let _ = cmd_tx.try_send(MuxCommand::CloseStream {
                    stream_id: id,
                    status: RST_STATUS_CANCEL,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn flow_control_reset_closes_send_window() {
        let (data_tx, _data_rx) = mpsc::channel::<Bytes>(1);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<MuxCommand>(8);
        let (window_tx, _window_rx) = mpsc::channel::<MuxCommand>(8);
        let send_window = Arc::new(SendWindow::new(16));
        let mut streams = HashMap::new();
        streams.insert(
            1,
            StreamState {
                data_tx: Some(data_tx),
                send_window: Arc::clone(&send_window),
                consumed_since_update: 0,
                overflow: None,
            },
        );
        let mut pending_replies = HashMap::new();
        for len in [4, 64] {
            dispatch_frame_in_worker(
                Frame::Data {
                    stream_id: 1,
                    payload: Bytes::from(vec![0u8; len]),
                    fin: false,
                },
                &mut streams,
                &mut pending_replies,
                &cmd_tx,
                &window_tx,
                16,
            );
        }

        assert!(matches!(
            cmd_rx.try_recv(),
            Ok(MuxCommand::CloseStream {
                stream_id: 1,
                status: RST_STATUS_FLOW_CONTROL
            })
        ));
        assert!(!streams.contains_key(&1));
        assert!(
            send_window.is_closed(),
            "stream reset for flow control, send window still open"
        );
    }
}
