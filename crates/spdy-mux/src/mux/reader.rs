use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool,
    AtomicU32,
    Ordering,
};
use std::time::Duration;

use bytes::{
    Bytes,
    BytesMut,
};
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
    FRAME_WORKERS,
    RST_STATUS_FLOW_CONTROL,
    RST_STATUS_REFUSED_STREAM,
};
use crate::codec::{
    Frame,
    SpdyCodec,
};
use crate::error::Error;
use crate::transport::{
    WsFrameReader,
    WsMessage,
};

/// Outgoing frame size after a peer advertises `peer` through SETTINGS id 5.
///
/// The peer can only lower it below `configured`. Values that leave no room
/// for a DATA payload past the 8-byte header are ignored so writes never stall.
const fn outgoing_max_frame_size(configured: u32, peer: u32) -> u32 {
    if peer <= 8 || peer > configured {
        configured
    } else {
        peer
    }
}

/// Value-only configuration for the reader task.
#[derive(Clone, Copy)]
pub(super) struct ReaderConfig {
    pub initial_window_size: u32,
    pub idle_timeout: Duration,
    pub ping_timeout: Duration,
    pub configured_max_frame_size: u32,
}

/// Clone-able shared channel handles for the reader.
#[derive(Clone)]
pub(super) struct ReaderChannels {
    pub control_tx: mpsc::Sender<MuxCommand>,
    /// Dedicated channel for WINDOW_UPDATE commands. Never contends with
    /// PING/PONG/RST_STREAM/CloseStream traffic on control_tx.
    pub window_tx: mpsc::Sender<MuxCommand>,
    pub frame_txs: [mpsc::Sender<Frame>; FRAME_WORKERS],
    pub reg_txs: Arc<[mpsc::Sender<StreamRegistration>; FRAME_WORKERS]>,
    pub close_reg_txs: Arc<[mpsc::Sender<StreamRegistration>; FRAME_WORKERS]>,
}

/// Clone-able Arc-wrapped shared state for the reader.
#[derive(Clone)]
pub(super) struct ReaderSharedState {
    pub cancel: CancellationToken,
    pub peer_initial_window: Arc<AtomicU32>,
    pub peer_max_concurrent: Arc<AtomicU32>,
    pub goaway_received: Arc<AtomicBool>,
    pub session_send_window: Arc<SendWindow>,
    pub max_frame_size: Arc<AtomicU32>,
}

/// Owned runtime pieces for the reader task.
pub(super) struct ReaderParts<R: WsFrameReader> {
    pub ws_read: R,
    pub channels: ReaderChannels,
    pub shared: ReaderSharedState,
    pub ping_ready: Option<oneshot::Sender<Result<(), Error>>>,
}

/// Context passed to `route_frame` to avoid long parameter lists.
pub(super) struct ReaderContext<'a> {
    pub config: ReaderConfig,
    pub channels: &'a ReaderChannels,
    pub shared: &'a ReaderSharedState,
    pub waiting_ping_ready: &'a mut Option<oneshot::Sender<Result<(), Error>>>,
    pub session_recv_consumed: &'a mut u64,
}

/// Reads WebSocket frames, decodes them through the SPDY codec (decompressor
/// half), and routes stream-keyed frames to the appropriate frame worker.
/// Handles session-level frames (PING, SETTINGS, GOAWAY, session
/// WINDOW_UPDATE) inline.
///
/// Sends control commands (PING responses, WINDOW_UPDATE, CloseStream for
/// rejected streams) to `control_tx` so the writer processes them first.
///
/// Generic over the transport reader via [`WsFrameReader`] to decouple SPDY
/// framing from the concrete WebSocket implementation.
pub(super) async fn run_reader<R: WsFrameReader>(parts: ReaderParts<R>, config: ReaderConfig) {
    let ReaderParts {
        mut ws_read,
        channels,
        shared,
        ping_ready,
    } = parts;

    let mut codec = SpdyCodec::with_max_frame_size(config.configured_max_frame_size);
    let mut frame_buf = BytesMut::with_capacity(16 * 1024);
    // payload bytes of a rejected frame still to arrive from the transport
    let mut skip_remaining = 0usize;
    let mut waiting_ping_ready = ping_ready;

    // session-level recv window tracking
    let mut session_recv_consumed: u64 = 0;

    // idle timeout tracking
    let idle_timeout = config.idle_timeout;
    let ping_timeout = config.ping_timeout;
    let mut last_frame_time = tokio::time::Instant::now();
    let mut idle_ping_sent = false;
    let mut idle_probe_sent_at: Option<tokio::time::Instant> = None;

    loop {
        // compute timeout for idle detection
        let time_since_last = last_frame_time.elapsed();
        let idle_remaining = idle_timeout.saturating_sub(time_since_last);

        let probe_deadline = idle_probe_sent_at.map(|sent_at| sent_at + ping_timeout);

        tokio::select! {
            biased;

            () = shared.cancel.cancelled() => {
                tracing::debug!("SPDY reader: cancelled");
                break;
            }

            // idle timeout fires: send a probe PING
            () = tokio::time::sleep(idle_remaining), if !idle_ping_sent && idle_probe_sent_at.is_none() => {
                tracing::debug!("SPDY reader: idle timeout ({idle_timeout:?}), sending probe PING");
                let _ = channels.control_tx.try_send(MuxCommand::EncodePing { id: 0xFFFF_FFFD });
                idle_ping_sent = true;
                idle_probe_sent_at = Some(tokio::time::Instant::now());
            }

            msg = ws_read.read_message() => {
                match msg {
                    Some(Ok(WsMessage::Binary(payload))) => {
                        // any frame received resets idle tracking
                        last_frame_time = tokio::time::Instant::now();
                        idle_ping_sent = false;
                        idle_probe_sent_at = None;

                        tracing::trace!(
                            len = payload.len(),
                            "SPDY reader: received WS binary message"
                        );
                        // drop the tail of a rejected oversized frame
                        let skip = skip_remaining.min(payload.len());
                        skip_remaining -= skip;
                        append_message(&mut frame_buf, payload.slice(skip..));

                        let mut should_break = false;
                        while frame_buf.len() >= 8 {
                            match codec.decode_frame(&mut frame_buf) {
                                Ok(Some(frame)) => {
                                    let mut ctx = ReaderContext {
                                        config,
                                        channels: &channels,
                                        shared: &shared,
                                        waiting_ping_ready: &mut waiting_ping_ready,
                                        session_recv_consumed: &mut session_recv_consumed,
                                    };
                                    if route_frame(frame, &mut ctx).await.is_err() {
                                        should_break = true;
                                        break;
                                    }
                                }
                                Ok(None) => break,
                                Err(Error::FrameTooLarge { stream_id, size, max }) => {
                                    tracing::warn!(
                                        stream_id,
                                        size,
                                        max,
                                        "SPDY reader: incoming frame too large, RST_STREAM"
                                    );
                                    let _ = channels.control_tx.try_send(MuxCommand::CloseStream {
                                        stream_id,
                                        status: RST_STATUS_FLOW_CONTROL,
                                    });
                                    if frame_buf.len() >= 8 {
                                        let flags_len = u32::from_be_bytes([
                                            frame_buf[4], frame_buf[5],
                                            frame_buf[6], frame_buf[7],
                                        ]);
                                        let payload_len = (flags_len & 0x00FF_FFFF) as usize;
                                        let total = 8 + payload_len;
                                        if frame_buf.len() >= total {
                                            let _ = frame_buf.split_to(total);
                                        } else {
                                            skip_remaining = total - frame_buf.len();
                                            frame_buf.clear();
                                            break;
                                        }
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!("SPDY decode error: {e}");
                                    should_break = true;
                                    break;
                                }
                            }
                        }
                        if should_break {
                            break;
                        }
                    }
                    Some(Ok(WsMessage::Ping(p))) => {
                        last_frame_time = tokio::time::Instant::now();
                        idle_ping_sent = false;
                        idle_probe_sent_at = None;
                        let _ = channels.control_tx.try_send(MuxCommand::SendWsPong { payload: p });
                    }
                    Some(Ok(WsMessage::Close)) | None => {
                        tracing::debug!("SPDY reader: WebSocket closed");
                        break;
                    }
                    Some(Err(e)) => {
                        tracing::warn!("SPDY reader: WebSocket error: {e}");
                        break;
                    }
                }
            }

            // the probe PING went unanswered: nothing was received since it
            // was sent, so the peer is gone even if the socket still takes writes
            () = tokio::time::sleep_until(probe_deadline.unwrap_or_else(tokio::time::Instant::now)), if probe_deadline.is_some() => {
                tracing::warn!("SPDY reader: ping timeout after {ping_timeout:?}, tearing down");
                break;
            }
        }
    }

    shared.cancel.cancel();
    // workers handle their own cleanup (pending_replies + send_windows)
    // when their frame_rx / reg_rx channels close (triggered by cancel
    // or by this function dropping frame_txs).
}

/// Hands a stream-keyed frame to its worker, waiting while the worker queue
/// is full. The reader stops decoding meanwhile, so the transport applies
/// backpressure to the peer instead of the frame being dropped. Workers
/// never block on the reader, so the wait ends once the worker catches up.
/// Fails once the session is cancelled or the worker is gone.
async fn send_to_worker(
    ctx: &ReaderContext<'_>, stream_id: u32, frame: Frame,
) -> Result<(), Error> {
    let worker = (stream_id % FRAME_WORKERS as u32) as usize;
    tokio::select! {
        biased;
        () = ctx.shared.cancel.cancelled() => Err(Error::MuxClosed),
        sent = ctx.channels.frame_txs[worker].send(frame) => {
            sent.map_err(|_| Error::MuxClosed)
        }
    }
}

/// Routes a decoded SPDY frame. Handles session-level frames inline and
/// dispatches stream-keyed frames to the appropriate worker. Sends control
/// commands to `control_tx` for priority processing by the writer.
pub(super) async fn route_frame(frame: Frame, ctx: &mut ReaderContext<'_>) -> Result<(), Error> {
    match frame {
        Frame::Data {
            stream_id,
            ref payload,
            ..
        } => {
            // session-level recv window tracking (reader-owned)
            if !payload.is_empty() {
                let payload_len = payload.len() as u64;
                *ctx.session_recv_consumed += payload_len;
                if *ctx.session_recv_consumed >= (ctx.config.initial_window_size / 2) as u64 {
                    let delta = *ctx.session_recv_consumed as u32;
                    // only reset the counter on successful send. If the channel
                    // is full, the accumulated bytes carry over to the next
                    // DATA frame and we retry then.
                    // WINDOW_UPDATE deltas are additive, so
                    // accumulating across tries is safe. Resetting on
                    // failure causes the peer's view of our recv window to
                    // drift monotonically toward zero, the
                    // root cause of the 45s stall.
                    if ctx
                        .channels
                        .window_tx
                        .try_send(MuxCommand::EncodeWindowUpdate {
                            stream_id: 0, // session-level
                            delta,
                        })
                        .is_ok()
                    {
                        *ctx.session_recv_consumed = 0;
                    }
                }
            }
            send_to_worker(ctx, stream_id, frame).await?;
        }
        Frame::SynReply { stream_id, .. } | Frame::RstStream { stream_id, .. } => {
            send_to_worker(ctx, stream_id, frame).await?;
        }
        Frame::WindowUpdate {
            stream_id,
            delta_window_size,
        } => {
            if stream_id == 0 {
                // session-level WINDOW_UPDATE: handle inline
                ctx.shared.session_send_window.replenish(delta_window_size);
            } else {
                // per-stream WINDOW_UPDATE: route to worker. Dropping it
                // would lose send credit the peer already granted.
                send_to_worker(
                    ctx,
                    stream_id,
                    Frame::WindowUpdate {
                        stream_id,
                        delta_window_size,
                    },
                )
                .await?;
            }
        }

        Frame::Ping { id } => {
            if let Some(tx) = ctx.waiting_ping_ready.take() {
                tracing::debug!(id, "SPDY reader: initial PING response received");
                let _ = tx.send(Ok(()));
            } else if id % 2 == 0 {
                // server-initiated PING (even ID): respond via control channel.
                let _ = ctx
                    .channels
                    .control_tx
                    .try_send(MuxCommand::EncodePing { id });
            }
            // else: response to our keepalive ping (odd ID). Idle tracking
            // already reset by the caller since any frame resets idle timer.
        }
        Frame::GoAway {
            last_good_stream_id,
            status,
        } => {
            tracing::warn!(last_good_stream_id, status, "SPDY GOAWAY received");

            // set flag to stop accepting new streams.
            ctx.shared.goaway_received.store(true, Ordering::Release);

            // broadcast GoAway to all workers via close_reg channels
            // (GoAway is a teardown event, not an open event).
            for close_reg_tx in ctx.channels.close_reg_txs.iter() {
                let _ = close_reg_tx.try_send(StreamRegistration::GoAway {
                    last_good_stream_id,
                    status,
                });
            }
        }
        Frame::SynStream {
            stream_id,
            headers,
            fin,
        } => {
            // server-initiated stream: port-forwarding doesn't accept these.
            tracing::debug!(
                stream_id,
                num_headers = headers.len(),
                fin,
                "SPDY server-initiated SynStream rejected (not supported for port-forward)"
            );
            let _ = ctx.channels.control_tx.try_send(MuxCommand::CloseStream {
                stream_id,
                status: RST_STATUS_REFUSED_STREAM,
            });
        }
        Frame::Settings {
            initial_window_size,
            max_concurrent_streams,
            max_frame_size,
        } => {
            // honor INITIAL_WINDOW_SIZE: broadcast delta to all workers
            if let Some(new_size) = initial_window_size {
                let old_size = ctx
                    .shared
                    .peer_initial_window
                    .swap(new_size, Ordering::AcqRel);
                let delta = new_size as i64 - old_size as i64;
                if delta != 0 {
                    tracing::debug!(
                        old_size,
                        new_size,
                        delta,
                        "SPDY SETTINGS: broadcasting window delta to workers"
                    );
                    for reg_tx in ctx.channels.reg_txs.iter() {
                        let _ = reg_tx.try_send(StreamRegistration::SettingsWindowDelta { delta });
                    }
                }
            }

            // honor MAX_CONCURRENT_STREAMS
            if let Some(max) = max_concurrent_streams {
                tracing::debug!(
                    max_concurrent_streams = max,
                    "SPDY SETTINGS: peer updated MAX_CONCURRENT_STREAMS"
                );
                ctx.shared.peer_max_concurrent.store(max, Ordering::Release);
            }

            // a peer MAX_FRAME_SIZE may only lower the outgoing frame size; the
            // incoming limit always stays at the configured value
            if let Some(mfs) = max_frame_size {
                let outgoing = outgoing_max_frame_size(ctx.config.configured_max_frame_size, mfs);
                tracing::debug!(
                    peer_max_frame_size = mfs,
                    max_frame_size = outgoing,
                    "SPDY SETTINGS: peer updated MAX_FRAME_SIZE"
                );
                ctx.shared.max_frame_size.store(outgoing, Ordering::Release);
            }
        }
        Frame::Unknown => {}
    }
    Ok(())
}

/// Appends one transport message to the frame buffer. When no partial frame
/// is pending the message becomes the buffer, which avoids a copy when the
/// `Bytes` is uniquely owned.
fn append_message(frame_buf: &mut BytesMut, payload: Bytes) {
    if frame_buf.is_empty() {
        *frame_buf = BytesMut::from(payload);
    } else {
        frame_buf.extend_from_slice(&payload);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::SpdyCodec;

    fn decode_all(codec: &mut SpdyCodec, buf: &mut BytesMut) -> Vec<(u32, Vec<u8>)> {
        let mut out = Vec::new();
        while let Some(frame) = codec.decode_frame(buf).expect("decode error") {
            match frame {
                Frame::Data {
                    stream_id, payload, ..
                } => out.push((stream_id, payload.to_vec())),
                _ => panic!("expected Data frame"),
            }
        }
        out
    }

    #[test]
    fn append_message_reassembles_split_and_batched_frames() {
        let mut codec = SpdyCodec::with_max_frame_size(16_384);
        let a = codec.encode_data(1, b"first payload", false);
        let b = codec.encode_data(3, b"second", false);
        let c = codec.encode_data(5, b"third one", true);

        let mut frame_buf = BytesMut::new();
        let mut got = Vec::new();

        // one frame split across two messages
        let (head, tail) = a.split_at(11);
        append_message(&mut frame_buf, Bytes::copy_from_slice(head));
        got.extend(decode_all(&mut codec, &mut frame_buf));
        assert_eq!(got, Vec::new());
        append_message(&mut frame_buf, Bytes::copy_from_slice(tail));
        got.extend(decode_all(&mut codec, &mut frame_buf));

        // several frames in one message, ending with a partial one
        let mut batch = b;
        batch.extend_from_slice(&c);
        batch.extend_from_slice(&a[..5]);
        append_message(&mut frame_buf, Bytes::from(batch));
        got.extend(decode_all(&mut codec, &mut frame_buf));
        append_message(&mut frame_buf, Bytes::copy_from_slice(&a[5..]));
        got.extend(decode_all(&mut codec, &mut frame_buf));

        assert_eq!(frame_buf.len(), 0);
        assert_eq!(
            got,
            vec![
                (1, b"first payload".to_vec()),
                (3, b"second".to_vec()),
                (5, b"third one".to_vec()),
                (1, b"first payload".to_vec()),
            ]
        );
    }

    #[test]
    fn peer_max_frame_size_only_lowers_the_outgoing_limit() {
        assert_eq!(outgoing_max_frame_size(64, 1024 * 1024), 64);
        assert_eq!(outgoing_max_frame_size(64, 32), 32);
        assert_eq!(
            outgoing_max_frame_size(64, 0),
            64,
            "0 must not stall writes"
        );
        assert_eq!(outgoing_max_frame_size(64, 8), 64, "no room for a payload");
        assert_eq!(outgoing_max_frame_size(64, 9), 9);
    }
}
