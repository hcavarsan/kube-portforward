use bytes::{
    Bytes,
    BytesMut,
};
use flate2::{
    Compress,
    Decompress,
    FlushCompress,
    FlushDecompress,
    Status,
};

use crate::dictionary::SPDY_DICT;
use crate::error::Error;

const SPDY_VERSION: u16 = 0x8003;
const SYN_STREAM_TYPE: u16 = 0x0001;
const SYN_REPLY_TYPE: u16 = 0x0002;
const RST_STREAM_TYPE: u16 = 0x0003;
const SETTINGS_TYPE: u16 = 0x0004;
const PING_TYPE: u16 = 0x0006;
const GOAWAY_TYPE: u16 = 0x0007;
const WINDOW_UPDATE_TYPE: u16 = 0x0009;

const FLAG_FIN: u8 = 0x01;

pub(crate) const SETTINGS_INITIAL_WINDOW_SIZE: u32 = 7;
const SETTINGS_MAX_CONCURRENT_STREAMS: u32 = 4;

/// Upper bound on a control-frame payload. Control frames are exempt from
/// the negotiated DATA frame size, but they feed the header decompressor,
/// so they need their own ceiling.
const MAX_CONTROL_FRAME_SIZE: usize = 1 << 20;

/// Upper bound on a decompressed header block. Guards against a zlib bomb
/// inflating a small control frame into an unbounded buffer.
const MAX_HEADER_BLOCK_SIZE: usize = 1 << 20;

/// Decoded SPDY frame.
#[derive(Debug)]
pub(crate) enum Frame {
    SynStream {
        stream_id: u32,
        headers: Vec<(String, String)>,
        fin: bool,
    },
    SynReply {
        stream_id: u32,
        headers: Vec<(String, String)>,
        fin: bool,
    },
    Data {
        stream_id: u32,
        payload: Bytes,
        fin: bool,
    },
    RstStream {
        stream_id: u32,
        status: u32,
    },
    Ping {
        id: u32,
    },
    GoAway {
        last_good_stream_id: u32,
        status: u32,
    },
    WindowUpdate {
        stream_id: u32,
        delta_window_size: u32,
    },
    Settings {
        initial_window_size: Option<u32>,
        max_concurrent_streams: Option<u32>,
        max_frame_size: Option<u32>,
    },
    Unknown,
}

/// Stateful SPDY/3.1 codec that handles zlib-compressed header blocks.
///
/// The compressor and decompressor keep state across frames (flushed, not
/// reset between frames) per the SPDY spec.
pub(crate) struct SpdyCodec {
    compressor: Compress,
    decompressor: Decompress,
    compress_buf: Vec<u8>,
    dict_set_compress: bool,
    dict_set_decompress: bool,
    /// Max incoming frame payload size. Frames bigger than this get rejected.
    max_frame_size: u32,
}

impl SpdyCodec {
    pub(crate) fn with_max_frame_size(max_frame_size: u32) -> Self {
        Self {
            compressor: Compress::new(flate2::Compression::best(), true),
            decompressor: Decompress::new(true),
            compress_buf: Vec::with_capacity(4096),
            dict_set_compress: false,
            dict_set_decompress: false,
            max_frame_size,
        }
    }

    /// Updates the max frame size (e.g. after getting peer SETTINGS).
    pub(crate) const fn set_max_frame_size(&mut self, size: u32) {
        self.max_frame_size = size;
    }

    /// Encodes a SYN_STREAM control frame.
    ///
    /// Priority is set to 0 for all port-forward streams.
    /// If you need different priorities later, swap the writer's
    /// cmd_tx for a priority queue.
    pub(crate) fn encode_syn_stream(
        &mut self, stream_id: u32, headers: &[(String, String)], fin: bool,
    ) -> Result<Vec<u8>, Error> {
        self.encode_syn_stream_with_priority(stream_id, headers, fin, 0)
    }

    /// Encodes a SYN_STREAM control frame with configurable priority (0-7,
    /// lower = higher priority).
    pub(crate) fn encode_syn_stream_with_priority(
        &mut self, stream_id: u32, headers: &[(String, String)], fin: bool, priority: u8,
    ) -> Result<Vec<u8>, Error> {
        let compressed_headers = self.compress_headers(headers)?;

        // SYN_STREAM payload: stream_id(4) + assoc_id(4) + priority(1) +
        // slot(1) + headers
        let payload_len = 10 + compressed_headers.len();
        let mut frame = Vec::with_capacity(8 + payload_len);

        // control frame header
        frame.extend_from_slice(&SPDY_VERSION.to_be_bytes());
        frame.extend_from_slice(&SYN_STREAM_TYPE.to_be_bytes());
        let flags_len = ((if fin { FLAG_FIN } else { 0 } as u32) << 24) | (payload_len as u32);
        frame.extend_from_slice(&flags_len.to_be_bytes());

        // SYN_STREAM payload
        frame.extend_from_slice(&stream_id.to_be_bytes());
        frame.extend_from_slice(&0u32.to_be_bytes()); // associated stream ID
        frame.push((priority & 0x07) << 5); // priority in top 3 bits
        frame.push(0); // slot
        frame.extend_from_slice(&compressed_headers);

        Ok(frame)
    }

    /// Encodes a DATA frame. Doesn't split; the caller must make sure the
    /// payload fits in max_frame_size (see `split_data_frames`).
    pub(crate) fn encode_data(&self, stream_id: u32, payload: &[u8], fin: bool) -> Vec<u8> {
        let mut frame = Vec::with_capacity(8 + payload.len());

        // data frame: stream_id with MSB=0
        frame.extend_from_slice(&(stream_id & 0x7FFF_FFFF).to_be_bytes());
        let flags_len = ((if fin { FLAG_FIN } else { 0 } as u32) << 24) | (payload.len() as u32);
        frame.extend_from_slice(&flags_len.to_be_bytes());
        frame.extend_from_slice(payload);

        frame
    }

    /// Encodes a RST_STREAM control frame.
    pub(crate) fn encode_rst_stream(&self, stream_id: u32, status: u32) -> Vec<u8> {
        let mut frame = Vec::with_capacity(16);

        frame.extend_from_slice(&SPDY_VERSION.to_be_bytes());
        frame.extend_from_slice(&RST_STREAM_TYPE.to_be_bytes());
        // flags=0, length=8
        frame.extend_from_slice(&8u32.to_be_bytes());
        frame.extend_from_slice(&stream_id.to_be_bytes());
        frame.extend_from_slice(&status.to_be_bytes());

        frame
    }

    /// Encodes a PING frame.
    pub(crate) fn encode_ping(&self, id: u32) -> Vec<u8> {
        let mut frame = Vec::with_capacity(12);

        frame.extend_from_slice(&SPDY_VERSION.to_be_bytes());
        frame.extend_from_slice(&PING_TYPE.to_be_bytes());
        // flags=0, length=4
        frame.extend_from_slice(&4u32.to_be_bytes());
        frame.extend_from_slice(&id.to_be_bytes());

        frame
    }

    /// Encodes a WINDOW_UPDATE control frame.
    pub(crate) fn encode_window_update(&self, stream_id: u32, delta: u32) -> Vec<u8> {
        let mut frame = Vec::with_capacity(16);

        frame.extend_from_slice(&SPDY_VERSION.to_be_bytes());
        frame.extend_from_slice(&WINDOW_UPDATE_TYPE.to_be_bytes());
        // flags=0, length=8
        frame.extend_from_slice(&8u32.to_be_bytes());
        frame.extend_from_slice(&stream_id.to_be_bytes());
        frame.extend_from_slice(&delta.to_be_bytes());

        frame
    }

    /// Encodes a GOAWAY control frame.
    pub(crate) fn encode_goaway(&self, last_good_stream_id: u32, status: u32) -> Vec<u8> {
        let mut frame = Vec::with_capacity(16);

        frame.extend_from_slice(&SPDY_VERSION.to_be_bytes());
        frame.extend_from_slice(&GOAWAY_TYPE.to_be_bytes());
        // flags=0, length=8
        frame.extend_from_slice(&8u32.to_be_bytes());
        frame.extend_from_slice(&last_good_stream_id.to_be_bytes());
        frame.extend_from_slice(&status.to_be_bytes());

        frame
    }

    /// Encodes a SETTINGS control frame.
    ///
    /// SPDY/3.1 SETTINGS format:
    ///   4-byte entry count, then N entries of (flags:1 + id:3 + value:4) = 8
    /// bytes each.
    pub(crate) fn encode_settings(&self, entries: &[(u32, u32)]) -> Vec<u8> {
        let payload_len = 4 + entries.len() * 8;
        let mut frame = Vec::with_capacity(8 + payload_len);

        // control frame header
        frame.extend_from_slice(&SPDY_VERSION.to_be_bytes());
        frame.extend_from_slice(&SETTINGS_TYPE.to_be_bytes());
        // flags=0, length=payload_len
        frame.extend_from_slice(&(payload_len as u32).to_be_bytes());

        // entry count
        frame.extend_from_slice(&(entries.len() as u32).to_be_bytes());

        for &(id, value) in entries {
            // flags (1 byte) = 0, id (3 bytes, big-endian)
            frame.push(0); // flags
            let id_bytes = id.to_be_bytes();
            frame.extend_from_slice(&id_bytes[1..4]); // 3 bytes of id
            frame.extend_from_slice(&value.to_be_bytes());
        }

        frame
    }

    /// Tries to decode one SPDY frame from a `BytesMut` buffer.
    ///
    /// For DATA frames the payload is split off zero-copy via
    /// `BytesMut::split_to` + `freeze()`, so no extra allocation.
    ///
    /// Enforces `max_frame_size` on incoming payloads. Oversized frames
    /// return `Err(Error::FrameTooLarge { .. })`.
    ///
    /// Returns `Ok(Some(frame))` when a complete frame is ready (consumed
    /// bytes are removed from `buf`), `Ok(None)` when more data is needed,
    /// or `Err` on a protocol error.
    pub(crate) fn decode_frame(&mut self, buf: &mut BytesMut) -> Result<Option<Frame>, Error> {
        if buf.len() < 8 {
            return Ok(None);
        }

        let first_u16 = u16::from_be_bytes([buf[0], buf[1]]);
        let is_control = (first_u16 & 0x8000) != 0;

        let flags_len = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
        let flags = (flags_len >> 24) as u8;
        let payload_len = (flags_len & 0x00FF_FFFF) as usize;

        // DATA frames honour the negotiated limit; control frames carry
        // compressed header blocks and are bounded separately so a peer
        // cannot force a multi-megabyte inflate.
        let limit = if is_control {
            MAX_CONTROL_FRAME_SIZE
        } else {
            self.max_frame_size as usize
        };
        if payload_len > limit {
            let stream_id = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) & 0x7FFF_FFFF;
            return Err(Error::FrameTooLarge {
                stream_id,
                size: payload_len,
                max: limit as u32,
            });
        }

        let total = 8 + payload_len;
        if buf.len() < total {
            return Ok(None);
        }

        let frame = if is_control {
            let frame_type = u16::from_be_bytes([buf[2], buf[3]]);
            let header_and_payload = buf.split_to(total);
            let payload = &header_and_payload[8..];
            self.decode_control_frame(frame_type, flags, payload)?
        } else {
            let stream_id = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) & 0x7FFF_FFFF;
            let fin = (flags & FLAG_FIN) != 0;
            // split off the entire frame, then slice off the 8-byte header
            // to get a zero-copy Bytes handle to the payload.
            let mut frame_bytes = buf.split_to(total);
            let payload = frame_bytes.split_off(8).freeze();
            Frame::Data {
                stream_id,
                payload,
                fin,
            }
        };

        Ok(Some(frame))
    }

    fn decode_control_frame(
        &mut self, frame_type: u16, flags: u8, payload: &[u8],
    ) -> Result<Frame, Error> {
        match frame_type {
            SYN_STREAM_TYPE => {
                if payload.len() < 10 {
                    return Err(Error::InvalidFrame("SYN_STREAM payload too short"));
                }
                let stream_id =
                    u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                let headers = self.decompress_headers(&payload[10..])?;
                Ok(Frame::SynStream {
                    stream_id,
                    headers,
                    fin: (flags & FLAG_FIN) != 0,
                })
            }
            SYN_REPLY_TYPE => {
                if payload.len() < 4 {
                    return Err(Error::InvalidFrame("SYN_REPLY payload too short"));
                }
                let stream_id =
                    u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                let headers = self.decompress_headers(&payload[4..])?;
                Ok(Frame::SynReply {
                    stream_id,
                    headers,
                    fin: (flags & FLAG_FIN) != 0,
                })
            }
            RST_STREAM_TYPE => {
                if payload.len() < 8 {
                    return Err(Error::InvalidFrame("RST_STREAM payload too short"));
                }
                let stream_id =
                    u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                let status = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
                Ok(Frame::RstStream { stream_id, status })
            }
            PING_TYPE => {
                if payload.len() < 4 {
                    return Err(Error::InvalidFrame("PING payload too short"));
                }
                let id = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                Ok(Frame::Ping { id })
            }
            GOAWAY_TYPE => {
                if payload.len() < 8 {
                    return Err(Error::InvalidFrame("GOAWAY payload too short"));
                }
                let last_good_stream_id =
                    u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                let status = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
                Ok(Frame::GoAway {
                    last_good_stream_id,
                    status,
                })
            }
            SETTINGS_TYPE => {
                // SPDY/3.1 SETTINGS: 4-byte entry count, then N entries
                // of (flags:1 + id:3 + value:4) = 8 bytes each.
                let mut initial_window_size = None;
                let mut max_concurrent_streams = None;
                let mut max_frame_size = None;
                if payload.len() >= 4 {
                    let num_entries =
                        u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]])
                            as usize;
                    let mut offset = 4;
                    for _ in 0..num_entries {
                        if offset + 8 > payload.len() {
                            break;
                        }
                        // id is in bytes [offset+1..offset+4] (3 bytes,
                        // big-endian, first byte is
                        // flags per SPDY/3.1 spec)
                        let id = u32::from_be_bytes([
                            0,
                            payload[offset + 1],
                            payload[offset + 2],
                            payload[offset + 3],
                        ]);
                        let value = u32::from_be_bytes([
                            payload[offset + 4],
                            payload[offset + 5],
                            payload[offset + 6],
                            payload[offset + 7],
                        ]);
                        match id {
                            SETTINGS_INITIAL_WINDOW_SIZE => {
                                initial_window_size = Some(value);
                            }
                            SETTINGS_MAX_CONCURRENT_STREAMS => {
                                max_concurrent_streams = Some(value);
                            }
                            // non-standard: some peers advertise max frame size
                            // as setting id 5. SPDY/3.1 itself defines settings
                            // 1-4 and 7-8; id 5 is left for peer-specific
                            // extensions.
                            5 => {
                                max_frame_size = Some(value);
                            }
                            _ => {}
                        }
                        offset += 8;
                    }
                }
                Ok(Frame::Settings {
                    initial_window_size,
                    max_concurrent_streams,
                    max_frame_size,
                })
            }
            WINDOW_UPDATE_TYPE => {
                if payload.len() < 8 {
                    return Err(Error::InvalidFrame("WINDOW_UPDATE payload too short"));
                }
                let stream_id =
                    u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                let delta = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
                Ok(Frame::WindowUpdate {
                    stream_id,
                    delta_window_size: delta,
                })
            }
            _ => Ok(Frame::Unknown),
        }
    }

    /// Compresses a header block using the stateful zlib compressor with the
    /// SPDY dictionary. Header names get lowercased to match the SPDY/3.1
    /// spec; receivers reject frames with uppercase header names.
    fn compress_headers(&mut self, headers: &[(String, String)]) -> Result<Vec<u8>, Error> {
        // build uncompressed header block (names must be lowercased)
        let mut block = Vec::new();
        let num_headers = headers.len() as u32;
        block.extend_from_slice(&num_headers.to_be_bytes());
        for (name, value) in headers {
            let lower_name = name.to_ascii_lowercase();
            block.extend_from_slice(&(lower_name.len() as u32).to_be_bytes());
            block.extend_from_slice(lower_name.as_bytes());
            block.extend_from_slice(&(value.len() as u32).to_be_bytes());
            block.extend_from_slice(value.as_bytes());
        }

        // set dictionary on first use
        if !self.dict_set_compress {
            self.compressor
                .set_dictionary(SPDY_DICT)
                .map_err(|e| Error::Compression(e.to_string()))?;
            self.dict_set_compress = true;
        }

        // compress with SyncFlush (not full reset)
        self.compress_buf.clear();
        self.compress_buf.resize(block.len() + 512, 0);

        let mut total_in = 0;
        let mut total_out = 0;

        loop {
            let before_in = self.compressor.total_in() as usize;
            let before_out = self.compressor.total_out() as usize;

            let status = self
                .compressor
                .compress(
                    &block[total_in..],
                    &mut self.compress_buf[total_out..],
                    FlushCompress::Sync,
                )
                .map_err(|e| Error::Compression(e.to_string()))?;

            let consumed = self.compressor.total_in() as usize - before_in;
            let produced = self.compressor.total_out() as usize - before_out;
            total_in += consumed;
            total_out += produced;

            match status {
                Status::Ok | Status::BufError => {
                    if total_in >= block.len() && produced == 0 {
                        break;
                    }
                    // need more output space
                    if total_out >= self.compress_buf.len().saturating_sub(64) {
                        self.compress_buf.resize(self.compress_buf.len() * 2, 0);
                    }
                }
                Status::StreamEnd => break,
            }
        }

        Ok(self.compress_buf[..total_out].to_vec())
    }

    /// Decompresses a header block using the stateful zlib decompressor with
    /// SPDY dictionary.
    fn decompress_headers(&mut self, compressed: &[u8]) -> Result<Vec<(String, String)>, Error> {
        if compressed.is_empty() {
            return Ok(Vec::new());
        }

        let mut output = vec![0u8; (compressed.len() * 4 + 1024).min(MAX_HEADER_BLOCK_SIZE)];

        // track absolute positions via the decompressor's counters.
        let base_in = self.decompressor.total_in() as usize;
        let base_out = self.decompressor.total_out() as usize;

        loop {
            let cur_in = self.decompressor.total_in() as usize - base_in;
            let cur_out = self.decompressor.total_out() as usize - base_out;

            if cur_out >= output.len().saturating_sub(256) {
                grow_header_buffer(&mut output)?;
            }

            let decompress_status = self.decompressor.decompress(
                &compressed[cur_in..],
                &mut output[cur_out..],
                FlushDecompress::Sync,
            );

            match decompress_status {
                Ok(status) => {
                    let new_in = self.decompressor.total_in() as usize - base_in;
                    let new_out = self.decompressor.total_out() as usize - base_out;
                    let produced = new_out - cur_out;

                    match status {
                        Status::Ok => {
                            if new_in >= compressed.len() && produced == 0 {
                                return parse_header_block(&output[..new_out]);
                            }
                        }
                        Status::BufError => {
                            if new_in >= compressed.len() {
                                return parse_header_block(&output[..new_out]);
                            }
                            grow_header_buffer(&mut output)?;
                        }
                        Status::StreamEnd => {
                            return parse_header_block(&output[..new_out]);
                        }
                    }
                }
                Err(e) => {
                    // flate2 signals "need dictionary" via DecompressError.
                    if e.needs_dictionary().is_some() && !self.dict_set_decompress {
                        self.decompressor
                            .set_dictionary(SPDY_DICT)
                            .map_err(|e| Error::Compression(e.to_string()))?;
                        self.dict_set_decompress = true;
                        // continue the loop; retry decompression from where we
                        // left off.
                    } else {
                        return Err(Error::Compression(e.to_string()));
                    }
                }
            }
        }
    }
}

/// Parses an uncompressed SPDY header block into name/value pairs.
fn parse_header_block(block_bytes: &[u8]) -> Result<Vec<(String, String)>, Error> {
    if block_bytes.len() < 4 {
        return Err(Error::InvalidFrame("header block too short"));
    }

    let num_headers = u32::from_be_bytes([
        block_bytes[0],
        block_bytes[1],
        block_bytes[2],
        block_bytes[3],
    ]) as usize;
    if num_headers > (block_bytes.len() - 4) / 8 {
        return Err(Error::InvalidFrame("header count exceeds header block"));
    }
    let mut headers = Vec::with_capacity(num_headers);
    let mut offset = 4;

    for _ in 0..num_headers {
        if offset + 4 > block_bytes.len() {
            return Err(Error::InvalidFrame("header block truncated at name length"));
        }
        let name_len = u32::from_be_bytes([
            block_bytes[offset],
            block_bytes[offset + 1],
            block_bytes[offset + 2],
            block_bytes[offset + 3],
        ]) as usize;
        offset += 4;

        if offset + name_len > block_bytes.len() {
            return Err(Error::InvalidFrame("header block truncated at name"));
        }
        let name = String::from_utf8_lossy(&block_bytes[offset..offset + name_len]).into_owned();
        offset += name_len;

        if offset + 4 > block_bytes.len() {
            return Err(Error::InvalidFrame(
                "header block truncated at value length",
            ));
        }
        let value_len = u32::from_be_bytes([
            block_bytes[offset],
            block_bytes[offset + 1],
            block_bytes[offset + 2],
            block_bytes[offset + 3],
        ]) as usize;
        offset += 4;

        if offset + value_len > block_bytes.len() {
            return Err(Error::InvalidFrame("header block truncated at value"));
        }
        let value = String::from_utf8_lossy(&block_bytes[offset..offset + value_len]).into_owned();
        offset += value_len;

        headers.push((name, value));
    }

    Ok(headers)
}

/// Doubles a header decompression buffer up to [`MAX_HEADER_BLOCK_SIZE`].
fn grow_header_buffer(output: &mut Vec<u8>) -> Result<(), Error> {
    if output.len() >= MAX_HEADER_BLOCK_SIZE {
        return Err(Error::InvalidFrame("header block too large"));
    }
    output.resize((output.len() * 2).min(MAX_HEADER_BLOCK_SIZE), 0);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fresh_codec() -> SpdyCodec {
        SpdyCodec::with_max_frame_size(16_384)
    }

    /// Decodes one complete frame; panics if the buffer is incomplete.
    fn decode_one(codec: &mut SpdyCodec, data: &[u8]) -> Frame {
        let mut buf = BytesMut::from(data);
        codec
            .decode_frame(&mut buf)
            .expect("decode error")
            .expect("incomplete frame")
    }

    #[test]
    fn encode_decode_data_frame() {
        let mut codec = fresh_codec();
        let payload = b"hello world";
        let encoded = codec.encode_data(3, payload, false);

        match decode_one(&mut codec, &encoded) {
            Frame::Data {
                stream_id,
                payload: p,
                fin,
            } => {
                assert_eq!(stream_id, 3);
                assert_eq!(&p[..], payload);
                assert!(!fin);
            }
            _ => panic!("expected Data frame"),
        }
    }

    #[test]
    fn encode_decode_data_frame_with_fin() {
        let mut codec = fresh_codec();
        let encoded = codec.encode_data(7, b"", true);

        match decode_one(&mut codec, &encoded) {
            Frame::Data { stream_id, fin, .. } => {
                assert_eq!(stream_id, 7);
                assert!(fin);
            }
            _ => panic!("expected Data frame"),
        }
    }

    #[test]
    fn encode_decode_rst_stream() {
        let mut codec = fresh_codec();
        let encoded = codec.encode_rst_stream(5, 2);

        match decode_one(&mut codec, &encoded) {
            Frame::RstStream { stream_id, status } => {
                assert_eq!(stream_id, 5);
                assert_eq!(status, 2);
            }
            _ => panic!("expected RstStream frame"),
        }
    }

    #[test]
    fn encode_decode_syn_stream_roundtrip() {
        let mut codec = fresh_codec();
        let headers = vec![
            ("streamtype".to_string(), "data".to_string()),
            ("port".to_string(), "8080".to_string()),
        ];

        let encoded = codec.encode_syn_stream(1, &headers, false).unwrap();

        match decode_one(&mut codec, &encoded) {
            Frame::SynStream {
                stream_id,
                headers: decoded_headers,
                fin,
            } => {
                assert_eq!(stream_id, 1);
                assert!(!fin);
                assert_eq!(decoded_headers, headers);
            }
            _ => panic!("expected SynStream frame"),
        }
    }

    #[test]
    fn encode_decode_syn_stream_with_fin() {
        let mut codec = fresh_codec();
        let headers = vec![
            ("streamtype".to_string(), "error".to_string()),
            ("port".to_string(), "9200".to_string()),
            ("requestid".to_string(), "0".to_string()),
        ];

        let encoded = codec.encode_syn_stream(1, &headers, true).unwrap();

        match decode_one(&mut codec, &encoded) {
            Frame::SynStream {
                stream_id,
                fin,
                headers: h,
                ..
            } => {
                assert_eq!(stream_id, 1);
                assert!(fin);
                assert_eq!(h, headers);
            }
            _ => panic!("expected SynStream frame"),
        }
    }

    #[test]
    fn multiple_syn_streams_share_compressor_state() {
        let mut codec = fresh_codec();

        let h1 = vec![
            ("streamtype".to_string(), "error".to_string()),
            ("port".to_string(), "8080".to_string()),
            ("requestid".to_string(), "0".to_string()),
        ];
        let h2 = vec![
            ("streamtype".to_string(), "data".to_string()),
            ("port".to_string(), "8080".to_string()),
            ("requestid".to_string(), "0".to_string()),
        ];

        let enc1 = codec.encode_syn_stream(1, &h1, true).unwrap();
        let enc2 = codec.encode_syn_stream(3, &h2, false).unwrap();

        match decode_one(&mut codec, &enc1) {
            Frame::SynStream {
                stream_id,
                headers,
                fin,
            } => {
                assert_eq!(stream_id, 1);
                assert!(fin);
                assert_eq!(headers, h1);
            }
            _ => panic!("expected SynStream"),
        }
        match decode_one(&mut codec, &enc2) {
            Frame::SynStream {
                stream_id,
                headers,
                fin,
            } => {
                assert_eq!(stream_id, 3);
                assert!(!fin);
                assert_eq!(headers, h2);
            }
            _ => panic!("expected SynStream"),
        }
    }

    #[test]
    fn encode_decode_ping() {
        let mut codec = fresh_codec();
        let encoded = codec.encode_ping(42);

        match decode_one(&mut codec, &encoded) {
            Frame::Ping { id } => assert_eq!(id, 42),
            _ => panic!("expected Ping frame"),
        }
    }

    #[test]
    fn encode_decode_window_update() {
        let mut codec = fresh_codec();
        let encoded = codec.encode_window_update(5, 32768);

        match decode_one(&mut codec, &encoded) {
            Frame::WindowUpdate {
                stream_id,
                delta_window_size,
            } => {
                assert_eq!(stream_id, 5);
                assert_eq!(delta_window_size, 32768);
            }
            _ => panic!("expected WindowUpdate frame"),
        }
    }

    #[test]
    fn incomplete_buffer_returns_none() {
        let mut codec = fresh_codec();
        // less than 8 bytes, not enough for any frame header
        let mut buf = BytesMut::from(&[0u8; 4][..]);
        assert!(codec.decode_frame(&mut buf).unwrap().is_none());

        // full header but truncated payload
        let encoded = codec.encode_data(1, b"hello", false);
        let mut buf = BytesMut::from(&encoded[..10]);
        assert!(codec.decode_frame(&mut buf).unwrap().is_none());
    }

    #[test]
    fn decode_goaway_frame() {
        let mut codec = fresh_codec();
        let mut frame = Vec::new();
        frame.extend_from_slice(&0x8003u16.to_be_bytes());
        frame.extend_from_slice(&0x0007u16.to_be_bytes());
        frame.extend_from_slice(&8u32.to_be_bytes());
        frame.extend_from_slice(&42u32.to_be_bytes());
        frame.extend_from_slice(&0u32.to_be_bytes());

        match decode_one(&mut codec, &frame) {
            Frame::GoAway {
                last_good_stream_id,
                status,
            } => {
                assert_eq!(last_good_stream_id, 42);
                assert_eq!(status, 0);
            }
            _ => panic!("expected GoAway frame"),
        }
    }

    #[test]
    fn streaming_decode_multiple_frames() {
        let mut codec = fresh_codec();
        let f1 = codec.encode_data(1, b"aaa", false);
        let f2 = codec.encode_data(3, b"bbb", true);
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&f1);
        buf.extend_from_slice(&f2);

        let original_len = buf.len();
        let frame1 = codec.decode_frame(&mut buf).unwrap().unwrap();
        assert_eq!(original_len - buf.len(), f1.len());
        match frame1 {
            Frame::Data { stream_id, .. } => assert_eq!(stream_id, 1),
            _ => panic!("expected Data"),
        }

        let frame2 = codec.decode_frame(&mut buf).unwrap().unwrap();
        assert!(buf.is_empty());
        match frame2 {
            Frame::Data { stream_id, fin, .. } => {
                assert_eq!(stream_id, 3);
                assert!(fin);
            }
            _ => panic!("expected Data"),
        }
    }

    #[test]
    fn encode_decode_goaway_roundtrip() {
        let mut codec = fresh_codec();
        let encoded = codec.encode_goaway(99, 0);
        match decode_one(&mut codec, &encoded) {
            Frame::GoAway {
                last_good_stream_id,
                status,
            } => {
                assert_eq!(last_good_stream_id, 99);
                assert_eq!(status, 0);
            }
            _ => panic!("expected GoAway frame"),
        }
    }

    #[test]
    fn encode_decode_settings_roundtrip() {
        let mut codec = fresh_codec();
        let entries = vec![(7, 131_072), (4, 200)];
        let encoded = codec.encode_settings(&entries);
        match decode_one(&mut codec, &encoded) {
            Frame::Settings {
                initial_window_size,
                max_concurrent_streams,
                ..
            } => {
                assert_eq!(initial_window_size, Some(131_072));
                assert_eq!(max_concurrent_streams, Some(200));
            }
            _ => panic!("expected Settings frame"),
        }
    }

    #[test]
    fn frame_too_large_rejected() {
        let mut codec = SpdyCodec::with_max_frame_size(10);
        // encode a data frame with 20 bytes payload (exceeds max 10)
        let encoded = fresh_codec().encode_data(1, &[0u8; 20], false);
        let mut buf = BytesMut::from(&encoded[..]);
        match codec.decode_frame(&mut buf) {
            Err(Error::FrameTooLarge {
                stream_id,
                size,
                max,
            }) => {
                assert_eq!(stream_id, 1);
                assert_eq!(size, 20);
                assert_eq!(max, 10);
            }
            other => panic!("expected FrameTooLarge, got {other:?}"),
        }
    }

    #[test]
    fn header_count_larger_than_the_block_is_rejected() {
        let mut block = u32::MAX.to_be_bytes().to_vec();
        block.extend_from_slice(&4u32.to_be_bytes());
        block.extend_from_slice(b"host");
        block.extend_from_slice(&1u32.to_be_bytes());
        block.push(b"a"[0]);

        match parse_header_block(&block) {
            Err(Error::InvalidFrame(reason)) => {
                assert_eq!(reason, "header count exceeds header block");
            }
            other => panic!("expected InvalidFrame, got {other:?}"),
        }
    }

    #[test]
    fn header_count_matching_the_block_still_parses() {
        let mut block = 1u32.to_be_bytes().to_vec();
        block.extend_from_slice(&4u32.to_be_bytes());
        block.extend_from_slice(b"host");
        block.extend_from_slice(&9u32.to_be_bytes());
        block.extend_from_slice(b"127.0.0.1");

        assert_eq!(
            parse_header_block(&block).unwrap(),
            vec![("host".to_owned(), "127.0.0.1".to_owned())]
        );
    }

    #[test]
    fn oversized_control_frame_is_rejected_before_inflating() {
        let payload_len = MAX_CONTROL_FRAME_SIZE + 1;
        let mut frame = Vec::with_capacity(8 + payload_len);
        frame.extend_from_slice(&SPDY_VERSION.to_be_bytes());
        frame.extend_from_slice(&SYN_REPLY_TYPE.to_be_bytes());
        frame.extend_from_slice(&(payload_len as u32).to_be_bytes());
        frame.resize(8 + payload_len, 0);

        let mut codec = fresh_codec();
        let mut buf = BytesMut::from(&frame[..]);
        match codec.decode_frame(&mut buf) {
            Err(Error::FrameTooLarge { size, max, .. }) => {
                assert_eq!(size, payload_len);
                assert_eq!(max, MAX_CONTROL_FRAME_SIZE as u32);
            }
            other => panic!("expected FrameTooLarge, got {other:?}"),
        }
    }

    #[test]
    fn zlib_bombed_header_block_stops_at_the_ceiling() {
        let mut compressor = Compress::new(flate2::Compression::best(), true);
        compressor.set_dictionary(SPDY_DICT).unwrap();
        let bomb = vec![0u8; MAX_HEADER_BLOCK_SIZE * 4];
        let mut compressed = vec![0u8; bomb.len()];
        compressor
            .compress(&bomb, &mut compressed, FlushCompress::Sync)
            .unwrap();
        let compressed_len = compressor.total_out() as usize;
        compressed.truncate(compressed_len);

        let mut codec = fresh_codec();
        match codec.decompress_headers(&compressed) {
            Err(Error::InvalidFrame(reason)) => {
                assert_eq!(reason, "header block too large");
            }
            other => panic!("expected InvalidFrame, got {other:?}"),
        }
    }
}
