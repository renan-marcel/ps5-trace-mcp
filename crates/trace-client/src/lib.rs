//! `ps5-trace-client` — Zero-allocation `#![no_std]` binary UDP telemetry packet
//! codec for PS5 frame-time and CPU/GPU span profiling.
//!
//! Packet layout (Little-Endian, fixed 64 bytes per UDP datagram):
//! - `[0..4]`   magic: `0x54524335` ("TRC5")
//! - `[4]`      kind: `1` = FrameTime, `2` = Span
//! - `[5]`      category: `0`=other, `1`=gpu, `2`=cpu, `3`=shader, `4`=physics, `5`=audio, `6`=io
//! - `[6..8]`   tid (u16)
//! - `[8..16]`  frame_id (u64)
//! - `[16..24]` start_us (u64, CLOCK_MONOTONIC)
//! - `[24..32]` dur_us (u64)
//! - `[32..64]` name (UTF-8 zero-padded, up to 32 bytes)
//!
//! SPDX-License-Identifier: GPL-3.0-only
#![cfg_attr(not(test), no_std)]

pub const TRACE_MAGIC: u32 = 0x5452_4335;
pub const PACKET_SIZE: usize = 64;

pub const KIND_FRAME: u8 = 1;
pub const KIND_SPAN: u8 = 2;

pub const CAT_OTHER: u8 = 0;
pub const CAT_GPU: u8 = 1;
pub const CAT_CPU: u8 = 2;
pub const CAT_SHADER: u8 = 3;
pub const CAT_PHYSICS: u8 = 4;
pub const CAT_AUDIO: u8 = 5;
pub const CAT_IO: u8 = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TracePacket {
    pub kind: u8,
    pub category: u8,
    pub tid: u16,
    pub frame_id: u64,
    pub start_us: u64,
    pub dur_us: u64,
    pub name: [u8; 32],
}

impl TracePacket {
    pub fn frame(frame_id: u64, start_us: u64, dur_us: u64) -> Self {
        Self::new(KIND_FRAME, CAT_GPU, 0, frame_id, start_us, dur_us, "frame")
    }

    pub fn span(
        category: u8,
        tid: u16,
        frame_id: u64,
        start_us: u64,
        dur_us: u64,
        name: &str,
    ) -> Self {
        Self::new(KIND_SPAN, category, tid, frame_id, start_us, dur_us, name)
    }

    pub fn new(
        kind: u8,
        category: u8,
        tid: u16,
        frame_id: u64,
        start_us: u64,
        dur_us: u64,
        name: &str,
    ) -> Self {
        let mut buf = [0u8; 32];
        let src = name.as_bytes();
        let n = if src.len() > 32 { 32 } else { src.len() };
        buf[..n].copy_from_slice(&src[..n]);
        Self {
            kind,
            category,
            tid,
            frame_id,
            start_us,
            dur_us,
            name: buf,
        }
    }

    pub fn encode(&self) -> [u8; PACKET_SIZE] {
        let mut out = [0u8; PACKET_SIZE];
        out[0..4].copy_from_slice(&TRACE_MAGIC.to_le_bytes());
        out[4] = self.kind;
        out[5] = self.category;
        out[6..8].copy_from_slice(&self.tid.to_le_bytes());
        out[8..16].copy_from_slice(&self.frame_id.to_le_bytes());
        out[16..24].copy_from_slice(&self.start_us.to_le_bytes());
        out[24..32].copy_from_slice(&self.dur_us.to_le_bytes());
        out[32..64].copy_from_slice(&self.name);
        out
    }

    pub fn decode(raw: &[u8]) -> Option<Self> {
        if raw.len() < PACKET_SIZE {
            return None;
        }
        let magic = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        if magic != TRACE_MAGIC {
            return None;
        }
        let kind = raw[4];
        if kind != KIND_FRAME && kind != KIND_SPAN {
            return None;
        }
        let category = raw[5];
        let tid = u16::from_le_bytes([raw[6], raw[7]]);
        let frame_id = u64::from_le_bytes([
            raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
        ]);
        let start_us = u64::from_le_bytes([
            raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
        ]);
        let dur_us = u64::from_le_bytes([
            raw[24], raw[25], raw[26], raw[27], raw[28], raw[29], raw[30], raw[31],
        ]);
        let mut name = [0u8; 32];
        name.copy_from_slice(&raw[32..64]);
        Some(Self {
            kind,
            category,
            tid,
            frame_id,
            start_us,
            dur_us,
            name,
        })
    }

    pub fn name_str(&self) -> &str {
        let len = self.name.iter().position(|&b| b == 0).unwrap_or(32);
        core::str::from_utf8(&self.name[..len]).unwrap_or("unnamed")
    }
}

pub fn category_name(cat: u8) -> &'static str {
    match cat {
        CAT_GPU => "gpu",
        CAT_CPU => "cpu",
        CAT_SHADER => "shader",
        CAT_PHYSICS => "physics",
        CAT_AUDIO => "audio",
        CAT_IO => "io",
        _ => "other",
    }
}

pub fn parse_category(name: &str) -> u8 {
    match name {
        "gpu" => CAT_GPU,
        "cpu" => CAT_CPU,
        "shader" => CAT_SHADER,
        "physics" => CAT_PHYSICS,
        "audio" => CAT_AUDIO,
        "io" => CAT_IO,
        _ => CAT_OTHER,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_roundtrip() {
        let pkt = TracePacket::span(CAT_GPU, 3, 42, 1_000_000, 4_250, "vkQueueSubmit");
        let bytes = pkt.encode();
        let dec = TracePacket::decode(&bytes).unwrap();
        assert_eq!(dec, pkt);
        assert_eq!(dec.name_str(), "vkQueueSubmit");
    }
}
