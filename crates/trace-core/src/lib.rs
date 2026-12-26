//! `ps5-trace-core` — Frame-Time & CPU/GPU Span Aggregator, Stutter Analyzer,
//! A/B Run Differ & Perfetto/Chrome Tracing Exporter.
//!
//! SPDX-License-Identifier: GPL-3.0-only

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::Path;

use ps5_trace_client::{category_name, parse_category, TracePacket, KIND_FRAME, KIND_SPAN};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const MAX_EVENTS: usize = 100_000;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TraceEvent {
    pub kind: String,
    pub category: String,
    pub tid: u16,
    pub frame_id: u64,
    pub start_us: u64,
    pub dur_us: u64,
    pub name: String,
}

impl From<TracePacket> for TraceEvent {
    fn from(p: TracePacket) -> Self {
        Self {
            kind: if p.kind == KIND_FRAME {
                "frame".into()
            } else {
                "span".into()
            },
            category: category_name(p.category).into(),
            tid: p.tid,
            frame_id: p.frame_id,
            start_us: p.start_us,
            dur_us: p.dur_us,
            name: p.name_str().to_string(),
        }
    }
}

#[derive(Debug, Default)]
pub struct TraceStore {
    events: VecDeque<TraceEvent>,
    total_ingested: u64,
    dropped_overflow: u64,
}

impl TraceStore {
    pub fn push(&mut self, ev: TraceEvent) {
        if self.events.len() >= MAX_EVENTS {
            self.events.pop_front();
            self.dropped_overflow += 1;
        }
        self.events.push_back(ev);
        self.total_ingested += 1;
    }

    pub fn push_packet(&mut self, pkt: TracePacket) {
        self.push(TraceEvent::from(pkt));
    }

    pub fn clear(&mut self) {
        self.events.clear();
    }

    pub fn len(&self) -> usize {
        self.events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub fn total_ingested(&self) -> u64 {
        self.total_ingested
    }

    pub fn dropped_overflow(&self) -> u64 {
        self.dropped_overflow
    }

    pub fn frame_count(&self) -> usize {
        self.events.iter().filter(|e| e.kind == "frame").count()
    }

    pub fn span_count(&self) -> usize {
        self.events.iter().filter(|e| e.kind == "span").count()
    }

    pub fn frame_stats(&self, stutter_threshold_ms: f64) -> FrameStatsReport {
        let mut durs_ms: Vec<f64> = self
            .events
            .iter()
            .filter(|e| e.kind == "frame")
            .map(|e| e.dur_us as f64 / 1000.0)
            .collect();

        if durs_ms.is_empty() {
            return FrameStatsReport {
                ok: true,
                frames: 0,
                avg_fps: 0.0,
                one_percent_low_fps: 0.0,
                min_ms: 0.0,
                avg_ms: 0.0,
                p50_ms: 0.0,
                p95_ms: 0.0,
                p99_ms: 0.0,
                max_ms: 0.0,
                stutter_threshold_ms,
                stutter_count: 0,
                stutter_pct: 0.0,
                hotspots: self.hotspots(15, None),
            };
        }

        durs_ms.sort_by(|a, b| a.total_cmp(b));
        let n = durs_ms.len();
        let sum: f64 = durs_ms.iter().sum();
        let avg_ms = sum / n as f64;
        let min_ms = durs_ms[0];
        let max_ms = durs_ms[n - 1];
        let p50_ms = percentile(&durs_ms, 0.50);
        let p95_ms = percentile(&durs_ms, 0.95);
        let p99_ms = percentile(&durs_ms, 0.99);
        let avg_fps = if avg_ms > 0.0 { 1000.0 / avg_ms } else { 0.0 };
        let one_percent_low_fps = if p99_ms > 0.0 { 1000.0 / p99_ms } else { 0.0 };
        let stutter_count = durs_ms.iter().filter(|&&d| d > stutter_threshold_ms).count();
        let stutter_pct = (stutter_count as f64 * 100.0) / n as f64;

        FrameStatsReport {
            ok: true,
            frames: n,
            avg_fps: round2(avg_fps),
            one_percent_low_fps: round2(one_percent_low_fps),
            min_ms: round2(min_ms),
            avg_ms: round2(avg_ms),
            p50_ms: round2(p50_ms),
            p95_ms: round2(p95_ms),
            p99_ms: round2(p99_ms),
            max_ms: round2(max_ms),
            stutter_threshold_ms,
            stutter_count,
            stutter_pct: round2(stutter_pct),
            hotspots: self.hotspots(15, None),
        }
    }

    pub fn hotspots(&self, top_n: usize, category: Option<&str>) -> Vec<SpanHotspot> {
        let mut grouped: BTreeMap<(String, String), Vec<u64>> = BTreeMap::new();
        for ev in &self.events {
            if ev.kind != "span" {
                continue;
            }
            if let Some(cat) = category {
                if !ev.category.eq_ignore_ascii_case(cat) {
                    continue;
                }
            }
            grouped
                .entry((ev.name.clone(), ev.category.clone()))
                .or_default()
                .push(ev.dur_us);
        }

        let mut rows: Vec<SpanHotspot> = grouped
            .into_iter()
            .map(|((name, cat), mut vals)| {
                vals.sort_unstable();
                let count = vals.len();
                let total_us: u64 = vals.iter().sum();
                let avg_us = total_us as f64 / count as f64;
                let max_us = *vals.last().unwrap_or(&0);
                let p95_idx = ((count as f64 * 0.95).ceil() as usize)
                    .saturating_sub(1)
                    .min(count - 1);
                let p95_us = vals[p95_idx];
                SpanHotspot {
                    name,
                    category: cat,
                    count,
                    total_ms: round2(total_us as f64 / 1000.0),
                    avg_us: round2(avg_us),
                    p95_us,
                    max_us,
                }
            })
            .collect();

        rows.sort_by(|a, b| b.total_ms.total_cmp(&a.total_ms));
        rows.truncate(top_n.clamp(1, 200));
        rows
    }

    pub fn export_perfetto(&self, output_path: &Path) -> Result<usize, String> {
        let mut trace_events = Vec::with_capacity(self.events.len());
        for ev in &self.events {
            trace_events.push(json!({
                "name": ev.name,
                "cat": ev.category,
                "ph": "X",
                "ts": ev.start_us,
                "dur": ev.dur_us,
                "pid": 1,
                "tid": ev.tid,
                "args": { "frame_id": ev.frame_id, "kind": ev.kind }
            }));
        }
        let doc = json!({
            "displayTimeUnit": "ms",
            "traceEvents": trace_events,
        });
        if let Some(parent) = output_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("Failed to create dir '{}': {e}", parent.display()))?;
            }
        }
        fs::write(
            output_path,
            serde_json::to_string_pretty(&doc).unwrap_or_default(),
        )
        .map_err(|e| format!("Failed to write '{}': {e}", output_path.display()))?;
        Ok(self.events.len())
    }
}

fn percentile(sorted: &[f64], q: f64) -> f64 {
    let idx = ((sorted.len() as f64 * q).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[idx]
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SpanHotspot {
    pub name: String,
    pub category: String,
    pub count: usize,
    pub total_ms: f64,
    pub avg_us: f64,
    pub p95_us: u64,
    pub max_us: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FrameStatsReport {
    pub ok: bool,
    pub frames: usize,
    pub avg_fps: f64,
    pub one_percent_low_fps: f64,
    pub min_ms: f64,
    pub avg_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
    pub stutter_threshold_ms: f64,
    pub stutter_count: usize,
    pub stutter_pct: f64,
    pub hotspots: Vec<SpanHotspot>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HotspotDelta {
    pub name: String,
    pub avg_us_a: f64,
    pub avg_us_b: f64,
    pub delta_us: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TraceCompareReport {
    pub ok: bool,
    pub snapshot_a: String,
    pub snapshot_b: String,
    pub fps_delta: f64,
    pub p95_ms_delta: f64,
    pub p99_ms_delta: f64,
    pub stutter_count_delta: i64,
    pub improved: bool,
    pub hotspot_deltas: Vec<HotspotDelta>,
}

pub fn compare_snapshots(path_a: &Path, path_b: &Path) -> Result<TraceCompareReport, String> {
    let a: FrameStatsReport = serde_json::from_str(
        &fs::read_to_string(path_a)
            .map_err(|e| format!("Failed to read '{}': {e}", path_a.display()))?,
    )
    .map_err(|e| format!("Invalid snapshot A JSON: {e}"))?;
    let b: FrameStatsReport = serde_json::from_str(
        &fs::read_to_string(path_b)
            .map_err(|e| format!("Failed to read '{}': {e}", path_b.display()))?,
    )
    .map_err(|e| format!("Invalid snapshot B JSON: {e}"))?;

    let map_a: BTreeMap<&str, f64> = a.hotspots.iter().map(|h| (h.name.as_str(), h.avg_us)).collect();
    let map_b: BTreeMap<&str, f64> = b.hotspots.iter().map(|h| (h.name.as_str(), h.avg_us)).collect();

    let mut deltas = Vec::new();
    for (name, &va) in &map_a {
        let vb = map_b.get(name).copied().unwrap_or(0.0);
        deltas.push(HotspotDelta {
            name: (*name).to_string(),
            avg_us_a: va,
            avg_us_b: vb,
            delta_us: round2(vb - va),
        });
    }
    deltas.sort_by(|x, y| y.delta_us.abs().total_cmp(&x.delta_us.abs()));

    let p99_delta = round2(b.p99_ms - a.p99_ms);
    let fps_delta = round2(b.avg_fps - a.avg_fps);

    Ok(TraceCompareReport {
        ok: true,
        snapshot_a: path_a.display().to_string(),
        snapshot_b: path_b.display().to_string(),
        fps_delta,
        p95_ms_delta: round2(b.p95_ms - a.p95_ms),
        p99_ms_delta: p99_delta,
        stutter_count_delta: b.stutter_count as i64 - a.stutter_count as i64,
        improved: p99_delta <= 0.0 && fps_delta >= 0.0,
        hotspot_deltas: deltas,
    })
}

pub fn make_packet(
    kind: &str,
    category: &str,
    tid: u16,
    frame_id: u64,
    start_us: u64,
    dur_us: u64,
    name: &str,
) -> TracePacket {
    let k = if kind.eq_ignore_ascii_case("frame") {
        KIND_FRAME
    } else {
        KIND_SPAN
    };
    TracePacket::new(k, parse_category(category), tid, frame_id, start_us, dur_us, name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_stats_hotspots_and_perfetto_export() {
        let mut store = TraceStore::default();
        for i in 0..100u64 {
            let dur = if i == 99 { 32_000 } else { 16_000 };
            store.push_packet(TracePacket::frame(i, i * 16_666, dur));
            store.push_packet(TracePacket::span(
                ps5_trace_client::CAT_GPU,
                1,
                i,
                i * 16_666,
                4_500,
                "vkQueueSubmit",
            ));
        }
        let stats = store.frame_stats(16.67);
        assert_eq!(stats.frames, 100);
        assert_eq!(stats.stutter_count, 1);
        assert_eq!(stats.hotspots[0].name, "vkQueueSubmit");

        let tmp = std::env::temp_dir().join("ps5_trace_core_test");
        let _ = fs::create_dir_all(&tmp);
        let out_p = tmp.join("trace.json");
        let n = store.export_perfetto(&out_p).unwrap();
        assert_eq!(n, 200);
        assert!(out_p.exists());

        let snap_a = tmp.join("a.json");
        let snap_b = tmp.join("b.json");
        fs::write(&snap_a, serde_json::to_string(&stats).unwrap()).unwrap();
        let mut faster = stats.clone();
        faster.p99_ms = 15.0;
        faster.avg_fps = 64.0;
        fs::write(&snap_b, serde_json::to_string(&faster).unwrap()).unwrap();

        let cmp = compare_snapshots(&snap_a, &snap_b).unwrap();
        assert!(cmp.improved);
        let _ = fs::remove_dir_all(&tmp);
    }
}
