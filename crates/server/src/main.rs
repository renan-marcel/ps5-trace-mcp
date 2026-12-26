//! `ps5-trace-mcp` — 100% Pure-Rust PS5 Frame-Time, CPU/GPU Span Profiler &
//! Perfetto / Chrome Tracing Exporter MCP Server (with background UDP collector).
//!
//! Powered by `renan-marcel/ps5-mcp-core` + `ps5-trace-core` + `ps5-trace-client`.
//!
//! SPDX-License-Identifier: GPL-3.0-only

use std::env;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, UdpSocket};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use ps5_mcp_core::auth::{AuthGuard, AuthOutcome};
use ps5_mcp_core::http::{
    parse_content_length_header, parse_http_request_line, parse_pin_header, send_auth_failure,
    send_cors_preflight, send_http_response, send_pin_required, HttpMethod, HttpWriter,
};
use ps5_mcp_core::mcp::{handle_mcp_http, McpServerInfo, McpToolHandler};
use ps5_trace_core::{compare_snapshots, TraceEvent, TraceStore, VERSION};
use serde::Deserialize;
use serde_json::{json, Value};

const WEB_UI_HTML: &str = include_str!("web_ui.html");
const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 8801;
const DEFAULT_UDP_PORT: u16 = 9105;

const MCP_INSTRUCTIONS: &str = "Pure-Rust PS5 frame-time and CPU/GPU span profiler with live UDP telemetry ingestion (:9105) and Perfetto/Chrome Tracing export. Use ps5_trace_status to inspect collector state, ps5_trace_ingest to feed events directly, ps5_trace_frame_stats for FPS/p50/p95/p99/1% lows/stutters (and save A/B snapshots), ps5_trace_hotspots to rank slowest spans, ps5_trace_export_perfetto to save Chrome Tracing/Perfetto JSON, ps5_trace_compare_runs to compare two snapshots, and ps5_trace_clear to reset the buffer.";

const MCP_TOOLS_JSON: &str = r#"[
{"name":"ps5_trace_status","description":"Returns UDP telemetry collector port, captured frames/spans count, and overflow statistics.","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{}}},
{"name":"ps5_trace_ingest","description":"Ingests one or more frame/span telemetry events directly into the trace ring buffer.","annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":false,"openWorldHint":false},"inputSchema":{"type":"object","required":["events"],"properties":{"events":{"type":"array","items":{"type":"object","required":["kind","dur_us"],"properties":{"kind":{"type":"string","enum":["frame","span"]},"category":{"type":"string","default":"gpu"},"tid":{"type":"integer","default":0},"frame_id":{"type":"integer","default":0},"start_us":{"type":"integer","default":0},"dur_us":{"type":"integer","minimum":0},"name":{"type":"string","default":"span"}}}}}}},
{"name":"ps5_trace_frame_stats","description":"Computes FPS, 1% low FPS, frame-time min/avg/p50/p95/p99/max, stutter count (> stutter_threshold_ms), and top span hotspots; optionally writes a JSON snapshot for A/B comparison.","annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"stutter_threshold_ms":{"type":"number","default":16.67},"save_snapshot_path":{"type":"string"}}}},
{"name":"ps5_trace_hotspots","description":"Ranks CPU/GPU spans by cumulative time, average microseconds, p95, and max duration.","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{"top_n":{"type":"integer","default":20,"minimum":1,"maximum":200},"category":{"type":"string","description":"Optional category filter (gpu, cpu, shader, physics, audio, io)."}}}},
{"name":"ps5_trace_export_perfetto","description":"Exports all captured frames and spans to Chrome Tracing / Perfetto JSON format at output_path.","annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","required":["output_path"],"properties":{"output_path":{"type":"string"}}}},
{"name":"ps5_trace_compare_runs","description":"Compares two saved ps5_trace_frame_stats JSON snapshots (FPS delta, p95/p99 delta, stutter delta, and per-span avg_us deltas).","annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","required":["snapshot_a_path","snapshot_b_path"],"properties":{"snapshot_a_path":{"type":"string"},"snapshot_b_path":{"type":"string"}}}},
{"name":"ps5_trace_clear","description":"Clears the in-memory trace ring buffer before starting a new measurement window.","annotations":{"readOnlyHint":false,"destructiveHint":true,"idempotentHint":true,"openWorldHint":false},"inputSchema":{"type":"object","properties":{}}}
]"#;

#[derive(Debug, Deserialize)]
struct IngestItem {
    kind: String,
    #[serde(default = "default_cat")]
    category: String,
    #[serde(default)]
    tid: u16,
    #[serde(default)]
    frame_id: u64,
    #[serde(default)]
    start_us: u64,
    dur_us: u64,
    #[serde(default = "default_name")]
    name: String,
}

fn default_cat() -> String {
    "gpu".into()
}

fn default_name() -> String {
    "span".into()
}

#[derive(Debug, Deserialize)]
struct IngestArgs {
    events: Vec<IngestItem>,
}

#[derive(Debug, Deserialize)]
struct FrameStatsArgs {
    #[serde(default = "default_stutter_ms")]
    stutter_threshold_ms: f64,
    save_snapshot_path: Option<String>,
}

fn default_stutter_ms() -> f64 {
    16.67
}

#[derive(Debug, Deserialize)]
struct HotspotsArgs {
    #[serde(default = "default_top_n")]
    top_n: usize,
    category: Option<String>,
}

fn default_top_n() -> usize {
    20
}

#[derive(Debug, Deserialize)]
struct ExportArgs {
    output_path: String,
}

#[derive(Debug, Deserialize)]
struct CompareArgs {
    snapshot_a_path: String,
    snapshot_b_path: String,
}

struct TraceHandler {
    store: Arc<Mutex<TraceStore>>,
    udp_port: u16,
}

fn send_mcp_text<W: HttpWriter>(writer: &mut W, id_raw: &str, text: &str, is_error: bool) {
    let id_val: Value = serde_json::from_str(id_raw).unwrap_or(Value::Null);
    let body = json!({
        "jsonrpc": "2.0",
        "id": id_val,
        "result": {
            "content": [{ "type": "text", "text": text }],
            "isError": is_error,
        }
    })
    .to_string();
    send_http_response(writer, "200 OK", "application/json", body.as_bytes(), true);
}

impl McpToolHandler for TraceHandler {
    fn server_info(&self) -> McpServerInfo {
        McpServerInfo {
            name: "ps5-trace-mcp",
            version: VERSION,
            instructions: MCP_INSTRUCTIONS,
            tools_json: MCP_TOOLS_JSON,
        }
    }

    fn call_tool<W: HttpWriter>(
        &mut self,
        name: &str,
        arguments_json: &str,
        id_raw: &str,
        writer: &mut W,
    ) {
        let arg_src = if arguments_json.trim().is_empty() {
            "{}"
        } else {
            arguments_json
        };

        match name {
            "ps5_trace_status" => {
                let st = self.store.lock().unwrap();
                let resp = json!({
                    "ok": true,
                    "version": VERSION,
                    "udp_port": self.udp_port,
                    "buffered_events": st.len(),
                    "frames": st.frame_count(),
                    "spans": st.span_count(),
                    "total_ingested": st.total_ingested(),
                    "dropped_overflow": st.dropped_overflow()
                });
                send_mcp_text(writer, id_raw, &resp.to_string(), false);
            }
            "ps5_trace_ingest" => {
                let args: IngestArgs = match serde_json::from_str(arg_src) {
                    Ok(a) => a,
                    Err(e) => {
                        return send_mcp_text(writer, id_raw, &format!("Invalid arguments: {e}"), true)
                    }
                };
                let mut st = self.store.lock().unwrap();
                let count = args.events.len();
                for ev in args.events {
                    st.push(TraceEvent {
                        kind: ev.kind,
                        category: ev.category,
                        tid: ev.tid,
                        frame_id: ev.frame_id,
                        start_us: ev.start_us,
                        dur_us: ev.dur_us,
                        name: ev.name,
                    });
                }
                send_mcp_text(
                    writer,
                    id_raw,
                    &json!({ "ok": true, "ingested": count, "buffered_events": st.len() }).to_string(),
                    false,
                );
            }
            "ps5_trace_frame_stats" => {
                let args: FrameStatsArgs = match serde_json::from_str(arg_src) {
                    Ok(a) => a,
                    Err(e) => {
                        return send_mcp_text(writer, id_raw, &format!("Invalid arguments: {e}"), true)
                    }
                };
                let rep = self.store.lock().unwrap().frame_stats(args.stutter_threshold_ms);
                let json_str = serde_json::to_string(&rep).unwrap_or_else(|_| "{}".into());
                if let Some(ref p) = args.save_snapshot_path {
                    let path = Path::new(p);
                    if let Some(parent) = path.parent() {
                        if !parent.as_os_str().is_empty() {
                            let _ = fs::create_dir_all(parent);
                        }
                    }
                    if let Err(e) = fs::write(path, &json_str) {
                        return send_mcp_text(
                            writer,
                            id_raw,
                            &format!("Failed to write snapshot '{p}': {e}"),
                            true,
                        );
                    }
                }
                send_mcp_text(writer, id_raw, &json_str, false);
            }
            "ps5_trace_hotspots" => {
                let args: HotspotsArgs = match serde_json::from_str(arg_src) {
                    Ok(a) => a,
                    Err(e) => {
                        return send_mcp_text(writer, id_raw, &format!("Invalid arguments: {e}"), true)
                    }
                };
                let rows = self
                    .store
                    .lock()
                    .unwrap()
                    .hotspots(args.top_n, args.category.as_deref());
                send_mcp_text(
                    writer,
                    id_raw,
                    &json!({ "ok": true, "hotspots": rows }).to_string(),
                    false,
                );
            }
            "ps5_trace_export_perfetto" => {
                let args: ExportArgs = match serde_json::from_str(arg_src) {
                    Ok(a) => a,
                    Err(e) => {
                        return send_mcp_text(writer, id_raw, &format!("Invalid arguments: {e}"), true)
                    }
                };
                match self
                    .store
                    .lock()
                    .unwrap()
                    .export_perfetto(Path::new(&args.output_path))
                {
                    Ok(count) => send_mcp_text(
                        writer,
                        id_raw,
                        &json!({ "ok": true, "output_path": args.output_path, "events_exported": count }).to_string(),
                        false,
                    ),
                    Err(e) => send_mcp_text(writer, id_raw, &e, true),
                }
            }
            "ps5_trace_compare_runs" => {
                let args: CompareArgs = match serde_json::from_str(arg_src) {
                    Ok(a) => a,
                    Err(e) => {
                        return send_mcp_text(writer, id_raw, &format!("Invalid arguments: {e}"), true)
                    }
                };
                match compare_snapshots(
                    Path::new(&args.snapshot_a_path),
                    Path::new(&args.snapshot_b_path),
                ) {
                    Ok(rep) => send_mcp_text(
                        writer,
                        id_raw,
                        &serde_json::to_string(&rep).unwrap_or_else(|_| "{}".into()),
                        false,
                    ),
                    Err(e) => send_mcp_text(writer, id_raw, &e, true),
                }
            }
            "ps5_trace_clear" => {
                self.store.lock().unwrap().clear();
                send_mcp_text(writer, id_raw, &json!({ "ok": true, "cleared": true }).to_string(), false);
            }
            _ => send_mcp_text(writer, id_raw, &format!("Unknown tool: {name}"), true),
        }
    }
}

struct CaptureWriter(Vec<u8>);

impl HttpWriter for CaptureWriter {
    fn write_all(&mut self, data: &[u8]) -> bool {
        self.0.extend_from_slice(data);
        true
    }
}

fn extract_http_body(raw: &[u8]) -> Option<&[u8]> {
    raw.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| &raw[pos + 4..])
}

fn run_stdio(handler: &mut TraceHandler) -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut cap = CaptureWriter(Vec::new());
        handle_mcp_http(HttpMethod::Post, trimmed, handler, &mut cap);
        if let Some(body) = extract_http_body(&cap.0) {
            if !body.is_empty() {
                stdout.write_all(body)?;
                stdout.write_all(b"\n")?;
                stdout.flush()?;
            }
        }
    }
    Ok(())
}

fn spawn_udp_collector(bind_host: &str, udp_port: u16, store: Arc<Mutex<TraceStore>>) -> u16 {
    let sock = match UdpSocket::bind((bind_host, udp_port)) {
        Ok(s) => s,
        Err(_) => match UdpSocket::bind((bind_host, 0)) {
            Ok(s) => s,
            Err(_) => return 0,
        },
    };
    let actual_port = sock.local_addr().map(|a| a.port()).unwrap_or(0);
    thread::spawn(move || {
        let mut buf = [0u8; 2048];
        loop {
            if let Ok((n, _)) = sock.recv_from(&mut buf) {
                let mut off = 0usize;
                while off + 64 <= n {
                    if let Some(pkt) = ps5_trace_client::TracePacket::decode(&buf[off..off + 64]) {
                        if let Ok(mut guard) = store.lock() {
                            guard.push_packet(pkt);
                        }
                    }
                    off += 64;
                }
            }
        }
    });
    actual_port
}

fn main() {
    let mut transport = env::var("PS5_TRACE_TRANSPORT").unwrap_or_else(|_| "http".into());
    let mut host = env::var("PS5_TRACE_HOST").unwrap_or_else(|_| DEFAULT_HOST.into());
    let mut port: u16 = env::var("PS5_TRACE_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_PORT);
    let mut udp_port: u16 = env::var("PS5_TRACE_UDP_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(DEFAULT_UDP_PORT);
    let mut token = env::var("PS5_TRACE_PIN")
        .or_else(|_| env::var("PS5_TRACE_TOKEN"))
        .ok()
        .filter(|s| !s.is_empty());

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--transport" => {
                if let Some(v) = args.next() {
                    transport = v;
                }
            }
            "--host" => {
                if let Some(v) = args.next() {
                    host = v;
                }
            }
            "--port" => {
                if let Some(v) = args.next() {
                    if let Ok(p) = v.parse() {
                        port = p;
                    }
                }
            }
            "--udp-port" => {
                if let Some(v) = args.next() {
                    if let Ok(p) = v.parse() {
                        udp_port = p;
                    }
                }
            }
            "--token" | "--pin" => {
                if let Some(v) = args.next() {
                    if !v.is_empty() {
                        token = Some(v);
                    }
                }
            }
            "--version" | "-V" => {
                println!("ps5-trace-mcp {VERSION}");
                return;
            }
            "--help" | "-h" => {
                println!("ps5-trace-mcp {VERSION}");
                println!("Usage: ps5-trace-mcp [--transport http|stdio] [--host 127.0.0.1] [--port 8801] [--udp-port 9105] [--token PIN]");
                return;
            }
            _ => {}
        }
    }

    let store = Arc::new(Mutex::new(TraceStore::default()));
    let active_udp = spawn_udp_collector(&host, udp_port, Arc::clone(&store));
    let mut handler = TraceHandler {
        store: Arc::clone(&store),
        udp_port: active_udp,
    };

    if transport == "stdio" {
        if let Err(e) = run_stdio(&mut handler) {
            eprintln!("ps5-trace-mcp stdio error: {e}");
            std::process::exit(1);
        }
        return;
    }

    let mut auth_pin: Option<AuthGuard> = token.as_deref().and_then(|t| {
        if t.len() == 6 && t.bytes().all(|b| b.is_ascii_digit()) {
            let mut arr = [0u8; 6];
            arr.copy_from_slice(t.as_bytes());
            Some(AuthGuard::new(arr))
        } else {
            None
        }
    });

    let bind_addr = format!("{host}:{port}");
    let listener = TcpListener::bind(&bind_addr).unwrap_or_else(|e| {
        eprintln!("Failed to bind {bind_addr}: {e}");
        std::process::exit(1);
    });
    let actual_port = listener.local_addr().map(|a| a.port()).unwrap_or(port);
    let start = Instant::now();

    println!("READY {actual_port} {active_udp}");
    let _ = io::stdout().flush();

    for stream in listener.incoming().flatten() {
        let _ = stream.set_read_timeout(Some(Duration::from_millis(1500)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));
        let Ok(mut writer) = stream.try_clone() else {
            continue;
        };
        let mut reader = BufReader::new(stream);
        let mut first = String::new();
        if reader.read_line(&mut first).unwrap_or(0) == 0 {
            continue;
        }
        let Some(req) = parse_http_request_line(&first) else {
            continue;
        };
        let mut pin_hdr = String::new();
        let mut content_len = 0usize;
        loop {
            let mut h = String::new();
            let n = reader.read_line(&mut h).unwrap_or(0);
            if n == 0 || h == "\r\n" || h == "\n" {
                break;
            }
            if let Some(p) = parse_pin_header(&h) {
                pin_hdr = p.to_string();
            } else if let Some(cl) = parse_content_length_header(&h) {
                content_len = cl;
            }
        }
        let mut body_bytes = vec![0u8; content_len];
        if content_len > 0 && reader.read_exact(&mut body_bytes).is_err() {
            continue;
        }
        let body = String::from_utf8_lossy(&body_bytes).to_string();

        if req.method == HttpMethod::Options {
            send_cors_preflight(&mut writer);
        } else if req.path == "/favicon.ico" {
            send_http_response(&mut writer, "204 No Content", "text/plain", b"", true);
        } else if req.method == HttpMethod::Get && (req.path == "/" || req.path == "/index.html") {
            send_http_response(
                &mut writer,
                "200 OK",
                "text/html; charset=utf-8",
                WEB_UI_HTML.as_bytes(),
                true,
            );
        } else if req.method == HttpMethod::Get && req.path == "/api/status" {
            let st = store.lock().unwrap();
            let resp = json!({
                "ok": true,
                "name": "ps5-trace-mcp",
                "version": VERSION,
                "udp_port": active_udp,
                "frames": st.frame_count(),
                "spans": st.span_count()
            })
            .to_string();
            send_http_response(&mut writer, "200 OK", "application/json", resp.as_bytes(), true);
        } else if req.path == "/mcp" || req.path == "/mcp/" {
            if req.method == HttpMethod::Get || req.method == HttpMethod::Delete {
                handle_mcp_http(req.method, "", &mut handler, &mut writer);
                continue;
            }
            if let Some(ref mut guard) = auth_pin {
                if pin_hdr.is_empty() {
                    send_pin_required(&mut writer);
                    continue;
                }
                match guard.verify(pin_hdr.as_bytes(), start.elapsed().as_millis() as u64) {
                    AuthOutcome::Accepted => {}
                    other => {
                        send_auth_failure(&mut writer, other);
                        continue;
                    }
                }
            } else if let Some(ref tok) = token {
                if pin_hdr.is_empty() {
                    send_pin_required(&mut writer);
                    continue;
                }
                if pin_hdr != *tok {
                    send_http_response(
                        &mut writer,
                        "401 Unauthorized",
                        "application/json",
                        b"{\"ok\":false,\"error\":\"invalid_token\"}",
                        true,
                    );
                    continue;
                }
            }
            handle_mcp_http(req.method, &body, &mut handler, &mut writer);
        } else {
            send_http_response(
                &mut writer,
                "404 Not Found",
                "application/json",
                b"{\"ok\":false,\"error\":\"not_found\"}",
                true,
            );
        }
    }
}
