# ps5-trace-mcp

> **100% Pure-Rust PS5 Frame-Time, CPU/GPU Span Profiler & Perfetto / Chrome Tracing Exporter MCP Server (with zero-alloc `#![no_std]` `ps5-trace-client` crate).**
>
> Part of the **[PS5 MCP Suite](https://renan-marcel.github.io/ps5-mcp-suite/)** · Built on [`renan-marcel/ps5-mcp-core`](https://github.com/renan-marcel/ps5-mcp-core).

## Features

- **`ps5-trace-client` (`#![no_std]`, zero dependencies):** fixed 64-byte binary UDP packet encoder (`TRC5`) designed to drop straight into PS5 Rust homebrews and Vulkan/RADV engines.
- **Background UDP collector (`:9105`)** + **Streamable HTTP MCP server (`:8801/mcp`)** + Web UI (`/`) + `--transport stdio`.
- **7 MCP tools:** `ps5_trace_status`, `ps5_trace_ingest`, `ps5_trace_frame_stats` (FPS, 1% lows, p50/p95/p99, stutters), `ps5_trace_hotspots`, `ps5_trace_export_perfetto`, `ps5_trace_compare_runs`, `ps5_trace_clear`.

## Quick Start

```bash
ps5-trace-mcp --host 127.0.0.1 --port 8801 --udp-port 9105 --token 123456
```

## License

[GPL-3.0-only](LICENSE.txt)
