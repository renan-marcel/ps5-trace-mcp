"""Official MCP Python SDK E2E test for ps5-trace-mcp (Streamable HTTP + UDP)."""

from __future__ import annotations

import json
import os
import socket
import struct
import subprocess
import time
from pathlib import Path

import httpx
import pytest
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

ROOT = Path(__file__).resolve().parent.parent


def _encode_packet(kind: int, cat: int, tid: int, frame_id: int, start_us: int, dur_us: int, name: str) -> bytes:
    nb = name.encode("utf-8")[:32].ljust(32, b"\x00")
    return struct.pack("<IBBHQQQ", 0x54524335, kind, cat, tid, frame_id, start_us, dur_us) + nb


@pytest.mark.asyncio
async def test_ps5_trace_mcp_streamable_http_and_udp_e2e(tmp_path: Path) -> None:
    pin = "880100"
    snap_a = tmp_path / "run_a.json"
    snap_b = tmp_path / "run_b.json"
    perfetto_out = tmp_path / "trace.perfetto.json"

    bin_name = "ps5-trace-mcp.exe" if os.name == "nt" else "ps5-trace-mcp"
    exe = ROOT / "target" / "debug" / bin_name
    if not exe.exists():
        subprocess.run(["cargo", "build", "--bin", "ps5-trace-mcp"], cwd=ROOT, check=True)

    proc = subprocess.Popen(
        [str(exe), "--host", "127.0.0.1", "--port", "0", "--udp-port", "0", "--token", pin],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stdout is not None
        ready = proc.stdout.readline().strip()
        assert ready.startswith("READY "), f"unexpected startup: {ready}"
        _, http_port_s, udp_port_s = ready.split()
        port = int(http_port_s)
        udp_port = int(udp_port_s)
        url = f"http://127.0.0.1:{port}/mcp"

        # Send real binary TRC5 UDP packets simulating a PS5 homebrew
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        for i in range(10):
            dur = 25_000 if i == 9 else 16_000
            sock.sendto(_encode_packet(1, 1, 0, i, i * 16_666, dur, "frame"), ("127.0.0.1", udp_port))
            sock.sendto(_encode_packet(2, 1, 1, i, i * 16_666, 4_200, "vkQueueSubmit"), ("127.0.0.1", udp_port))
        sock.close()
        time.sleep(0.15)

        async with httpx.AsyncClient(headers={"Authorization": f"Bearer {pin}"}) as hc:
            async with streamable_http_client(url, http_client=hc) as (r, w):
                async with ClientSession(r, w) as s:
                    init = await s.initialize()
                    assert init.server_info.name == "ps5-trace-mcp"

                    st = json.loads((await s.call_tool("ps5_trace_status", {})).content[0].text)
                    assert st["frames"] == 10
                    assert st["spans"] == 10

                    fs = json.loads(
                        (
                            await s.call_tool(
                                "ps5_trace_frame_stats",
                                {"stutter_threshold_ms": 16.67, "save_snapshot_path": str(snap_a)},
                            )
                        ).content[0].text
                    )
                    assert fs["stutter_count"] == 1
                    assert fs["hotspots"][0]["name"] == "vkQueueSubmit"

                    exp = json.loads(
                        (
                            await s.call_tool(
                                "ps5_trace_export_perfetto", {"output_path": str(perfetto_out)}
                            )
                        ).content[0].text
                    )
                    assert exp["events_exported"] == 20
                    assert perfetto_out.exists()

                    await s.call_tool("ps5_trace_clear", {})
                    await s.call_tool(
                        "ps5_trace_ingest",
                        {
                            "events": [
                                {"kind": "frame", "dur_us": 12000, "frame_id": 1, "name": "frame"},
                                {"kind": "span", "category": "gpu", "dur_us": 2000, "frame_id": 1, "name": "vkQueueSubmit"},
                            ]
                        },
                    )
                    await s.call_tool(
                        "ps5_trace_frame_stats",
                        {"stutter_threshold_ms": 16.67, "save_snapshot_path": str(snap_b)},
                    )
                    cmp = json.loads(
                        (
                            await s.call_tool(
                                "ps5_trace_compare_runs",
                                {"snapshot_a_path": str(snap_a), "snapshot_b_path": str(snap_b)},
                            )
                        ).content[0].text
                    )
                    assert cmp["improved"] is True
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3)
