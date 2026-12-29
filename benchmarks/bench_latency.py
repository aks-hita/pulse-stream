"""Reproducible load & latency benchmark against the running PulseStream stack.

Sweeps producer speed multipliers (1x, 5x, 15x, 30x) and records live
throughput, per-stage p50/p95/p99 latency, SNR, and DLQ counts to Markdown.
"""

from __future__ import annotations

import argparse
import json
import time
import urllib.request
from pathlib import Path


def http_get_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def http_post_json(url: str, body: dict) -> dict:
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def run_benchmark(api_base: str, speeds: list[float], settle_sec: float, sample_sec: float, out_path: Path) -> None:
    rows: list[str] = [
        "# PulseStream Live Pipeline Benchmark",
        "",
        f"Measured against `{api_base}` (settle={settle_sec}s, sample={sample_sec}s per tier).",
        "",
        "| Speed | Backend | Chunks/s | E2E p50 (ms) | E2E p95 (ms) | E2E p99 (ms) | DSP p95 (ms) | Infer p95 (ms) | Avg SNR (dB) | DLQ |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]

    for spd in speeds:
        print(f"[bench] Setting speed={spd}x...")
        http_post_json(f"{api_base}/api/control", {"speed": spd})
        time.sleep(settle_sec)

        snaps = []
        end_t = time.time() + sample_sec
        while time.time() < end_t:
            data = http_get_json(f"{api_base}/api/snapshot")
            tel = data.get("telemetry") or {}
            if tel:
                snaps.append(tel)
            time.sleep(1.0)

        if not snaps:
            print(f"[bench] No telemetry received at {spd}x; skipping.")
            continue

        last = snaps[-1]
        lat = last.get("latency_ms", {})
        e2e = lat.get("e2e", {})
        dsp = lat.get("dsp", {})
        inf = lat.get("infer", {})
        avg_cps = sum(float(s.get("chunks_per_sec", 0.0)) for s in snaps) / len(snaps)
        row = (
            f"| {spd:.0f}x | `{last.get('backend', '?')}` | {avg_cps:.1f} | "
            f"{e2e.get('p50', 0):.2f} | {e2e.get('p95', 0):.2f} | {e2e.get('p99', 0):.2f} | "
            f"{dsp.get('p95', 0):.2f} | {inf.get('p95', 0):.2f} | "
            f"{last.get('avg_snr_db', 0):.1f} | {last.get('dlq_count', 0)} |"
        )
        print(row)
        rows.append(row)

    # Restore real-time 1x after benchmark
    http_post_json(f"{api_base}/api/control", {"speed": 1.0})
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(rows) + "\n", encoding="utf-8")
    print(f"[bench] Saved report to {out_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default="http://localhost:8000")
    parser.add_argument("--speeds", default="1,5,15,30")
    parser.add_argument("--settle", type=float, default=3.0)
    parser.add_argument("--sample", type=float, default=6.0)
    parser.add_argument("--out", default="benchmarks/results.md")
    args = parser.parse_args()
    speed_list = [float(x.strip()) for x in args.speeds.split(",") if x.strip()]
    run_benchmark(args.api.rstrip("/"), speed_list, args.settle, args.sample, Path(args.out))
