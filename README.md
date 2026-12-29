# PulseStream 💓⚡

> **Real-Time ECG Arrhythmia Detection & Chaos-Tested Streaming Pipeline**  
> Built for **Assessment Module 5 (Deployment & Real-Time Implementation)** with **Module 6 (AI Exploration / Robustness & Fault Injection)** integrated as a live interactive lab. Runs **100% free in GitHub Codespaces** with zero local Docker disk usage.

---

## Architecture

```mermaid
flowchart LR
    P["Producer (Python)<br/>MIT-BIH Replay / Synth ECG<br/>1x–30x + Chaos Faults"]
    K["Redpanda (Kafka API)<br/>ecg.raw · ecg.beats<br/>ecg.alerts · ecg.dlq"]
    S["Stream Processor<br/>Causal sosfilt DSP → Watermark<br/>R-Peak → ONNX 1D-CNN"]
    A["FastAPI Gateway<br/>Micro-batched WebSocket<br/>Prometheus /metrics"]
    U["React + TS + Canvas<br/>60 FPS Live Oscilloscope<br/>Chaos Controls & Alerts"]

    P --> K --> S --> K --> A --> U
    S -. "Late / corrupt<br/>packets" .-> K
```

### Key Engineering Decisions
- **Strictly causal streaming DSP (`scipy.signal.sosfilt`)** with per-patient persistent filter state (`zi`) across chunks — avoids non-causal `filtfilt` look-ahead leakage.
- **Event-time vs. processing-time watermarking** (`ALLOWED_LATENESS_MS=500`): out-of-order late packets are routed to dead-letter topic `ecg.dlq` instead of corrupting sliding windows.
- **Signal Quality Index (SQI/SNR) + entropy confidence gate:** detached leads (`LEAD_OFF`) or noisy segments (`SNR < 6 dB`) suppress false clinical alarms and flag beats as uncertain (`Q`).
- **Leak-free MIT-BIH evaluation:** `research/prepare_mitbih.py` uses the **de Chazal DS1/DS2 strict patient-level split** (no patient appears in both train and test).
- **Zero-download first boot:** Ships with a physiologically realistic P-QRS-T synthetic generator + heuristic DSP fallback so `make up` works immediately; run `make data && make train` anytime to swap in real **PhysioNet MIT-BIH** records and the exported **ONNX 1D-CNN**.
- **Single-port Codespaces compatibility:** Vite proxies `/ws`, `/api`, `/metrics`, and `/health` to FastAPI, so forwarded port `5173` works smoothly over `*.app.github.dev` HTTPS/WSS.

---

## Run Online (GitHub Codespaces — \$0, Zero Local Disk)

1. Push this folder to a new **GitHub repository**.
2. Open **Code → Codespaces → Create codespace on main** (2-core machine; free tier gives 120 core-hours/mo).
3. Inside the Codespace terminal:
   ```bash
   make up
   ```
4. Open the forwarded **`5173` (PulseStream Live Dashboard)** preview!
   - Optional observability views: **`8080`** (Redpanda Console — inspect topics, messages & lag), **`8000/metrics`** (Prometheus metrics).

> **Codespaces storage tip:** Stopped codespaces still reserve a 32 GB disk against GitHub Free's 15 GB-month quota. Commit & push your changes, then **delete** the codespace when you're done for the session (`make clean` first if you only want to free Docker volumes).

---

## Plug In Real PhysioNet MIT-BIH Data & Train the ONNX 1D-CNN

Run inside Codespaces (or free Kaggle/Colab):

```bash
# 1. Download MIT-BIH & build DS1/DS2 patient-level splits (~100 MB)
make data

# 2. Train Logistic Regression baseline + Compact 1D-CNN & export models/ecg_cnn.onnx
make train

# 3. Point producer at real MIT-BIH replay in .env & restart
#    PRODUCER_DATA_PATH=/data/mitbih_replay.npz
docker compose restart producer processor

# 4. Run Module 6 offline SNR / polarity / flatline robustness suite
make robustness

# 5. Run live throughput & p50/p95/p99 latency sweep -> benchmarks/results.md
make bench
```

---

## Assessment Rubric Mapping

| Requirement | Where It Lives |
| :--- | :--- |
| **Module 5.1 — Deployment method** (Kafka pipeline + live dashboard) | [docker-compose.yml](docker-compose.yml), [processor/main.py](processor/main.py), [dashboard/](dashboard/) |
| **Module 5.2 — Real-time data input** (streaming ECG signals) | [producer/main.py](producer/main.py) (MIT-BIH replay + synthetic multi-patient stream) |
| **Module 5.3 — Run live & record latency/speed/quality** | Telemetry bar, `/metrics`, [benchmarks/bench_latency.py](benchmarks/bench_latency.py) |
| **Module 6.1 — Unexpected / OOD inputs** | Live **Lead-Off Flatline** & **Invert Polarity** toggles + [research/robustness_eval.py](research/robustness_eval.py) |
| **Module 6.3 — Modify one condition & observe** | Live **Noise (SNR)**, **60 Hz Hum**, **Baseline Wander**, **Out-of-Order %**, **PVC Burst** controls |

---

## Switching to Aiven Free Kafka (Optional Always-On Broker)

Update `.env` with your Aiven SASL/SSL credentials (no code changes needed — handled by `common/config.py`):

```env
KAFKA_BOOTSTRAP_SERVERS=<service>.aivencloud.com:<port>
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=SCRAM-SHA-256
KAFKA_SASL_USERNAME=avnadmin
KAFKA_SASL_PASSWORD=<password>
KAFKA_SSL_CAFILE=/path/to/ca.pem
```

---

## Benchmark Results *(fill in by running `make bench` in Codespaces)*

| Speed | Backend | Chunks/s | E2E p50 (ms) | E2E p95 (ms) | E2E p99 (ms) | Avg SNR (dB) | DLQ |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1x | *pending* | — | — | — | — | — | — |
| 5x | *pending* | — | — | — | — | — | — |
| 15x | *pending* | — | — | — | — | — | — |
| 30x | *pending* | — | — | — | — | — | — |

---

## Project Layout

```text
pulse-stream/
├── .devcontainer/devcontainer.json   # GitHub Codespaces setup (Docker-in-Docker)
├── docker-compose.yml                # Redpanda (512M) + Console + pipeline + UI
├── common/                           # Config, schemas, causal sosfilt DSP, synth ECG
├── producer/                         # Multi-patient ECG producer + chaos injector
├── processor/                        # Stateful consumer, watermark DLQ, ONNX inference
├── api/                              # FastAPI WebSocket hub + /metrics + /api/control
├── dashboard/                        # React + TS + 60 FPS Canvas oscilloscope
├── research/                         # MIT-BIH prep, baseline vs 1D-CNN, Module 6 sweep
└── benchmarks/                       # Reproducible latency & throughput bench script
```

## License

MIT
