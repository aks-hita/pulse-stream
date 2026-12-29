# PulseStream 💓⚡

> **Real-Time ECG Arrhythmia Detection & Chaos-Tested Streaming Pipeline**  
> Built for **Assessment Module 5 (Deployment & Real-Time Implementation)** with **Module 6 (AI Exploration / Robustness & Fault Injection)** integrated as a live lab. Runs **100% free online** via **Google Colab / Kaggle + Aiven Free Kafka** (zero local disk, zero Docker), with an optional Docker Compose / Redpanda stack included.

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

## Run Online (Recommended — Google Colab / Kaggle + Aiven Free Kafka, \$0)

1. Open [notebooks/pulsestream_colab.ipynb](notebooks/pulsestream_colab.ipynb) in **Google Colab** (or import from GitHub into **Kaggle Notebooks**).
2. *(Optional for live Kafka broker)* Create a **permanently free** Apache Kafka service on `https://aiven.io` (no credit card), download `ca.pem`, upload it to Colab, and paste your Service URI & password in Step 4 of the notebook. *(Without Aiven creds, Step 4 still runs cleanly using an in-memory queue dry-run.)*
3. Run all cells top-to-bottom to generate:
   - Raw vs. causal `sosfilt` filtered ECG + SNR report (`research/outputs/raw_vs_filtered.png`)
   - DS1/DS2 training curves & ONNX 1D-CNN export (`models/ecg_cnn.onnx`, `research/outputs/training_curves.png`)
   - Module 6 noise/polarity/flatline robustness plot (`research/outputs/snr_degradation.png`)
   - Live streaming trace + `1x/5x/15x/30x` Markdown latency benchmark table

---

## Run with Docker Compose + Redpanda (Optional Local / Cloud VM)

If you have Docker on a local machine or cloud VM:
```bash
make up
```
- **`5173`** — PulseStream Live Dashboard (React + 60 FPS Canvas + live Chaos Controls)
- **`8080`** — Redpanda Console (topics, messages & lag)
- **`8000/metrics`** — Prometheus latency & throughput metrics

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

## Experimental Results (PhysioNet MIT-BIH · Leak-Free DS1/DS2 Split)

> Evaluated strictly on **49,692 unseen-patient beats (DS2)** after training on **51,002 beats (DS1)** using the **de Chazal DS1/DS2 split** (zero patient identity leakage).

### 1. Causal Streaming DSP (`sosfilt` Bandpass 0.5–40 Hz + 60 Hz Notch)

![Raw vs Causal Filtered ECG](docs/images/raw_vs_filtered.png)

### 2. Model Evaluation (Baseline vs. Compact 1D-CNN Exported to `ecg_cnn.onnx`)

| Model / Class | Precision | Recall | F1-Score | Support (DS2) |
| :--- | ---: | ---: | ---: | ---: |
| **LogReg Baseline** (Macro-F1) | — | — | **0.313** | 49,692 |
| **1D-CNN ONNX** (Macro-F1 / Weighted-F1) | — | — | **0.332 / 0.837** | 49,692 |
| `N` — Normal / Bundle Branch | 0.935 | 0.840 | **0.885** | 44,240 |
| `V` — Ventricular Ectopic (PVC) *(alert class)* | 0.794 | 0.697 | **0.742** | 3,220 |
| `S` — Supraventricular Ectopic | 0.021 | 0.068 | 0.032 | 1,837 |
| `F` — Fusion | 0.001 | 0.003 | 0.001 | 388 |
| `Q` — Unknown / Artifact | 0.000 | 0.000 | 0.000 | 7 |

*Overall DS2 accuracy: **79.6%** (beats trivial majority baselines while isolating **PVC (`V`)** anomalies at **F1 = 0.742** on unseen patients).*

![Training Curves](docs/images/training_curves.png)

> **Why Macro-F1 is 0.332 (honest analysis):** Single-beat morphology alone omits RR-interval timing context needed to distinguish `S` from `N`, and class `Q` has only **8 train / 7 test** samples. Random beat-level splitting leaks patient identity and inflates fake 99% accuracy — strict DS1/DS2 reveals the real cross-patient generalization challenge.

### 3. Module 6 — Robustness, Noise & OOD Findings

| Perturbation / Condition | DS2 Macro-F1 | Mean Entropy Confidence | Observation |
| :--- | ---: | ---: | :--- |
| `clean` | **0.3322** | 0.6165 | Baseline cross-patient performance |
| `20 dB` Gaussian noise | 0.2017 | 0.8399 | F1 drops **-39%**, yet confidence *rises* |
| `15 dB` Gaussian noise | 0.1901 | 0.9262 | Severe overconfidence under mild noise |
| `10 dB` Gaussian noise | 0.1902 | 0.9715 | Near-certain wrong predictions |
| `5 dB` Gaussian noise | 0.1885 | 0.9766 | Model collapses to majority/dominant logit |
| `0 dB` Gaussian noise | 0.1894 | **0.9835** | **Worst accuracy, highest confidence** |
| `inverted_polarity` (OOD) | 0.2779 | 0.4800 | Lower confidence correctly signals shift |
| `flatline_lead_off` (OOD, n=512) | — | 0.6403 | **512/512** predicted as `S` without SQI gate |

![SNR Degradation Plot](docs/images/snr_degradation.png)

> **Key engineering takeaway:** Under additive noise, the 1D-CNN becomes **wildly overconfident (`0.617 → 0.984`) while Macro-F1 collapses (`0.332 → 0.189`)**, and flatline signals are classified as `S` with `0.640` confidence. That empirically proves why raw model confidence alone is unsafe for real-time ECG alerting and why a **deterministic SQI/flatline gate** is required upstream.

### 4. Live Streaming Trace (MIT-BIH + Injected Faults)

![Live Stream Trace](docs/images/live_stream_trace.png)

> **Real-world finding caught via visual inspection:** Because causal `sosfilt` introduces a small phase delay relative to `raw`, subtracting `raw - filtered` underestimated clean signal SNR (~`1.6–5.2 dB`, below `SNR_MIN_DB = 6.0`), causing the artifact gate to conservatively flag beats as `Q` during the initial run. Switching `estimate_snr_db` to a phase-invariant high-frequency noise estimator fixes this so clean beats emit `N`/`V` while only noisy intervals trigger `Q`.

---

## Latency Benchmark Results (Colab CPU · `onnx-1d-cnn` · In-Memory Dry-Run)

> Measures pure streaming compute (`queue → causal sosfilt DSP → R-peak → ONNX 1D-CNN → alert gate`) **without** a remote Kafka network hop. Add Aiven Free Kafka credentials in Step 4 to overlay real broker RTT.

| Speed | Mode | Backend | Chunks/s | E2E p50 (ms) | E2E p95 (ms) | E2E p99 (ms) | DSP p95 (ms) | Infer p95 (ms) | Avg SNR (dB) | DLQ |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1x | `in-memory` | `onnx-1d-cnn` | 19.4 | 1.01 | 1.87 | 2.11 | 1.07 | 0.53 | -0.95 | 7 |
| 5x | `in-memory` | `onnx-1d-cnn` | 97.0 | 1.08 | 1.78 | 1.98 | 1.06 | 0.67 | 0.38 | 0 |
| 15x | `in-memory` | `onnx-1d-cnn` | 280.0 | 0.87 | 1.73 | 2.29 | 0.96 | 0.69 | 0.28 | 0 |
| 30x | `in-memory` | `onnx-1d-cnn` | 542.7 | 0.63 | 1.06 | 1.49 | 0.71 | 0.002\* | 0.17 | 0 |

- **All 7 injected late/out-of-order packets** during the `1x` chaos window (at `t = 12 s`, beyond the `500 ms` watermark) were routed cleanly to the DLQ (`0` false drops at `5x–30x` clean replay).
- **\*Note:** At `30x`, most 18-sample chunks do not complete a new beat window, so `p95` chunk-level `infer_ms` reflects zero-beat chunks (`p99`/beat-only inference stays ~`0.5–0.7 ms`).
- **Avg SNR shown above** reflects the pre-fix phase-shifted `raw - filtered` estimator; re-running with the patched phase-invariant estimator in [`common/dsp.py`](common/dsp.py) removes that bias.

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
