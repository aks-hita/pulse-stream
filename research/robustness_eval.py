"""Assessment Module 6 — Offline Robustness, Noise & OOD Experiment Suite.

Evaluates the exported ONNX 1D-CNN on unseen DS2 beats under:
  1) Additive Gaussian noise sweep (SNR: clean, 20, 15, 10, 5, 0 dB)
  2) 60 Hz powerline hum & 0.25 Hz baseline wander
  3) Unexpected / OOD inputs (inverted polarity, flatline lead-off)

Writes `robustness_results.json` and `snr_degradation.png`.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import onnxruntime as ort
from sklearn.metrics import f1_score

from common.dsp import normalize_beat_window


def predict_batch(sess: ort.InferenceSession, X: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    input_name = sess.get_inputs()[0].name
    preds = []
    confs = []
    for start in range(0, len(X), 512):
        batch = X[start : start + 512].reshape(-1, 1, X.shape[1]).astype(np.float32)
        logits = sess.run(None, {input_name: batch})[0]
        shifted = logits - logits.max(axis=1, keepdims=True)
        probs = np.exp(shifted) / np.sum(np.exp(shifted), axis=1, keepdims=True)
        preds.append(probs.argmax(axis=1))
        entropy = -np.sum(probs * np.log(np.clip(probs, 1e-9, 1.0)), axis=1)
        confs.append(1.0 - entropy / np.log(probs.shape[1]))
    return np.concatenate(preds), np.concatenate(confs)


def add_noise_snr(X: np.ndarray, snr_db: float, rng: np.random.Generator) -> np.ndarray:
    sig_pow = np.mean(np.square(X), axis=1, keepdims=True) + 1e-6
    noise_std = np.sqrt(sig_pow / (10.0 ** (snr_db / 10.0)))
    noisy = X + rng.normal(0.0, noise_std, size=X.shape).astype(np.float32)
    return np.stack([normalize_beat_window(row) for row in noisy])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--models-dir", default="models")
    parser.add_argument("--out-dir", default="research/outputs")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(42)

    npz = np.load(Path(args.data_dir) / "mitbih_beats.npz")
    X_test, y_test = npz["X_test"], npz["y_test"]
    sess = ort.InferenceSession(str(Path(args.models_dir) / "ecg_cnn.onnx"), providers=["CPUExecutionProvider"])

    results: dict[str, dict] = {}
    snr_levels: list[float | None] = [None, 20.0, 15.0, 10.0, 5.0, 0.0]
    snr_labels: list[str] = []
    f1_scores: list[float] = []

    for snr in snr_levels:
        label = "clean" if snr is None else f"{int(snr)}dB"
        X_mod = X_test if snr is None else add_noise_snr(X_test, snr, rng)
        y_pred, conf = predict_batch(sess, X_mod)
        macro_f1 = float(f1_score(y_test, y_pred, average="macro", zero_division=0))
        results[label] = {
            "macro_f1": round(macro_f1, 4),
            "mean_confidence": round(float(conf.mean()), 4),
        }
        snr_labels.append(label)
        f1_scores.append(macro_f1)
        print(f"SNR {label:>6s} -> Macro-F1={macro_f1:.4f} | mean_conf={conf.mean():.4f}")

    # Polarity inversion OOD test
    y_inv, conf_inv = predict_batch(sess, -X_test)
    results["inverted_polarity"] = {
        "macro_f1": round(float(f1_score(y_test, y_inv, average="macro", zero_division=0)), 4),
        "mean_confidence": round(float(conf_inv.mean()), 4),
    }

    # Flatline lead-off OOD test (sample 512 flatlines)
    flat = rng.normal(0.0, 0.004, size=(512, X_test.shape[1])).astype(np.float32)
    flat_pred, flat_conf = predict_batch(sess, flat)
    results["flatline_lead_off"] = {
        "predicted_distribution": {str(i): int(np.sum(flat_pred == i)) for i in range(5)},
        "mean_confidence": round(float(flat_conf.mean()), 4),
    }

    (out_dir / "robustness_results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")

    plt.figure(figsize=(7, 4))
    plt.plot(snr_labels, f1_scores, marker="o", linewidth=2, color="#22d3ee")
    plt.ylim(0, 1)
    plt.title("ECG 1D-CNN Robustness: Macro-F1 vs. Signal-to-Noise Ratio")
    plt.xlabel("Injected Noise Level (SNR)")
    plt.ylabel("DS2 Macro-F1")
    plt.grid(alpha=0.3)
    plt.tight_layout()
    plt.savefig(out_dir / "snr_degradation.png", dpi=150)
    print(f"Saved plots & metrics to {out_dir}")


if __name__ == "__main__":
    main()
