"""Download PhysioNet MIT-BIH Arrhythmia Database and build a leak-free
DS1/DS2 patient-level split for training, evaluation, and live stream replay.

AAMI EC57 mapping:
  N (0): Normal / LBBB / RBBB / nodal escape
  S (1): Supraventricular ectopic (APC, aberrant, nodal premature)
  V (2): Ventricular ectopic (PVC, ventricular escape)
  F (3): Fusion beat
  Q (4): Unknown / paced / unclassifiable
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import wfdb

from common.dsp import StreamingEcgFilter, estimate_snr_db, normalize_beat_window

# Classic de Chazal et al. (2004) patient-level split — prevents identity leakage
DS1_RECORDS = [
    "101", "106", "108", "109", "112", "114", "115", "116", "118", "119",
    "122", "124", "201", "203", "205", "207", "208", "209", "215", "220",
    "223", "230",
]
DS2_RECORDS = [
    "100", "103", "105", "111", "113", "117", "121", "123", "200", "202",
    "210", "212", "213", "214", "219", "221", "222", "228", "231", "232",
    "233", "234",
]

AAMI_MAP = {
    "N": 0, "L": 0, "R": 0, "e": 0, "j": 0,
    "A": 1, "a": 1, "J": 1, "S": 1,
    "V": 2, "E": 2,
    "F": 3,
    "/": 4, "f": 4, "Q": 4,
}

PRE_R = 90
POST_R = 160
BEAT_WINDOW = PRE_R + POST_R


def extract_record(record_id: str, cache_dir: Path) -> tuple[np.ndarray, np.ndarray, np.ndarray, float]:
    rec_path = cache_dir / record_id
    if not rec_path.with_suffix(".hea").exists():
        wfdb.dl_database("mitdb", dl_dir=str(cache_dir), records=[record_id])

    record = wfdb.rdrecord(str(rec_path))
    ann = wfdb.rdann(str(rec_path), "atr")
    raw = record.p_signal[:, 0].astype(np.float32)
    fs = int(record.fs)

    # Filter causally so train/test match live streaming processor exactly
    filt = StreamingEcgFilter(fs=fs)
    filtered = filt.process(raw)
    snr_db = estimate_snr_db(raw, filtered)

    windows: list[np.ndarray] = []
    labels: list[int] = []
    for sample_idx, sym in zip(ann.sample, ann.symbol):
        label = AAMI_MAP.get(sym)
        if label is None:
            continue
        start = int(sample_idx) - PRE_R
        end = int(sample_idx) + POST_R
        if start < 0 or end > len(filtered):
            continue
        win = normalize_beat_window(filtered[start:end])
        windows.append(win)
        labels.append(label)

    X = np.stack(windows, axis=0) if windows else np.zeros((0, BEAT_WINDOW), dtype=np.float32)
    y = np.asarray(labels, dtype=np.int64)
    return X, y, raw, snr_db


def process_split(records: list[str], cache_dir: Path) -> tuple[np.ndarray, np.ndarray, dict[str, float]]:
    xs, ys = [], []
    snrs: dict[str, float] = {}
    for rid in records:
        print(f"  -> processing MIT-BIH record {rid}")
        x, y, _raw, snr = extract_record(rid, cache_dir)
        xs.append(x)
        ys.append(y)
        snrs[rid] = round(snr, 2)
    return np.concatenate(xs, axis=0), np.concatenate(ys, axis=0), snrs


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out-dir", default="data")
    parser.add_argument("--replay-records", default="200,208,210", help="Records saved for live producer replay")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    cache_dir = out_dir / "mitdb_raw"
    cache_dir.mkdir(parents=True, exist_ok=True)

    print("Preparing DS1 (train/val patients)...")
    X_train, y_train, snr_train = process_split(DS1_RECORDS, cache_dir)

    print("Preparing DS2 (strictly unseen test patients)...")
    X_test, y_test, snr_test = process_split(DS2_RECORDS, cache_dir)

    np.savez_compressed(out_dir / "mitbih_beats.npz", X_train=X_train, y_train=y_train, X_test=X_test, y_test=y_test)

    replay_dict: dict[str, np.ndarray] = {}
    for rid in [r.strip() for r in args.replay_records.split(",") if r.strip()]:
        _x, _y, raw, _snr = extract_record(rid, cache_dir)
        replay_dict[f"rec_{rid}"] = raw[: 360 * 300]  # First 5 minutes for compact replay
    np.savez_compressed(out_dir / "mitbih_replay.npz", **replay_dict)

    stats = {
        "train_beats": int(len(y_train)),
        "test_beats": int(len(y_test)),
        "train_class_counts": {str(i): int(np.sum(y_train == i)) for i in range(5)},
        "test_class_counts": {str(i): int(np.sum(y_test == i)) for i in range(5)},
        "avg_train_snr_db": round(float(np.mean(list(snr_train.values()))), 2),
        "avg_test_snr_db": round(float(np.mean(list(snr_test.values()))), 2),
        "split_strategy": "de Chazal DS1/DS2 strict patient-level split (zero identity leakage)",
    }
    (out_dir / "dataset_stats.json").write_text(json.dumps(stats, indent=2), encoding="utf-8")
    print(json.dumps(stats, indent=2))
    print(f"Saved {out_dir / 'mitbih_beats.npz'} and {out_dir / 'mitbih_replay.npz'}")


if __name__ == "__main__":
    main()
