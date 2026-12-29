"""Train & compare:
1) Classical ML baseline (morphological stats + Logistic Regression) [Assessment Module 3A]
2) Compact PyTorch 1D-CNN exported to ONNX for sub-5ms CPU streaming [Module 3B + 5]

Evaluates strictly on unseen DS2 patient records using Macro-F1, Precision, Recall,
and Confusion Matrix [Assessment Module 4].
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import torch
import torch.nn as nn
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report, confusion_matrix, f1_score
from sklearn.utils.class_weight import compute_class_weight
from torch.utils.data import DataLoader, TensorDataset

from common.schemas import BEAT_CLASSES

BEAT_WINDOW = 250


def extract_stat_features(X: np.ndarray) -> np.ndarray:
    """Simple statistical & morphology features for the classical ML baseline."""
    mean = X.mean(axis=1, keepdims=True)
    std = X.std(axis=1, keepdims=True)
    mx = X.max(axis=1, keepdims=True)
    mn = X.min(axis=1, keepdims=True)
    qrs = X[:, 70:112]
    qrs_energy = np.square(qrs).mean(axis=1, keepdims=True)
    qrs_width = (np.abs(qrs) > 0.85).sum(axis=1, keepdims=True).astype(np.float32)
    t_wave = X[:, 135:205]
    t_mean = t_wave.mean(axis=1, keepdims=True)
    t_min = t_wave.min(axis=1, keepdims=True)
    return np.hstack([mean, std, mx, mn, qrs_energy, qrs_width, t_mean, t_min])


class CompactEcgCNN(nn.Module):
    """Lightweight 1D-CNN (~45k params) tuned for low-latency CPU ONNX inference."""

    def __init__(self, num_classes: int = 5) -> None:
        super().__init__()
        self.net = nn.Sequential(
            nn.Conv1d(1, 24, kernel_size=7, padding=3),
            nn.BatchNorm1d(24),
            nn.ReLU(),
            nn.MaxPool1d(2),
            nn.Conv1d(24, 48, kernel_size=5, padding=2),
            nn.BatchNorm1d(48),
            nn.ReLU(),
            nn.MaxPool1d(2),
            nn.Conv1d(48, 64, kernel_size=3, padding=1),
            nn.BatchNorm1d(64),
            nn.ReLU(),
            nn.AdaptiveAvgPool1d(1),
        )
        self.head = nn.Sequential(
            nn.Flatten(),
            nn.Dropout(0.25),
            nn.Linear(64, num_classes),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.head(self.net(x))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--models-dir", default="models")
    parser.add_argument("--epochs", type=int, default=12)
    parser.add_argument("--batch-size", type=int, default=256)
    args = parser.parse_args()

    data_path = Path(args.data_dir) / "mitbih_beats.npz"
    if not data_path.exists():
        raise FileNotFoundError(f"Missing {data_path}. Run `make data` first.")

    models_dir = Path(args.models_dir)
    models_dir.mkdir(parents=True, exist_ok=True)

    npz = np.load(data_path)
    X_train, y_train = npz["X_train"], npz["y_train"]
    X_test, y_test = npz["X_test"], npz["y_test"]

    # 1) Classical Baseline
    print("=== Baseline: Morphological Features + Logistic Regression ===")
    F_tr = extract_stat_features(X_train)
    F_te = extract_stat_features(X_test)
    clf = LogisticRegression(max_iter=500, class_weight="balanced")
    clf.fit(F_tr, y_train)
    base_preds = clf.predict(F_te)
    base_macro_f1 = f1_score(y_test, base_preds, average="macro", zero_division=0)
    print(f"Baseline Macro-F1 (DS2 unseen patients): {base_macro_f1:.4f}")

    # 2) Compact 1D-CNN with class-weighted cross-entropy
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"\n=== Compact 1D-CNN Training on {device} ===")

    classes = np.arange(len(BEAT_CLASSES))
    weights = compute_class_weight(class_weight="balanced", classes=classes, y=y_train)
    # Dampen extreme minority weights slightly for stable gradients
    weights = np.clip(weights, 0.5, 12.0)
    class_w = torch.tensor(weights, dtype=torch.float32, device=device)

    train_ds = TensorDataset(
        torch.from_numpy(X_train).unsqueeze(1).float(),
        torch.from_numpy(y_train).long(),
    )
    train_loader = DataLoader(train_ds, batch_size=args.batch_size, shuffle=True)

    X_te_t = torch.from_numpy(X_test).unsqueeze(1).float().to(device)
    model = CompactEcgCNN(num_classes=len(BEAT_CLASSES)).to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=1e-3, weight_decay=1e-4)
    crit = nn.CrossEntropyLoss(weight=class_w)

    history = {"train_loss": [], "val_macro_f1": []}
    for epoch in range(1, args.epochs + 1):
        model.train()
        total_loss = 0.0
        for bx, by in train_loader:
            bx, by = bx.to(device), by.to(device)
            opt.zero_grad()
            loss = crit(model(bx), by)
            loss.backward()
            opt.step()
            total_loss += float(loss.item()) * len(bx)
        avg_loss = total_loss / len(train_ds)

        model.eval()
        with torch.no_grad():
            preds = []
            for start in range(0, len(X_te_t), 1024):
                logits = model(X_te_t[start : start + 1024])
                preds.append(logits.argmax(dim=1).cpu().numpy())
            y_pred = np.concatenate(preds)
        macro_f1 = f1_score(y_test, y_pred, average="macro", zero_division=0)
        history["train_loss"].append(round(avg_loss, 4))
        history["val_macro_f1"].append(round(float(macro_f1), 4))
        print(f"Epoch {epoch:02d}/{args.epochs} | loss={avg_loss:.4f} | DS2 macro-F1={macro_f1:.4f}")

    label_ids = list(range(len(BEAT_CLASSES)))
    report = classification_report(
        y_test,
        y_pred,
        labels=label_ids,
        target_names=list(BEAT_CLASSES),
        zero_division=0,
        output_dict=True,
    )
    cm = confusion_matrix(y_test, y_pred, labels=label_ids)

    print("\n=== DS2 Classification Report ===")
    print(
        classification_report(
            y_test, y_pred, labels=label_ids, target_names=list(BEAT_CLASSES), zero_division=0
        )
    )

    summary = {
        "baseline_macro_f1": round(float(base_macro_f1), 4),
        "cnn_macro_f1": round(float(history["val_macro_f1"][-1]), 4),
        "history": history,
        "report": report,
        "confusion_matrix": cm.tolist(),
    }
    (models_dir / "eval_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    torch.save(model.state_dict(), models_dir / "ecg_cnn.pt")

    # Export ONNX model for real-time CPU stream processor
    onnx_path = models_dir / "ecg_cnn.onnx"
    model_cpu = model.to("cpu").eval()
    dummy = torch.randn(1, 1, BEAT_WINDOW, dtype=torch.float32)
    export_kwargs = dict(
        input_names=["ecg_window"],
        output_names=["logits"],
        dynamic_axes={"ecg_window": {0: "batch"}, "logits": {0: "batch"}},
        opset_version=17,
    )
    try:
        # Force legacy TorchScript exporter on PyTorch 2.9+ (avoids missing onnxscript error)
        torch.onnx.export(model_cpu, dummy, str(onnx_path), dynamo=False, **export_kwargs)
    except TypeError:
        torch.onnx.export(model_cpu, dummy, str(onnx_path), **export_kwargs)
    print(f"Exported ONNX model -> {onnx_path}")


if __name__ == "__main__":
    main()
