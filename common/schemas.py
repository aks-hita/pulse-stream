from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

# Simplified clinical beat labels aligned with AAMI groupings
BEAT_CLASSES = ("N", "S", "V", "F", "Q")
BEAT_CLASS_NAMES = {
    "N": "Normal",
    "S": "Supraventricular Ectopic",
    "V": "Ventricular Ectopic (PVC)",
    "F": "Fusion",
    "Q": "Unknown / Artifact",
}


@dataclass
class ControlCommand:
    """Live runtime command published to ecg.control for Module 6 demos."""

    speed: float = 1.0
    noise_snr_db: float | None = None
    powerline_hum: bool = False
    baseline_wander: bool = False
    drop_rate: float = 0.0
    out_of_order_rate: float = 0.0
    lead_off: bool = False
    inject_pvc_burst: bool = False
    invert_polarity: bool = False
    target_patient: str = "all"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class BeatMarker:
    """Classified heartbeat event localized inside a streamed chunk."""

    sample_idx: int
    label: str
    confidence: float
    rr_ms: float | None
    heart_rate_bpm: float | None
    flagged_uncertain: bool
    reason: str
    inference_backend: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def compute_percentiles(values: list[float]) -> dict[str, float]:
    if not values:
        return {"p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0}
    ordered = sorted(values)
    n = len(ordered)

    def pick(q: float) -> float:
        idx = min(n - 1, max(0, int(round(q * (n - 1)))))
        return round(ordered[idx], 3)

    return {
        "p50": pick(0.50),
        "p95": pick(0.95),
        "p99": pick(0.99),
        "max": round(ordered[-1], 3),
    }
