"""Physiologically realistic synthetic ECG generator for zero-download boot
and controllable Module 6 chaos/fault injection.

Produces normal sinus beats (N), premature ventricular contractions / PVCs (V),
and supraventricular ectopic beats (S) using Gaussian-sum P-QRS-T morphology.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np


def _gaussian(t: float, mu: float, sigma: float, amp: float) -> float:
    return amp * math.exp(-0.5 * ((t - mu) / sigma) ** 2)


def synthesize_beat(beat_type: str, length: int, rng: np.random.Generator) -> np.ndarray:
    """Synthesize a single normalized ECG cardiac cycle of `length` samples."""
    u = np.linspace(0.0, 1.0, length, endpoint=False)
    wave = np.empty(length, dtype=np.float32)

    if beat_type == "V":
        # Wide, bizarre QRS without preceding P-wave + discordant inverted T-wave
        for i, t in enumerate(u):
            wave[i] = (
                _gaussian(t, 0.34, 0.018, -0.22)
                + _gaussian(t, 0.40, 0.032, 1.35)
                + _gaussian(t, 0.47, 0.030, -0.78)
                + _gaussian(t, 0.68, 0.065, -0.42)
            )
    elif beat_type == "S":
        # Narrow QRS with slightly altered premature P-wave
        for i, t in enumerate(u):
            wave[i] = (
                _gaussian(t, 0.22, 0.020, 0.16)
                + _gaussian(t, 0.35, 0.010, -0.14)
                + _gaussian(t, 0.38, 0.013, 0.96)
                + _gaussian(t, 0.41, 0.012, -0.26)
                + _gaussian(t, 0.65, 0.042, 0.25)
            )
    else:
        # Normal sinus P-QRS-T morphology
        for i, t in enumerate(u):
            wave[i] = (
                _gaussian(t, 0.18, 0.026, 0.14)
                + _gaussian(t, 0.35, 0.010, -0.12)
                + _gaussian(t, 0.38, 0.013, 1.05)
                + _gaussian(t, 0.41, 0.012, -0.28)
                + _gaussian(t, 0.67, 0.048, 0.30)
            )

    jitter = rng.normal(0.0, 0.012, size=length).astype(np.float32)
    return wave + jitter


@dataclass
class SyntheticPatientStream:
    """Continuous per-patient ECG waveform source with injectable anomalies."""

    patient_id: str
    fs: int = 360
    base_hr_bpm: float = 72.0
    pvc_prob: float = 0.06
    sve_prob: float = 0.03
    seed: int = 42
    _rng: np.random.Generator = field(init=False)
    _buffer: np.ndarray = field(init=False)
    _cursor: int = 0
    _sample_clock: int = 0
    _burst_remaining: int = 0

    def __post_init__(self) -> None:
        self._rng = np.random.default_rng(self.seed)
        self._buffer = np.zeros(0, dtype=np.float32)

    def trigger_pvc_burst(self, count: int = 5) -> None:
        self._burst_remaining = max(self._burst_remaining, count)

    def _next_beat(self) -> tuple[np.ndarray, str]:
        if self._burst_remaining > 0:
            self._burst_remaining -= 1
            btype = "V"
            hr = self.base_hr_bpm * 1.25
        else:
            r = float(self._rng.random())
            if r < self.pvc_prob:
                btype = "V"
                hr = self.base_hr_bpm * 1.18
            elif r < self.pvc_prob + self.sve_prob:
                btype = "S"
                hr = self.base_hr_bpm * 1.22
            else:
                btype = "N"
                hr = self.base_hr_bpm + float(self._rng.normal(0.0, 3.0))

        hr = max(45.0, min(160.0, hr))
        beat_len = max(int(self.fs * 60.0 / hr), 120)
        return synthesize_beat(btype, beat_len, self._rng), btype

    def next_chunk(
        self,
        chunk_samples: int,
        noise_snr_db: float | None = None,
        powerline_hum: bool = False,
        baseline_wander: bool = False,
        lead_off: bool = False,
        invert_polarity: bool = False,
    ) -> tuple[np.ndarray, list[str]]:
        out = np.empty(chunk_samples, dtype=np.float32)
        labels_emitted: list[str] = []

        filled = 0
        while filled < chunk_samples:
            if self._cursor >= len(self._buffer):
                self._buffer, btype = self._next_beat()
                self._cursor = 0
                labels_emitted.append(btype)
            take = min(chunk_samples - filled, len(self._buffer) - self._cursor)
            out[filled : filled + take] = self._buffer[self._cursor : self._cursor + take]
            self._cursor += take
            filled += take

        t = (np.arange(chunk_samples, dtype=np.float32) + self._sample_clock) / float(self.fs)
        self._sample_clock += chunk_samples

        if lead_off:
            return self._rng.normal(0.0, 0.004, size=chunk_samples).astype(np.float32), ["Q"]

        if invert_polarity:
            out = -out

        if baseline_wander:
            out = out + 0.35 * np.sin(2.0 * np.pi * 0.25 * t).astype(np.float32)

        if powerline_hum:
            out = out + 0.28 * np.sin(2.0 * np.pi * 60.0 * t).astype(np.float32)

        if noise_snr_db is not None:
            sig_power = float(np.mean(np.square(out))) + 1e-6
            noise_power = sig_power / (10.0 ** (noise_snr_db / 10.0))
            out = out + self._rng.normal(0.0, math.sqrt(noise_power), size=chunk_samples).astype(
                np.float32
            )

        return out, labels_emitted
