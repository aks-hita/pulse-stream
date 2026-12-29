"""Causal streaming DSP pipeline for 1D ECG signals.

Uses second-order sections (`scipy.signal.sosfilt`) with persistent filter
state (`zi`) carried across chunks so filtering is strictly causal and
suitable for real-time streams — unlike `filtfilt`, which requires future
samples and introduces look-ahead leakage.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

import numpy as np
from scipy.signal import butter, iirnotch, sosfilt, sosfilt_zi, tf2sos


def design_ecg_filters(fs: int = 360, notch_freq: float = 60.0) -> tuple[np.ndarray, np.ndarray]:
    """Return (bandpass_sos, notch_sos) for ECG denoising."""
    nyq = 0.5 * fs
    bp_sos = butter(3, [0.5 / nyq, min(40.0, nyq - 1.0) / nyq], btype="bandpass", output="sos")
    b_n, a_n = iirnotch(w0=notch_freq, Q=30.0, fs=fs)
    notch_sos = tf2sos(b_n, a_n)
    return bp_sos, notch_sos


@dataclass
class StreamingEcgFilter:
    """Stateful causal bandpass + notch filter for a single patient channel."""

    fs: int = 360
    notch_freq: float = 60.0
    bp_sos: np.ndarray = field(init=False)
    notch_sos: np.ndarray = field(init=False)
    bp_zi: np.ndarray = field(init=False)
    notch_zi: np.ndarray = field(init=False)

    def __post_init__(self) -> None:
        self.bp_sos, self.notch_sos = design_ecg_filters(self.fs, self.notch_freq)
        self.bp_zi = sosfilt_zi(self.bp_sos) * 0.0
        self.notch_zi = sosfilt_zi(self.notch_sos) * 0.0

    def process(self, chunk: np.ndarray) -> np.ndarray:
        """Filter a 1D float32/float64 chunk while preserving continuous phase state."""
        clean = np.nan_to_num(chunk.astype(np.float64, copy=False), nan=0.0, posinf=0.0, neginf=0.0)
        y, self.notch_zi = sosfilt(self.notch_sos, clean, zi=self.notch_zi)
        y, self.bp_zi = sosfilt(self.bp_sos, y, zi=self.bp_zi)
        return y.astype(np.float32)


def estimate_snr_db(raw: np.ndarray, filtered: np.ndarray) -> float:
    """Phase-invariant streaming SNR estimate (dB).

    Uses the robust MAD of the 2nd difference on `raw` (scaled by sqrt(6) for
    white noise variance) so causal `sosfilt` group delay and sharp QRS peaks
    do not artificially deflate SNR on clean ECG chunks.
    """
    sig_power = float(np.mean(np.square(filtered)))
    if sig_power < 1e-6:
        return -20.0
    if raw.size < 4:
        return 10.0
    d2 = np.diff(raw.astype(np.float64, copy=False), n=2)
    mad = float(np.median(np.abs(d2)))
    noise_std = mad / (0.6745 * np.sqrt(6.0))
    noise_power = (noise_std * noise_std) + 1e-9
    snr = 10.0 * np.log10(sig_power / noise_power)
    return float(np.clip(snr, -20.0, 40.0))


def detect_flatline(samples: np.ndarray, std_threshold: float = 0.015) -> bool:
    """Return True if a chunk looks like a detached lead or clipped flatline."""
    if samples.size == 0:
        return True
    return float(np.std(samples)) < std_threshold


def normalize_beat_window(window: np.ndarray) -> np.ndarray:
    """Z-score normalize a fixed-length beat window for ML inference."""
    mean = float(np.mean(window))
    std = float(np.std(window))
    if std < 1e-6:
        return np.zeros_like(window, dtype=np.float32)
    return ((window - mean) / std).astype(np.float32)


class StreamingRPeakDetector:
    """Lightweight causal Pan-Tompkins-inspired R-peak detector.

    Tracks an adaptive threshold over smoothed squared first-derivative energy
    with a 220 ms refractory period to prevent double-counting T-waves.
    """

    def __init__(self, fs: int = 360, refractory_ms: float = 220.0) -> None:
        self.fs = fs
        self.refractory_samples = int(fs * (refractory_ms / 1000.0))
        self.prev_sample = 0.0
        self.energy_ema = 0.01
        self.noise_ema = 0.002
        self.peak_energy_ema = 0.05
        self.last_peak_global_idx = -self.refractory_samples
        self.global_idx = 0
        self.smooth_win: deque[float] = deque(maxlen=max(3, int(fs * 0.08)))
        self.in_peak = False
        self.pending_peak_val = 0.0
        self.pending_peak_idx = 0

    def push_chunk(self, filtered: np.ndarray) -> list[int]:
        """Feed filtered chunk samples and return global sample indices of new R-peaks."""
        peaks: list[int] = []
        for x in filtered:
            val = float(x)
            diff = val - self.prev_sample
            self.prev_sample = val
            energy = diff * diff
            self.smooth_win.append(energy)
            integ = sum(self.smooth_win) / len(self.smooth_win)

            threshold = self.noise_ema + 0.35 * max(self.peak_energy_ema - self.noise_ema, 0.02)
            since_last = self.global_idx - self.last_peak_global_idx

            if integ > threshold and since_last >= self.refractory_samples:
                if not self.in_peak or abs(val) > abs(self.pending_peak_val):
                    self.in_peak = True
                    self.pending_peak_val = val
                    self.pending_peak_idx = self.global_idx
                self.peak_energy_ema = 0.9 * self.peak_energy_ema + 0.1 * integ
            else:
                if self.in_peak:
                    peaks.append(self.pending_peak_idx)
                    self.last_peak_global_idx = self.pending_peak_idx
                    self.in_peak = False
                    self.pending_peak_val = 0.0
                self.noise_ema = 0.98 * self.noise_ema + 0.02 * integ

            self.global_idx += 1
        return peaks
