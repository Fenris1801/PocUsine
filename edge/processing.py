"""Traitement edge : nettoyage + DSP, un résumé qualifié par seconde et par capteur.

handle() reçoit chaque SampleBlock. Le brut ne sort pas de l'edge : seuls les
résumés (indicateurs + qualité GOOD/SUSPECT/BAD) partent vers le Fog.
"""
from __future__ import annotations

import logging
import time
from collections import deque

import numpy as np
from scipy import signal, stats

from acquisition import SampleBlock

import os
import view

log = logging.getLogger("edge.processing")

DF = 1.5625                    # résolution spectrale visée (Hz)
OUT_PERIOD = 1.0               # s : un résumé par seconde et par capteur
G = 9.80665
ACCEL_FULL_SCALE = 50 * G      # ±50 g (m/s²)

BAND = {"microphone": (20.0, 3500.0)}   # défaut (10, 1000) pour les accéléros
CAL = {}                                # {"accel1": (gain, offset)} ; sinon (1, 0)
SLOW_RANGE = {"temperature": (-50.0, 200.0)}
SLOW_CUTOFF = {"temperature": 0.1}      # Hz, Butterworth ordre 2
HAMPEL_MIN_MAD = 0.1                    # plancher du MAD (capteur quantifié)


class VibChannel:
    """Signal rapide IEPE : passe-bande, fenêtre de Hann, FFT, indicateurs.
    Pas de filtre médian : un choc bref est la signature d'un roulement abîmé."""

    def __init__(self, name: str, fs: float, unit: str):
        self.name, self.fs, self.unit = name, fs, unit
        self.n = int(round(fs / DF))                  # 2048 à 3200 Hz, 5120 à 8000 Hz
        lo, hi = BAND.get(name, (10.0, 1000.0))
        self.lo, self.hi = lo, min(hi, 0.45 * fs)
        self.sos = signal.butter(4, [self.lo, self.hi], "bandpass", fs=fs, output="sos")
        self.zi = np.zeros((self.sos.shape[0], 2))
        self.buf = np.zeros(0)
        self.since = 0
        self.gain, self.offset = CAL.get(name, (1.0, 0.0))
        self.saturated = 0
        self.invalid = 0
        self.full_scale = ACCEL_FULL_SCALE if unit == "m/s^2" else None

    def push(self, block: SampleBlock):
        x = np.asarray(block.values, dtype=float) * self.gain + self.offset   # 1. calibration
        finite = np.isfinite(x)                                              # 2. validation
        if not finite.all():
            self.invalid += int((~finite).sum())
            x = np.nan_to_num(x)
        if self.full_scale and np.any(np.abs(x) >= 0.98 * self.full_scale):
            self.saturated += 1
        y, self.zi = signal.sosfilt(self.sos, x, zi=self.zi)                 # 3. filtrage
        self.buf = np.concatenate((self.buf, y))[-self.n:]
        self.since += len(y)
        if self.since < self.fs * OUT_PERIOD or len(self.buf) < self.n:
            return None
        self.since = 0
        return self._summary(block.t0 + len(block.values) / block.rate)

    def _summary(self, t: float) -> dict:
        w = self.buf
        std = float(np.std(w))
        if std < 1e-9 or self.invalid > 0.1 * self.n:
            quality = "BAD"                    # valeur bloquée ou trop de NaN
        elif self.saturated or self.invalid:
            quality = "SUSPECT"
        else:
            quality = "GOOD"
        self.saturated = self.invalid = 0

        spec = np.abs(np.fft.rfft(w * np.hanning(self.n))) / self.n
        freqs = np.fft.rfftfreq(self.n, 1 / self.fs)
        edges = np.linspace(self.lo, self.hi, 9)                             # 8 bandes
        bands = [float(np.sum(spec[(freqs >= a) & (freqs < b)] ** 2))
                 for a, b in zip(edges[:-1], edges[1:])]

        ind = {
            "rms": std,
            "peak": float(np.max(np.abs(w))),
            "crest": float(np.max(np.abs(w)) / std) if std > 0 else 0.0,
            "kurtosis": float(stats.kurtosis(w, fisher=False)),             # > 3 : chocs
            "dominant_hz": float(freqs[1 + np.argmax(spec[1:])]),
            "bands": bands,
        }
        if self.unit == "m/s^2":
            ind["velocity_rms_mm_s"] = self._velocity_rms()                  # ISO 20816
        out = {"sensor": self.name, "unit": self.unit, "t": t,
               "quality": quality, "indicators": ind}
        if VIEW:
            m = (freqs >= self.lo) & (freqs <= self.hi)
            out["spectrum"] = {"freqs": freqs[m].tolist(),
                               "amp": (4 * spec[m]).tolist()}   # ×4 : compense la fenêtre de Hann
        return out
    
    def _velocity_rms(self) -> float:
        """Intégration spectrale de l'accélération : V(f) = A(f) / (2πf), 10 Hz–1 kHz."""
        X = np.fft.rfft(self.buf)
        f = np.fft.rfftfreq(self.n, 1 / self.fs)
        m = (f >= 10.0) & (f <= 1000.0)
        V = np.zeros_like(X)
        V[m] = X[m] / (2 * np.pi * f[m])
        v = np.fft.irfft(V, self.n)
        return float(np.std(v) * 1000.0)                                     # m/s -> mm/s


class SlowChannel:
    """Signal lent IO-Link : calibration, plage, Hampel (5 pts), Butterworth, pente."""

    def __init__(self, name: str, fs: float, unit: str):
        self.name, self.unit, self.fs = name, unit, fs
        self.lo, self.hi = SLOW_RANGE.get(name, (-np.inf, np.inf))
        self.win = deque(maxlen=5)
        self.sos = signal.butter(2, SLOW_CUTOFF.get(name, 0.1), "lowpass", fs=fs, output="sos")
        self.zi = None
        self.hist = deque(maxlen=60)
        self.gain, self.offset = CAL.get(name, (1.0, 0.0))

    def push(self, block: SampleBlock):
        out = None
        for i, v in enumerate(block.values):
            t = block.t0 + i / block.rate
            out = self._one(float(v) * self.gain + self.offset, t)
        return out

    def _one(self, v: float, t: float) -> dict:
        quality = "GOOD"
        if not np.isfinite(v) or not (self.lo <= v <= self.hi):
            return {"sensor": self.name, "unit": self.unit, "t": t,
                    "quality": "BAD", "indicators": {}}
        self.win.append(v)
        if len(self.win) == 5:                       # rejet AVANT le passe-bas
            med = float(np.median(self.win))
            mad = max(float(np.median(np.abs(np.array(self.win) - med))), HAMPEL_MIN_MAD)
            if abs(v - med) > 3 * 1.4826 * mad:
                v, quality = med, "SUSPECT"
        if self.zi is None:
            self.zi = signal.sosfilt_zi(self.sos) * v
        y, self.zi = signal.sosfilt(self.sos, [v], zi=self.zi)
        y = float(y[0])
        self.hist.append((t, y))
        slope = None
        if len(self.hist) >= 10:                     # °C/min
            ts, ys = zip(*self.hist)
            slope = float(np.polyfit(np.array(ts) - ts[0], ys, 1)[0] * 60.0)
        return {"sensor": self.name, "unit": self.unit, "t": t, "quality": quality,
                "indicators": {"value": y, "slope_per_min": slope}}


_channels: dict[str, VibChannel | SlowChannel] = {}
_last_seen: dict[str, float] = {}


def stale_sensors(max_age: float = 5.0) -> list[str]:
    """Health check : capteurs sans bloc depuis max_age secondes."""
    now = time.monotonic()
    return [s for s, t in _last_seen.items() if now - t > max_age]


VIEW = os.getenv("VIEW") == "1"
_sink = None

async def publish(summary: dict) -> None:
    if VIEW:
        view.record(summary)
        return
    if os.getenv("FOG_HOST"):                 # un broker Fog est configuré -> publication MQTT
        global _sink
        if _sink is None:
            from sink import FogSink
            _sink = FogSink()
        _sink.publish(summary)
        return
    log.info("%s", summary)                   # hors Docker, sans Fog : on logge simplement


async def handle(block: SampleBlock) -> None:
    _last_seen[block.sensor] = time.monotonic()
    ch = _channels.get(block.sensor)
    if ch is None:
        cls = VibChannel if block.interface == "iepe" else SlowChannel
        ch = _channels[block.sensor] = cls(block.sensor, block.rate, block.unit)
    summary = ch.push(block)
    if summary is not None:
        await publish(summary)