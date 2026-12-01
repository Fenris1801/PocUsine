"""Tableau live + spectres des résumés produits par processing.py (debug)."""
from __future__ import annotations

import time
from collections import defaultdict

import numpy as np
from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from scipy.signal import find_peaks
import os

SPEC_HEIGHT = max(3, int(os.getenv("SPEC_HEIGHT", "8")))   # lignes par spectre
MARGIN = 7                                                  # largeur des repères dB

COLORS = {"GOOD": "green", "SUSPECT": "yellow", "BAD": "red"}
BARS = "▁▂▃▄▅▆▇█"
DB_RANGE = 60.0
_last: dict[str, dict] = {}
_seen: dict[str, float] = {}
_count = defaultdict(lambda: {"GOOD": 0, "SUSPECT": 0, "BAD": 0})
_live: Live | None = None
_console = Console()


def _f(v, fmt="{:.3f}"):
    return "—" if v is None else fmt.format(v)


def _bars(freqs, amp, width, height):
    edges = np.linspace(freqs[0], freqs[-1], width + 1)
    idx = np.clip(np.searchsorted(edges, freqs, side="right") - 1, 0, width - 1)
    cols = np.full(width, 1e-12)
    np.maximum.at(cols, idx, amp)                      # max par colonne : on ne rate aucun pic
    db = 20 * np.log10(cols / cols.max())              # 0 dB = pic le plus haut
    lvl = np.clip((db + DB_RANGE) / DB_RANGE, 0, 1)
    units = np.rint(lvl * height * 8).astype(int)      # 8 sous-niveaux par ligne
    rows = []
    for r in range(height - 1, -1, -1):                # ligne du haut d'abord
        fill = np.clip(units - r * 8, 0, 8)
        rows.append("".join(" " if f == 0 else BARS[f - 1] for f in fill))
    return rows

def _spectrum_panel(name, s, width):
    sp = s["spectrum"]
    freqs, amp = np.asarray(sp["freqs"]), np.asarray(sp["amp"])
    plot_w = width - MARGIN
    peaks, _ = find_peaks(amp, height=amp.max() * 0.1, distance=3)
    top = peaks[np.argsort(amp[peaks])[::-1][:3]]
    peaks_txt = "   ".join(f"[bold]{freqs[i]:.0f} Hz[/] ({amp[i]:.3f})" for i in top) or "aucun pic net"

    rows = _bars(freqs, amp, plot_w, SPEC_HEIGHT)
    labels = {0: "0 dB", SPEC_HEIGHT // 2: f"{-DB_RANGE / 2:.0f} dB", SPEC_HEIGHT - 1: f"{-DB_RANGE:.0f} dB"}
    lines = [f"[dim]{labels.get(i, '').rjust(MARGIN - 1)}[/] {row}" for i, row in enumerate(rows)]

    lo, mid, hi = f"{freqs[0]:.0f}", f"{(freqs[0] + freqs[-1]) / 2:.0f}", f"{freqs[-1]:.0f} Hz"
    axis = lo + mid.center(plot_w - len(lo) - len(hi)) + hi
    lines.append(" " * MARGIN + f"[dim]{axis}[/]")
    lines.append(f"Pics : {peaks_txt}")

    q = s["quality"]
    return Panel("\n".join(lines), title=f"{name} [{COLORS[q]}]{q}[/] · spectre", title_align="left")

def _render():
    t = Table(title="Edge : sortie du processing", header_style="bold")
    for col in ("Capteur", "Qualité", "GOOD", "SUSPECT", "BAD", "RMS", "Pic", "Crête",
                "Kurtosis", "F dom (Hz)", "Vitesse mm/s", "Temp °C", "Pente °C/min", "Âge (s)"):
        t.add_column(col, justify="left" if col == "Capteur" else "right")
    now = time.monotonic()
    for name in sorted(_last):
        s, ind, c = _last[name], _last[name]["indicators"], _count[name]
        q, age = s["quality"], now - _seen[name]
        t.add_row(
            name, f"[{COLORS[q]}]{q}[/]",
            f"[green]{c['GOOD']}[/]", f"[yellow]{c['SUSPECT']}[/]", f"[red]{c['BAD']}[/]",
            _f(ind.get("rms")), _f(ind.get("peak")), _f(ind.get("crest"), "{:.2f}"),
            _f(ind.get("kurtosis"), "{:.2f}"), _f(ind.get("dominant_hz"), "{:.1f}"),
            _f(ind.get("velocity_rms_mm_s"), "{:.2f}"),
            _f(ind.get("value"), "{:.2f}"), _f(ind.get("slope_per_min"), "{:+.2f}"),
            f"[red]{age:.0f}[/]" if age > 5 else f"{age:.0f}",
        )
    width = max(20, min(150, _console.width - 6))
    panels = [_spectrum_panel(n, _last[n], width) for n in sorted(_last) if "spectrum" in _last[n]]
    return Group(t, *panels)


def record(summary: dict) -> None:
    global _live
    name = summary["sensor"]
    _last[name] = summary
    _seen[name] = time.monotonic()
    _count[name][summary["quality"]] += 1
    if _live is None:
        _live = Live(get_renderable=_render, console=_console, refresh_per_second=2)
        _live.start()