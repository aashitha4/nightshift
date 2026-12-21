"""Small robust statistics in plain Python (no NumPy needed for series of a few hundred points)."""

from __future__ import annotations

from dataclasses import dataclass
from statistics import median

MAD_SCALE = 1.4826  # makes the MAD comparable to a standard deviation for normal data


@dataclass(frozen=True)
class Shift:
    baseline: float      # median before
    incident: float      # median after
    z: float             # robust z: (incident - baseline) / max(scaled MAD, floor)


def robust_shift(baseline: list[float], incident: list[float], floor_abs: float, floor_rel: float = 0.05) -> Shift:
    """How far the incident window's median sits from the baseline, in robust standard deviations.

    The floor keeps a perfectly flat baseline (MAD 0) from turning any wiggle into an infinite z: noise is
    never taken to be smaller than floor_abs, or floor_rel of the baseline level.
    """
    b, i = median(baseline), median(incident)
    mad = median(abs(x - b) for x in baseline) * MAD_SCALE
    scale = max(mad, floor_abs, abs(b) * floor_rel)
    return Shift(b, i, (i - b) / scale)


def change_point(points: list[tuple[float, float]], min_before: int = 3, min_after: int = 2,
                 min_gain: float = 0.6) -> float | None:
    """Time of the single best mean shift (least squares, binary segmentation's first step), or None.

    The split must explain at least min_gain of the series' variance; the returned time is the first point
    of the new segment. The new segment may be short: in replay, "now" is the first breach.
    """
    n = len(points)
    if n < min_before + min_after:
        return None
    vals = [v for _, v in points]
    total_mean = sum(vals) / n
    sse_total = sum((v - total_mean) ** 2 for v in vals)
    if sse_total <= 1e-12:
        return None
    prefix, prefix_sq = [0.0], [0.0]
    for v in vals:
        prefix.append(prefix[-1] + v)
        prefix_sq.append(prefix_sq[-1] + v * v)

    def sse(a: int, b: int) -> float:  # vals[a:b]
        s, sq, k = prefix[b] - prefix[a], prefix_sq[b] - prefix_sq[a], b - a
        return sq - s * s / k

    best_k, best = None, sse_total
    for k in range(min_before, n - min_after + 1):
        cost = sse(0, k) + sse(k, n)
        if cost < best:
            best_k, best = k, cost
    if best_k is None or 1 - best / sse_total < min_gain:
        return None
    return points[best_k][0]
