"""Wave plans: a deterministic list of episodes, sharded across CI jobs.

The plan is a pure function of (catalog, wave, size, seed), so every job computes the same list and
takes its own slice. Episode ids are stable (w01-0007), which is what makes recording resumable.
"""

from __future__ import annotations

import random
from dataclasses import asdict, dataclass

from ..chaos.catalog import Catalog


@dataclass(frozen=True)
class PlanItem:
    episode_id: str
    flag: str
    variant: str
    hold_s: int

    def as_dict(self) -> dict:
        return asdict(self)


def bench_faults(catalog: Catalog, exclude: set[str] | None = None) -> list[str]:
    exclude = exclude or set()
    return sorted(f.flag for f in catalog if f.usable and f.bench_variants and f.flag not in exclude)


def plan_wave(catalog: Catalog, wave: int, size: int, seed: int | None = None,
              hold_range_s: tuple[int, int] = (300, 480), flags: list[str] | None = None) -> list[PlanItem]:
    """Round-robin over faults (shuffled per wave) and their bench variants, with a random hold per episode."""
    rng = random.Random(seed if seed is not None else 1000 + wave)
    faults = list(flags) if flags else bench_faults(catalog)
    if not faults:
        raise ValueError("no bench faults to plan")
    rng.shuffle(faults)
    variant_turn = dict.fromkeys(faults, 0)
    items = []
    for i in range(size):
        flag = faults[i % len(faults)]
        variants = catalog.get(flag).bench_variants
        variant = variants[variant_turn[flag] % len(variants)]
        variant_turn[flag] += 1
        lo, hi = hold_range_s
        items.append(PlanItem(f"w{wave:02d}-{i:04d}", flag, variant, rng.randint(lo, hi) if hi > lo else lo))
    return items


def shard(items: list[PlanItem], index: int, of: int) -> list[PlanItem]:
    if not 0 <= index < of:
        raise ValueError(f"shard {index} not in 0..{of - 1}")
    return items[index::of]
