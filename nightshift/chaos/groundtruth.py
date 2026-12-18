"""Append-only ground-truth log.

This file is the answer key for NightShift-Bench. The agent must never be able to read it: it lives
in bench/labels/ and only graders and tests open it.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from .. import __version__

# no_effect: injected, reverted and recovered safely, but no SLO impact was seen while it was on, so the
# episode is not a usable bench sample (e.g. the service never picked up the flag change).
EpisodeStatus = Literal["completed", "no_effect", "aborted", "revert_failed", "not_recovered", "inject_failed"]


def utcnow() -> datetime:
    return datetime.now(UTC)


class GroundTruthRecord(BaseModel):
    episode_id: str
    env: str
    flag: str
    variant: str
    mechanism: str
    root_cause_service: str
    affected_services: list[str]
    status: EpisodeStatus = "aborted"
    started_at: datetime = Field(default_factory=utcnow)
    baseline_started_at: datetime | None = None  # recorder: start of the clean baseline it recorded
    injected_at: datetime | None = None
    verified_at: datetime | None = None          # flagd confirmed it serves the fault variant
    reverted_at: datetime | None = None
    restarted_services: list[str] = Field(default_factory=list)
    recovered_at: datetime | None = None         # baseline SLOs green again
    # Health at the end of the hold, before revert: service -> SLO breaches (only services with breaches).
    impact: dict[str, list[str]] | None = None
    # True if the root-cause or an affected service breached its SLO. False means the fault ran but the
    # health check could not see it, so the episode is a weak bench sample until that is explained.
    impact_visible: bool | None = None
    # Recorder only (health polled during the hold): when the first SLO breach appeared, and on which services.
    first_impact_at: datetime | None = None
    first_impact: dict[str, list[str]] | None = None
    config_hash_before: str | None = None
    config_hash_injected: str | None = None
    config_hash_after: str | None = None
    store: str = ""
    demo_version: str = ""
    orchestrator_version: str = __version__
    notes: list[str] = Field(default_factory=list)

    @property
    def recovery_seconds(self) -> float | None:
        if self.reverted_at and self.recovered_at:
            return (self.recovered_at - self.reverted_at).total_seconds()
        return None


class GroundTruthLog:
    def __init__(self, path: Path):
        self.path = Path(path)

    def append(self, record: GroundTruthRecord) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        line = record.model_dump_json() + "\n"
        with self.path.open("a", encoding="utf-8", newline="\n") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())

    def read_all(self) -> list[GroundTruthRecord]:
        if not self.path.exists():
            return []
        out = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                out.append(GroundTruthRecord.model_validate(json.loads(line)))
        return out

    def summary(self) -> dict[str, Any]:
        records = self.read_all()
        by_status: dict[str, int] = {}
        for r in records:
            by_status[r.status] = by_status.get(r.status, 0) + 1
        return {"episodes": len(records), "by_status": by_status}
