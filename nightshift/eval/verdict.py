"""The answer every system gives for an incident, graded against the sealed label."""

from __future__ import annotations

from typing import get_args

from pydantic import BaseModel, Field

from ..chaos.catalog import Mechanism

MECHANISMS = tuple(m for m in get_args(Mechanism) if m != "not_a_fault")


class Verdict(BaseModel):
    service: str | None = Field(default=None, description="the root-cause service, or null to escalate")
    mechanism: str | None = Field(default=None, description="one of the known mechanisms, or null")
    confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    evidence_ids: list[str] = Field(default_factory=list, description="ev: ids that support the verdict")
    escalate: bool = False
    rationale: str = ""
    ranked: list[str] = Field(default_factory=list, description="candidate services, most likely first")
