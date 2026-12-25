"""The folders `kaggle datasets` and `kaggle kernels push` expect for one job. Everything is private."""

from __future__ import annotations

import hashlib
import json
import re
import shutil
from pathlib import Path

JOBS = {"teacher": "nightshift-teacher", "student": "nightshift-student"}


def stage(job: str, user: str, payload: Path, script: Path, out: Path,
          env: dict[str, str] | None = None) -> tuple[Path, Path]:
    """Returns (dataset folder, kernel folder). The payload gets a name Kaggle does not unpack by itself, and the job
    checks its hash: a new dataset version can take a while to appear, and training on the old one must not pass."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", user):
        raise ValueError("the Kaggle username is missing or not a username (set the KAGGLE_USERNAME variable)")
    slug = JOBS[job]
    data, kernel = out / "dataset", out / "kernel"
    for d in (data, kernel):
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir(parents=True)
    shutil.copy(payload, data / "payload.pack")
    env = {**(env or {}), "PAYLOAD_SHA256": hashlib.sha256(payload.read_bytes()).hexdigest()}
    (kernel / "job.py").write_text(f"import os\nos.environ.update({env!r})\n" + script.read_text(encoding="utf-8"),
                                   encoding="utf-8")
    (data / "dataset-metadata.json").write_text(json.dumps(
        {"id": f"{user}/{slug}-input", "title": f"{slug}-input", "licenses": [{"name": "other"}]}, indent=1))
    (kernel / "kernel-metadata.json").write_text(json.dumps(
        {"id": f"{user}/{slug}", "title": slug, "code_file": "job.py", "language": "python", "kernel_type": "script",
         "is_private": True, "enable_gpu": True, "enable_internet": True, "machine_shape": "NvidiaTeslaT4",
         "dataset_sources": [f"{user}/{slug}-input"], "competition_sources": [], "kernel_sources": [],
         "model_sources": []}, indent=1))
    return data, kernel
