"""Where finished episodes go: a local directory always, and a Hugging Face dataset when a token is set.

Progress markers (progress/<wave>/<item>.json) record items that are finished for good, so a re-run of
the same wave skips them. Labels go to a separate, private labels repo: they are the answer key.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol, TypeVar

T = TypeVar("T")


class Sink(Protocol):
    def done(self, wave: int) -> set[str]: ...
    def publish(self, root: Path, episode_id: str) -> None: ...
    def mark(self, root: Path, wave: int, item_id: str, marker: dict[str, Any]) -> None: ...


def _marker_path(root: Path, wave: int, item_id: str) -> Path:
    return root / "progress" / f"wave-{wave:02d}" / f"{item_id}.json"


class LocalSink:
    def __init__(self, root: Path):
        self.root = root

    def done(self, wave: int) -> set[str]:
        d = self.root / "progress" / f"wave-{wave:02d}"
        return {p.stem for p in d.glob("*.json")} if d.exists() else set()

    def publish(self, root: Path, episode_id: str) -> None:  # already written in place
        return None

    def mark(self, root: Path, wave: int, item_id: str, marker: dict[str, Any]) -> None:
        p = _marker_path(root, wave, item_id)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(marker, indent=2, sort_keys=True) + "\n", encoding="utf-8")


_PLACEHOLDERS = ("your-hf-username", "your_hf_username", "your-name", "<", ">")


def resolve_repo(repo: str, api: Any) -> str:
    """`name` becomes `<token owner>/name`; `owner/name` is kept. Placeholders copied from the docs are refused."""
    repo = repo.strip()
    if not repo or any(p in repo.lower() for p in _PLACEHOLDERS):
        raise ValueError(f"NIGHTSHIFT_HF_REPO is {repo!r}, which looks like a placeholder: set it to a dataset name "
                         "such as nightshift-bench (your account is taken from HF_TOKEN) or owner/nightshift-bench")
    if "/" in repo:
        return repo
    return f"{api.whoami()['name']}/{repo}"


def _transient(exc: Exception) -> bool:
    """Gateway errors, rate limits and dropped connections pass; a 4xx such as a bad token does not."""
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if status is not None:
        return status in (408, 409, 412, 429) or status >= 500
    return isinstance(exc, (ConnectionError, TimeoutError, OSError))


class HubSink(LocalSink):
    """Pushes each finished episode right away, so a job that dies keeps everything it finished.

    The Hub sometimes answers a commit with a 502. Each push is retried with backoff; an episode that still
    can't be pushed keeps its item unmarked on the Hub, so the next run of the wave records it again rather
    than counting an episode the dataset doesn't have."""

    def __init__(self, root: Path, repo: str, token: str, api: Any = None, *, tries: int = 6,
                 backoff_s: float = 5.0, sleep: Callable[[float], None] = time.sleep,
                 log: Callable[[str], None] = print):
        super().__init__(root)
        self.tries, self.backoff_s, self.sleep, self.log = tries, backoff_s, sleep, log
        self.unpublished: set[str] = set()
        if api is None:
            from huggingface_hub import HfApi
            api = HfApi(token=token)
        repo = resolve_repo(repo, api)
        self.api, self.repo, self.labels_repo = api, repo, f"{repo}-labels"
        # Created private; making the dataset public is a deliberate step for its owner.
        self.api.create_repo(self.repo, repo_type="dataset", private=True, exist_ok=True)
        self.api.create_repo(self.labels_repo, repo_type="dataset", private=True, exist_ok=True)

    def done(self, wave: int) -> set[str]:
        prefix = f"progress/wave-{wave:02d}/"
        files = self.api.list_repo_files(self.repo, repo_type="dataset")
        return super().done(wave) | {Path(f).stem for f in files if f.startswith(prefix)}

    def _retry(self, what: str, fn: Callable[[], T]) -> T:
        for attempt in range(self.tries):
            try:
                return fn()
            except Exception as exc:
                if attempt + 1 >= self.tries or not _transient(exc):
                    raise
                wait = self.backoff_s * 2 ** attempt
                self.log(f"  ↻ hub: {what} failed ({str(exc)[:80]}); trying again in {wait:.0f}s")
                self.sleep(wait)
        raise AssertionError("unreachable")

    def publish(self, root: Path, episode_id: str) -> None:
        self.unpublished.add(episode_id)
        self._retry(f"episode {episode_id}", lambda: self.api.upload_folder(
            repo_id=self.repo, repo_type="dataset", folder_path=str(root / "episodes" / episode_id),
            path_in_repo=f"episodes/{episode_id}", commit_message=f"episode {episode_id}"))
        self._retry(f"label {episode_id}", lambda: self.api.upload_file(
            repo_id=self.labels_repo, repo_type="dataset", path_or_fileobj=str(root / "labels" / f"{episode_id}.json"),
            path_in_repo=f"labels/{episode_id}.json", commit_message=f"label {episode_id}"))
        self.unpublished.discard(episode_id)

    def push_existing(self, root: Path) -> dict[str, int]:
        """Upload bundles recorded before this repo was set up (e.g. restored from CI artifacts): complete
        bundles (those with meta.json), their labels to the labels repo, and the progress markers. One commit
        per repo; files already there with the same content are skipped by the Hub."""
        episodes = sorted(p.parent.name for p in (root / "episodes").glob("*/meta.json"))
        labels = [e for e in episodes if (root / "labels" / f"{e}.json").exists()]
        markers = list((root / "progress").glob("wave-*/*.json"))
        if episodes or markers:
            self.api.upload_folder(repo_id=self.repo, repo_type="dataset", folder_path=str(root),
                                   allow_patterns=[f"episodes/{e}/*" for e in episodes] + ["progress/*/*.json"],
                                   commit_message=f"{len(episodes)} episodes, {len(markers)} progress markers")
        if labels:
            self.api.upload_folder(repo_id=self.labels_repo, repo_type="dataset", folder_path=str(root),
                                   allow_patterns=[f"labels/{e}.json" for e in labels],
                                   commit_message=f"{len(labels)} labels")
        return {"episodes": len(episodes), "labels": len(labels), "markers": len(markers)}

    def verify(self) -> dict[str, Any]:
        """What the Hub actually holds, read back after a push: complete bundles, labels, markers, privacy."""
        data = self.api.list_repo_files(self.repo, repo_type="dataset")
        labels = self.api.list_repo_files(self.labels_repo, repo_type="dataset")
        return {"episodes": sum(1 for f in data if f.startswith("episodes/") and f.endswith("/meta.json")),
                "markers": sum(1 for f in data if f.startswith("progress/") and f.endswith(".json")),
                "labels": sum(1 for f in labels if f.startswith("labels/") and f.endswith(".json")),
                "private": all(self.api.repo_info(r, repo_type="dataset").private
                               for r in (self.repo, self.labels_repo))}

    def mark(self, root: Path, wave: int, item_id: str, marker: dict[str, Any]) -> None:
        super().mark(root, wave, item_id, marker)
        missing = sorted({a["episode_id"] for a in marker.get("attempts", [])} & self.unpublished)
        if missing:
            self.log(f"  ! {item_id}: {', '.join(missing)} never reached the hub; left unmarked there so the "
                     "next run records it again")
            return
        p = _marker_path(root, wave, item_id)
        try:
            self._retry(f"progress {item_id}", lambda: self.api.upload_file(
                repo_id=self.repo, repo_type="dataset", path_or_fileobj=str(p),
                path_in_repo=str(p.relative_to(root)).replace("\\", "/"), commit_message=f"progress {item_id}"))
        except Exception as exc:  # the episode is on the hub; at worst the next run records the item twice
            self.log(f"  ! {item_id}: progress marker not pushed ({str(exc)[:80]}); the next run may record it again")
