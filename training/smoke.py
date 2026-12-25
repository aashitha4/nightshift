"""The whole training path on a tiny random model and a CPU: sample, build, train, and later ask the served result.

    python -m training.smoke data      # two synthetic incidents, a rule as the teacher -> smoke/data
    python -m training.smoke ask URL   # the agent runs against the served model; every answer must be well formed
"""

import json
import sys
from pathlib import Path

from nightshift.agent.llm import OpenAICompatible
from nightshift.chaos.catalog import Catalog
from nightshift.eval.resilience import rule_model
from nightshift.eval.runner import run_eval
from nightshift.train.data import build, sample
from tests.test_obsmcp import A, B, write

ROOT = Path("smoke")
SPLITS = {"episodes": {"w01-0001": {"split": "train"}, "w01-0002": {"split": "validation"}}}
LABELS = {"w01-0001": {"service": "payment", "mechanism": "error_injection", "split": "train"},
          "w01-0002": {"service": "cart", "mechanism": "error_injection", "split": "validation"}}


def data() -> None:
    catalog = Catalog.load()
    write(ROOT / "bench", A, catalog)
    write(ROOT / "other", B, catalog).rename(ROOT / "bench" / "episodes" / "w01-0002")
    sample(ROOT / "bench", LABELS, ROOT / "runs", lambda k: rule_model(), samples=2)
    stats = build(ROOT / "runs", LABELS, SPLITS, ROOT / "data")
    assert stats["examples"] == {"train": 2, "validation": 2}, stats


def ask(url: str) -> None:
    paths = run_eval("S1", ROOT / "bench", ROOT / "eval", kind="local",
                     model_factory=lambda k: OpenAICompatible(url, "tiny", timeout_s=120, retries=0))
    for p in paths:
        run = json.loads(p.read_text())
        print(run["episode"], run["verdict"]["service"], run["verdict"]["mechanism"], "fallback:", run["fallback"],
              run["errors"])
        assert run["usage"]["llm_calls"] == 2 and not run["fallback"], "the served model did not answer in the schema"


if __name__ == "__main__":
    data() if sys.argv[1] == "data" else ask(sys.argv[2])
