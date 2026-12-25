"""The training data: no test incident gets in, only checked answers are kept, and hints never reach the student."""

import json
import tarfile

import pytest

from nightshift.agent.graph import SYSTEM
from nightshift.agent.llm import ScriptedModel
from nightshift.eval.resilience import rule_model
from nightshift.train.data import LeakError, build, confidence, guard, markdown, pack, sample, split_episodes
from nightshift.train.kaggle import stage
from nightshift.train.sft import render
from tests.test_agent import bench  # noqa: F401 - fixture


def splits(**where):
    return {"episodes": {e.replace("_", "-"): {"split": s, "subset": "seen"} for e, s in where.items()}}


SPLITS = splits(w01_0001="train", w01_0002="validation", w01_0003="test")
LABELS = {"w01-0001": {"service": "payment", "mechanism": "error_injection", "split": "train"},
          "w01-0002": {"service": "cart", "mechanism": "error_injection", "split": "validation"}}


class Teacher(ScriptedModel):
    """Right about the service, but calls the failure something else until it is told the answer."""

    def __init__(self, tell="the error rate is up"):
        super().__init__(rule_model().answers, name="teacher")
        self.tell = tell

    def complete(self, messages, **kw):
        res = super().complete(messages, **kw)
        told = "FOR THIS EXERCISE" in messages[-1]["content"]
        for part in [*res.parsed.get("hypotheses", []), res.parsed]:
            if "mechanism" in part:
                part.update(mechanism="error_injection" if told else "memory_leak",
                            reasoning=self.tell if told else "guess")
        res.text = json.dumps(res.parsed)
        return res


def test_test_incidents_are_refused_everywhere(bench, tmp_path):  # noqa: F811
    assert split_episodes(SPLITS) == ["w01-0001", "w01-0002"]
    with pytest.raises(LeakError):
        split_episodes(SPLITS, ["train", "test"])
    with pytest.raises(LeakError):
        guard(["w01-0001", "w01-0003"], SPLITS)
    with pytest.raises(LeakError):
        guard(["w09-0000"], SPLITS)                  # unknown to the frozen split: also refused
    (tmp_path / "runs" / "w01-0003").mkdir(parents=True)
    (tmp_path / "runs" / "w01-0003" / "trial-1.json").write_text(json.dumps({"episode": "w01-0003"}))
    with pytest.raises(LeakError):
        build(tmp_path / "runs", LABELS, SPLITS, tmp_path / "data")
    pack(bench, bench / "labels", splits(w01_0001="train", w01_0002="test"), tmp_path / "p.tar.gz")
    with tarfile.open(tmp_path / "p.tar.gz") as tar:
        names = tar.getnames()
        table = json.load(tar.extractfile("labels.json"))
    assert set(table) == {"w01-0001"} and not any("w01-0002" in n for n in names)
    assert not any(n.startswith("labels/") for n in names)


def test_accepted_runs_become_the_prompts_the_agent_sends(bench, tmp_path):  # noqa: F811
    done = sample(bench, LABELS, tmp_path / "runs", lambda k: rule_model(), samples=3, workers=2)
    assert done == {"plain": 6}
    assert sample(bench, LABELS, tmp_path / "runs", lambda k: rule_model(), samples=3) == {}      # resumes
    stats = build(tmp_path / "runs", LABELS, SPLITS, tmp_path / "data")
    assert stats["examples"] == {"train": 2, "validation": 2}                    # identical answers count once
    assert stats["refused"] == {"duplicate": 4}
    rows = [json.loads(x) for x in (tmp_path / "data" / "train.jsonl").read_text(encoding="utf-8").splitlines()]
    stored = json.loads((tmp_path / "runs" / "w01-0001" / "trial-1.json").read_text(encoding="utf-8"))
    assert [r["step"] for r in rows] == ["hypotheses", "verdict"]
    assert [r["messages"][1]["content"] for r in rows] == [c["prompt"] for c in stored["llm_calls"]]
    assert rows[0]["messages"][0]["content"] == SYSTEM
    verdict = json.loads(rows[1]["completion"])
    assert verdict["service"] == "payment" and verdict["confidence"] == confidence(3, 3) == 80
    assert "**all**" in markdown(stats)


def test_hints_fill_gaps_but_never_reach_the_student(bench, tmp_path):  # noqa: F811
    done = sample(bench, LABELS, tmp_path / "runs", lambda k: Teacher(), samples=2, hinted=2)
    assert done == {"plain": 4, "hinted": 2}                                     # never on the validation split
    stats = build(tmp_path / "runs", LABELS, SPLITS, tmp_path / "data")
    text = (tmp_path / "data" / "train.jsonl").read_text(encoding="utf-8")
    assert stats["examples"] == {"train": 2, "validation": 0} and "FOR THIS EXERCISE" not in text
    assert stats["episodes"]["w01-0001"]["hinted"] == 1
    assert build(tmp_path / "runs", LABELS, SPLITS, tmp_path / "d2", use_hinted=False)["examples"]["train"] == 0


def test_an_answer_that_mentions_the_hint_is_refused(bench, tmp_path):  # noqa: F811
    sample(bench, LABELS, tmp_path / "runs", lambda k: Teacher("as the hint says"), samples=1, hinted=1)
    stats = build(tmp_path / "runs", LABELS, SPLITS, tmp_path / "data")
    assert stats["examples"]["train"] == 0 and stats["refused"]["mentions the hint"] == 1


def test_confidence_follows_the_teachers_hit_rate():
    assert [confidence(k, 8) for k in (0, 4, 8)] == [10, 50, 90]


def test_kaggle_jobs_are_private_and_well_formed(tmp_path):
    (tmp_path / "p.tar.gz").write_bytes(b"x")
    (tmp_path / "s.py").write_text("print()")
    data, kernel = stage("teacher", "some-user", tmp_path / "p.tar.gz", tmp_path / "s.py", tmp_path / "out",
                         {"LIMIT": "4"})
    job = (kernel / "job.py").read_text()
    assert "'LIMIT': '4'" in job and "PAYLOAD_SHA256" in job and job.endswith("print()")
    meta = json.loads((kernel / "kernel-metadata.json").read_text())
    assert meta["is_private"] is True and meta["dataset_sources"] == ["some-user/nightshift-teacher-input"]
    assert json.loads((data / "dataset-metadata.json").read_text())["id"] == meta["dataset_sources"][0]
    with pytest.raises(ValueError):
        stage("teacher", "", tmp_path / "p.tar.gz", tmp_path / "s.py", tmp_path / "out")


def test_training_text_ends_the_turn():
    class Tok:
        def apply_chat_template(self, messages, **kw):
            assert kw == {"tokenize": False, "add_generation_prompt": True, "enable_thinking": False}
            return "PROMPT"
    assert render(Tok(), {"messages": [], "completion": "{}"}) == {"prompt": "PROMPT", "completion": "{}<|im_end|>"}
