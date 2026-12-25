"""Retries, circuit breakers, model fallback, partial telemetry, and the failure suite with real process kills."""

import json

import pytest

from nightshift.agent.graph import Budget, Run, investigate
from nightshift.agent.llm import LLMError
from nightshift.agent.resilience import Breaker, FallbackModel, ResilientToolbox
from nightshift.agent.toolbox import LocalToolbox, RecordingToolbox, ToolFailure
from nightshift.agent.tracing import RunTracer
from nightshift.eval.resilience import (
    SCENARIOS,
    DyingModel,
    FaultySource,
    load_results,
    markdown,
    rule_model,
    run_suite,
    summarise,
)
from nightshift.evidence import Signer
from nightshift.replay.source import BundleSource
from nightshift.replay.tools import ObsTools
from tests.test_agent import bench  # noqa: F401 - fixture


class Box:
    def __init__(self, *answers):
        self.answers, self.calls = list(answers), 0

    def call(self, tool, **args):
        self.calls += 1
        a = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(a, Exception):
            raise a
        return a


def down():
    return ToolFailure("x", kind="transient")


def test_transient_failures_are_retried_and_bad_calls_are_not():
    slept = []
    ok = ResilientToolbox(Box(down(), down(), "fine"), sleep=slept.append)
    assert ok.call("query_metric") == "fine" and ok.report() == {"retries": 2, "circuits_opened": []}
    assert len(slept) == 2 and all(0 <= s <= 8 for s in slept)
    bad = Box(ToolFailure("no such metric", kind="invalid"))
    with pytest.raises(ToolFailure):
        ResilientToolbox(bad, sleep=slept.append).call("query_metric")
    assert bad.calls == 1


def test_a_dead_backend_is_left_alone_then_tried_once_more():
    now, box = [0.0], Box(down())
    t = ResilientToolbox(box, breaker=lambda: Breaker(3, 60, lambda: now[0]), sleep=lambda _: None)
    with pytest.raises(ToolFailure):
        t.call("top_anomalies")
    assert box.calls == 3
    with pytest.raises(ToolFailure) as e:
        t.call("query_metric")                              # the same backend: not even tried
    assert e.value.kind == "dead_source" and box.calls == 3 and t.report()["circuits_opened"] == ["metrics"]
    with pytest.raises(ToolFailure):
        t.call("search_logs")                               # another backend has its own circuit
    assert box.calls == 6
    now[0], box.answers = 61.0, ["back"]
    assert t.call("query_metric") == "back" == t.call("query_metric")


def test_models_are_tried_in_order():
    gone, good = DyingModel(rule_model(), 0), rule_model()
    good.answers = {"x": lambda _: {"a": 1}}
    m = FallbackModel([gone, good])
    assert m.complete([{"content": "hi"}], schema={}, schema_name="x", max_tokens=5).parsed == {"a": 1}
    with pytest.raises(LLMError):
        FallbackModel([gone]).complete([], schema={}, schema_name="x", max_tokens=5)


def agent(root, scenario, model=None, **kw):
    src = FaultySource(BundleSource(root / "episodes" / "w01-0001"), SCENARIOS[scenario], 0.0)
    box = RecordingToolbox(ResilientToolbox(LocalToolbox(ObsTools(src), Signer(b"k" * 32), "replay:w01-0001"),
                                            sleep=lambda _: None))
    return investigate(Run(tools=box, model=model or rule_model(), tracer=RunTracer(), propose=True, **kw))


def test_the_agent_works_with_the_telemetry_that_is_left(bench):  # noqa: F811
    whole = agent(bench, "none")
    assert whole["proposal"]["service"] == whole["verdict"]["service"] == "payment" and not whole.get("errors")
    for sc in ("metrics-down", "traces-down"):
        out = agent(bench, sc)
        assert out["verdict"]["service"] and out["errors"], sc
        assert any("source unavailable" in e or "circuit open" in e for e in out["errors"]), sc


def test_a_dead_model_or_a_spent_budget_never_leads_to_an_action(bench):  # noqa: F811
    dead = agent(bench, "none", DyingModel(rule_model(), 1))
    assert dead["fallback"] == "B1" and dead["proposal"] is None and dead["verdict"]["service"]
    ticks = iter(range(0, 10**6, 100))
    late = agent(bench, "none", clock=lambda: next(ticks), budget=Budget(wall_s=500))
    assert late["proposal"] is None and any("wall-clock" in e for e in late["errors"])


@pytest.mark.parametrize("name,writes", [("none", 1), ("model-dies", 0), ("kill-investigating", 1),
                                         ("kill-approved", 1), ("kill-before-write", 1), ("kill-after-write", 1),
                                         ("delivered-twice", 1)])
def test_suite_with_real_kills_makes_every_write_exactly_once(bench, tmp_path, name, writes):  # noqa: F811
    assert run_suite(bench, tmp_path, scenarios=[name], count=1, slow_s=0) == 0
    [case] = load_results(tmp_path)
    kill = SCENARIOS[name].kill_at
    assert len(case["writes"]) == writes and case["killed"] == bool(kill)
    assert [x["exit"] == 0 for x in case["starts"]] == ([False, True] if kill else [True] * SCENARIOS[name].runs)
    assert case["result"]["resumed"] == (bool(kill) or name == "delivered-twice")
    res = summarise([case], bench / "labels")
    assert res["duplicate_writes"] == 0 and res["completed"] == 1 and "0 duplicate writes" in markdown(res)
    twice = json.loads(json.dumps(case))
    twice["writes"] *= 2
    assert summarise([twice])["duplicate_writes"] == writes       # the table can say no


def test_a_report_without_all_its_runs_fails(tmp_path, capsys):
    from nightshift.cli import main
    out = ["--out", str(tmp_path / "r.json")]
    assert main(["resilience", "report", "--runs", str(tmp_path), *out]) == 1
    case = {"episode": "e", "scenario": "none", "starts": [{"seconds": 1}], "result": None, "writes": [],
            "killed": False}
    (tmp_path / "case.json").write_text(json.dumps(case))
    assert main(["resilience", "report", "--runs", str(tmp_path), *out]) == 0
    assert main(["resilience", "report", "--runs", str(tmp_path), "--expect", "2", *out]) == 1
    capsys.readouterr()
    assert main(["resilience", "sample", "--episodes", "3"]) == 0
    assert len(set(capsys.readouterr().out.strip().split(","))) == 3
