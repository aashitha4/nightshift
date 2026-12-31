"""The agent graph, its model client, the baselines, the eval runner (through obs-mcp), graders and the site."""

import json
import re
import sqlite3

import httpx
import pytest
from langgraph.checkpoint.sqlite import SqliteSaver

from nightshift.agent.graph import Run, investigate
from nightshift.agent.llm import LLMError, OpenAICompatible, ScriptedModel
from nightshift.agent.toolbox import LocalToolbox, RecordingToolbox, ToolFailure
from nightshift.agent.tracing import RunTracer
from nightshift.chaos.catalog import Catalog
from nightshift.eval.baselines import most_anomalous, pagerank_rca, personalized_pagerank
from nightshift.eval.grade import grade, load_labels, load_runs, markdown, mcnemar_exact, wilson
from nightshift.eval.runner import run_eval
from nightshift.eval.site import build_site
from nightshift.evidence import Signer
from nightshift.replay.source import BundleSource
from nightshift.replay.tools import ObsTools
from tests.test_obsmcp import A, B, write

IDS = re.compile(r"\[(ev:[^\]]+)\]")


@pytest.fixture(scope="module")
def bench(tmp_path_factory):
    """A bench folder with two recorded incidents: payment failing (w01-0001) and cart failing (w01-0002)."""
    catalog = Catalog.load()
    root = tmp_path_factory.mktemp("bench")
    write(root, A, catalog)
    other = write(tmp_path_factory.mktemp("b"), B, catalog)
    (root / "episodes" / "w01-0002").mkdir()
    for f in other.iterdir():
        (root / "episodes" / "w01-0002" / f.name).write_bytes(f.read_bytes())
    label = json.loads((other.parent.parent / "labels" / "w01-0001.json").read_text())
    label.update(episode_id="w01-0002", root_cause_service="cart")
    (root / "labels" / "w01-0002.json").write_text(json.dumps(label))
    return root


def box(bench, episode="w01-0001"):
    return RecordingToolbox(LocalToolbox(ObsTools(BundleSource(bench / "episodes" / episode)), Signer(b"k" * 32),
                                         f"replay:{episode}"))


def follow_tools(messages):
    """A model that answers with the tools' top candidate and the first ids it was shown."""
    user = messages[-1]["content"]
    top = user.split("CANDIDATES")[1].splitlines()[2].split(" | ")[0]
    ids = IDS.findall(user)
    return top, ids


SCRIPTED = {
    "hypotheses": lambda m: {"hypotheses": [{"reasoning": "deepest anomalous service", "service": follow_tools(m)[0],
                                             "mechanism": "error_injection", "evidence_ids": follow_tools(m)[1][:2]}],
                             "probe": follow_tools(m)[0]},
    "verdict": lambda m: {"reasoning": "errors start here", "service": follow_tools(m)[0],
                          "mechanism": "error_injection", "evidence_ids": follow_tools(m)[1][:3], "confidence": 80,
                          "decision": "root_cause"},
}


# ---------------------------------------------------------------- the graph
def test_agent_finds_the_failing_service_and_cites_only_served_evidence(bench):
    tools, tracer = box(bench), RunTracer()
    model = ScriptedModel(SCRIPTED)
    out = investigate(Run(tools=tools, model=model, tracer=tracer))
    v = out["verdict"]
    assert v["service"] == "payment" and not v["escalate"] and v["mechanism"] == "error_injection"
    assert v["evidence_ids"] and all(i in tools.evidence for i in v["evidence_ids"])
    assert out["check"]["verified"] == out["check"]["cited"] and out["check"]["about_service"] >= 1
    assert out["candidates"][0]["service"] == "payment"
    assert not out.get("fallback") and not out.get("errors")
    # the model saw only tool output: the alert, scored candidates and citable claims, never raw labels
    prompt = model.calls[0][1][-1]["content"]
    assert "ALERT: checkout" in prompt and "paymentFailure" not in prompt and "error_injection" in prompt
    # the probe looked deeper at the hypothesis and fetched its runbook
    assert any(c["tool"] == "get_runbook" and c["args"] == {"service": "payment"} for c in tools.log)


def test_spans_follow_genai_conventions(bench):
    tracer = RunTracer()
    investigate(Run(tools=box(bench), model=ScriptedModel(SCRIPTED), tracer=tracer))
    spans = tracer.spans()
    root = [s for s in spans if s["parent_id"] is None]
    assert [s["name"] for s in root] == ["invoke_agent nightshift"]
    chats = [s for s in spans if s["attributes"].get("gen_ai.operation.name") == "chat"]
    assert len(chats) == 2 and all(s["attributes"]["gen_ai.usage.input_tokens"] > 0 for s in chats)
    tools = [s for s in spans if s["name"].startswith("execute_tool ")]
    assert {s["attributes"]["gen_ai.tool.name"] for s in tools} >= {"top_anomalies", "trace_critical_path"}
    by_id = {s["span_id"]: s for s in spans}
    assert all(by_id[s["parent_id"]]["name"].startswith("agent.") for s in tools)


def test_model_failure_falls_back_to_pagerank_and_says_so(bench):
    def down(_):
        raise LLMError("transient", "connection refused")
    out = investigate(Run(tools=box(bench), model=ScriptedModel({"hypotheses": down, "verdict": down}),
                          tracer=RunTracer()))
    assert out["fallback"] == "B1" and out["verdict"]["service"] == "payment"
    assert "degraded" in out["verdict"]["rationale"] and len(out["errors"]) == 2


def test_judge_drops_citations_the_run_was_never_served(bench):
    scripted = dict(SCRIPTED, verdict=lambda m: {
        "reasoning": "x", "service": "payment", "mechanism": "error_injection", "confidence": 90,
        "decision": "root_cause", "evidence_ids": ["ev:metrics:payment:errors:ffffff", follow_tools(m)[1][0]]})
    out = investigate(Run(tools=box(bench), model=ScriptedModel(scripted), tracer=RunTracer()))
    assert out["check"]["cited"] == 2 and out["check"]["verified"] == 1
    assert out["check"]["dropped"] == ["ev:metrics:payment:errors:ffffff"]
    assert len(out["verdict"]["evidence_ids"]) == 1


def test_only_an_explicit_escalate_decision_hands_over_to_a_human(bench):
    scripted = dict(SCRIPTED, verdict=lambda m: {**SCRIPTED["verdict"](m), "decision": "escalate"})
    out = investigate(Run(tools=box(bench), model=ScriptedModel(scripted), tracer=RunTracer()))
    assert out["verdict"]["escalate"] and out["verdict"]["service"] == "payment"
    prompt = out["llm_calls"][-1]["prompt"]
    assert '"root_cause" when the facts point to one service' in prompt


def test_budgets_are_enforced(bench):
    tools = RecordingToolbox(box(bench).inner, max_calls=3)
    out = investigate(Run(tools=tools, model=ScriptedModel(SCRIPTED), tracer=RunTracer()))
    assert len(tools.log) == 3 and any("budget" in e for e in out["errors"])
    with pytest.raises(ToolFailure):
        tools.call("get_alert")


def test_a_killed_run_resumes_from_its_checkpoint_without_repeating_tool_calls(bench, tmp_path):
    saver = SqliteSaver(sqlite3.connect(tmp_path / "cp.sqlite", check_same_thread=False))
    state = {"n": 0}

    def crash_once(m):
        state["n"] += 1
        if state["n"] == 1:
            raise RuntimeError("agent process killed")
        return SCRIPTED["verdict"](m)
    model = ScriptedModel(dict(SCRIPTED, verdict=crash_once))
    first = box(bench)
    with pytest.raises(RuntimeError):
        investigate(Run(tools=first, model=model, tracer=RunTracer()), thread_id="t", checkpointer=saver)
    assert len(first.log) > 5
    second = box(bench)
    out = investigate(Run(tools=second, model=model, tracer=RunTracer()), thread_id="t", checkpointer=saver)
    assert out["resumed"] and out["verdict"]["service"] == "payment" and second.log == []
    assert len(out["llm_calls"]) == 2                     # hypothesize once (before the crash), diagnose once


# ---------------------------------------------------------------- model client
def test_openai_compatible_client_uses_guided_decoding_and_retries_only_transient_errors():
    seen, replies = [], [httpx.Response(503), httpx.Response(200, json={
        "model": "qwen3-4b", "usage": {"prompt_tokens": 120, "completion_tokens": 9},
        "choices": [{"message": {"content": "<think>\n\n</think>\n{\"service\": \"cart\"}"}}]})]

    def handler(request):
        seen.append(json.loads(request.content))
        return replies.pop(0)
    m = OpenAICompatible("http://llm", "qwen3-4b", client=httpx.Client(transport=httpx.MockTransport(handler)),
                         sleep=lambda s: None, seed=7)
    schema = {"type": "object", "properties": {"service": {"type": "string", "enum": ["cart"]}}}
    r = m.complete([{"role": "user", "content": "hi"}], schema=schema, schema_name="verdict", max_tokens=50)
    assert r.parsed == {"service": "cart"} and r.attempts == 2 and (r.input_tokens, r.output_tokens) == (120, 9)
    body = seen[0]
    assert body["response_format"]["json_schema"]["schema"] == schema and body["seed"] == 7
    assert body["chat_template_kwargs"] == {"enable_thinking": False}

    bad = OpenAICompatible("http://llm", "m", client=httpx.Client(transport=httpx.MockTransport(
        lambda r: httpx.Response(200, json={"choices": [{"message": {"content": "not json"}}]}))), sleep=lambda s: None)
    with pytest.raises(LLMError) as e:
        bad.complete([], schema=schema, schema_name="v", max_tokens=5)
    assert e.value.kind == "invalid_output"


# ---------------------------------------------------------------- baselines
def test_pagerank_pools_at_the_deepest_anomalous_callee():
    nodes = ["frontend", "checkout", "payment", "email"]
    edges = [("frontend", "checkout"), ("checkout", "payment"), ("checkout", "email")]
    rank = personalized_pagerank(nodes, edges, {"frontend": 9.0, "checkout": 9.0, "payment": 6.0})
    assert max(rank, key=rank.get) == "payment" and rank["email"] < rank["payment"]


def test_baselines_answer_from_tools_alone(bench):
    t = box(bench)
    assert most_anomalous(t.call).service in {"payment", "checkout"}
    v = pagerank_rca(t.call)
    assert v.service == "payment" and v.evidence_ids and v.mechanism is None


# ---------------------------------------------------------------- runner, grader, site
def test_eval_end_to_end_through_obs_mcp(bench, tmp_path):
    out = tmp_path / "runs"
    for system in ("B0", "B1"):
        run_eval(system, bench, out, kind="mcp", log=lambda m: None)
    written = run_eval("B2", bench, out, kind="mcp", log=lambda m: None, trials=2,
                       model_factory=lambda trial: ScriptedModel(SCRIPTED))
    assert len(written) == 4
    assert run_eval("B2", bench, out, kind="mcp", log=lambda m: None, trials=2) == []     # resumable: nothing left
    run = json.loads((out / "B2" / "w01-0002" / "trial-1.json").read_text())
    assert run["verdict"]["service"] == "cart" and all(c["verified"] for c in run["citations"])
    assert run["usage"]["llm_calls"] == 2 and run["spans"] and run["tool_calls"][0]["tool"] == "get_alert"
    assert not (out / "B2" / "w01-0002" / "trial-1.json").read_text().count("cartFailure")

    res = grade(load_runs(out), load_labels(bench / "labels"))
    b2 = res["systems"]["B2"]
    assert b2["service_acc"] == 1.0 and b2["pass^2"] == 1.0 and b2["evidence_precision"] == 1.0
    assert b2["service_mechanism_acc"] == 1.0 and res["systems"]["B0"]["service_mechanism_acc"] is None
    assert {(c["a"], c["b"]) for c in res["comparisons"]} == {("B0", "B1"), ("B0", "B2"), ("B1", "B2")}
    assert "B2 base model, full agent | 100%" in markdown(res) and "2 incidents, 2 trial(s)" in markdown(res)
    assert all(c["incidents"] == 2 for c in res["comparisons"])

    site = tmp_path / "site"
    assert build_site(res, load_runs(out), site, {"commit": "abc1234"}) == 6
    index = (site / "index.html").read_text(encoding="utf-8")
    assert "runs/B2-w01-0001.html" in index and "✓ right" in index
    page = (site / "runs" / "B2-w01-0002.html").read_text(encoding="utf-8")
    assert "execute_tool top_anomalies" in page and "verified" in page and "cartFailure" not in page


def test_statistics():
    assert wilson(0, 0) == (0.0, 0.0)
    lo, hi = wilson(7, 14)
    assert 0.26 < lo < 0.28 and 0.72 < hi < 0.74
    assert mcnemar_exact(0, 0) == 1.0 and mcnemar_exact(0, 6) == 0.0312 and mcnemar_exact(3, 3) == 1.0


def test_a_fact_found_twice_is_shown_once_under_the_id_the_model_saw_first():
    from nightshift.agent.graph import _digest
    fact = {"service": "cart", "kind": "traces", "claim": "cart got slower", "sig": "s"}
    first, again = {**fact, "id": "ev:traces:cart:slow:z"}, {**fact, "id": "ev:traces:cart:slow:a"}
    other = {**fact, "id": "ev:traces:cart:slow:b", "claim": "cart lost memory"}
    unsigned = {**fact, "id": "ev:traces:cart:slow:c", "claim": "made up", "sig": None}
    shown = _digest({"evidence": {e["id"]: e for e in (first, again, other, unsigned)}}, ["cart"], 10)
    assert [e["id"] for e in shown] == [other["id"], first["id"]]
