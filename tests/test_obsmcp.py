"""obs-mcp conformance: schema, scopes, tenants and evidence, over real Streamable HTTP (spec 6.4, week 3).

One server runs for the module with three tenants: two replayed incidents (A: payment failing, B: cart failing,
with its own service, trace ids, log words and config id) and a "staging" tenant that reads A's telemetry live.
"""

import asyncio
import json
import socket
import threading
import time
from datetime import UTC, datetime

import httpx
import httpx2
import pytest
import uvicorn
from mcp import Client

from nightshift.bench.bundle import Redactor, write_bundle
from nightshift.chaos.groundtruth import GroundTruthRecord
from nightshift.evidence import Signer, collect
from nightshift.obsmcp.server import READ_TOOLS, ObsMCP, build_app
from nightshift.obsmcp.tokens import Issuer, OAuthClient, TokenChecker, hash_secret
from nightshift.replay.source import BundleSource, LiveSource
from nightshift.replay.tools import ObsTools
from tests.test_replay import FakeJaeger, FakeK8s, FakeProm

NOW = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)
T0 = NOW.timestamp()


# ---------------------------------------------------------------- two incidents
def incident(bad: str, extra: str, trace_hex: str, word: str, cfg: str):
    metrics, spans, logs = [], [], []
    for i in range(80):                                                   # 20 minutes of 15 s points
        ago = (80 - i) * 15 - 10
        for svc in ("frontend", "checkout", bad, extra):
            for status in ("STATUS_CODE_UNSET", "STATUS_CODE_ERROR"):
                v = 2.0 if status == "STATUS_CODE_UNSET" else (1.0 if svc in (bad, "checkout") and ago <= 30 else 0)
                metrics.append({"ts": T0 - ago, "query": "span_calls_rate", "value": v, "labels": json.dumps(
                    {"service_name": svc, "span_kind": "SPAN_KIND_SERVER", "status_code": status})})

    def span(sid, parent, trace, svc, name, kind, ago, dur_ms, error):
        return {"trace_id": trace, "span_id": sid, "parent_span_id": parent, "service": svc, "name": name,
                "kind": kind, "start_us": int((T0 - ago) * 1e6), "duration_us": int(dur_ms * 1000), "error": error,
                "status_message": f"{word} refused" if error else "", "attributes": "{}"}

    for i in range(4):
        t = f"{trace_hex * 8}{i:08d}"
        spans += [span(f"{trace_hex}f{i}", None, t, "frontend", "POST /api/checkout", "server", 60 + i, 30, True),
                  span(f"{trace_hex}c{i}", f"{trace_hex}f{i}", t, "checkout", "PlaceOrder", "server", 60 + i, 20, True),
                  span(f"{trace_hex}b{i}", f"{trace_hex}c{i}", t, bad, "Handle", "server", 60 + i, 10, True),
                  span(f"{trace_hex}x{i}", None, t + "x", extra, "Work", "server", 900 + i, 5, False)]
    logs += [{"ts": T0 - 100 + i * 10, "pod": f"{bad}-5d-q{i}", "container": bad, "service": bad, "severity": "ERROR",
              "trace_id": None, "message": f"{word} request {i} failed after {i * 7} ms"} for i in range(6)]
    logs += [{"ts": T0 - 50, "pod": f"{extra}-1-2", "container": extra, "service": extra, "severity": "WARN",
              "trace_id": None, "message": f"{word} housekeeping"}]
    events = [{"ts": T0 - 240, "type": "Normal", "reason": "ConfigChange", "object": f"config/{cfg}",
               "message": f"configuration change {cfg} applied", "count": 1}]
    return metrics, spans, logs, events


A = incident("payment", "alpha-svc", "aa", "alphaword", "cfg-aaaaaaaa")
B = incident("cart", "beta-svc", "bb", "betaword", "cfg-bbbbbbbb")


def write(root, telemetry, catalog):
    metrics, spans, logs, events = telemetry
    rec = GroundTruthRecord(episode_id="w01-0001", env="staging", flag="paymentFailure", variant="50%",
                            mechanism="error_injection", root_cause_service="payment", affected_services=["payment"],
                            status="completed")
    alert = {"fired_at": NOW.isoformat(), "service": "checkout", "summary": "checkout: error ratio 0.33 > 0.02"}
    write_bundle(root, "w01-0001", meta={"status": "completed"}, alert=alert, metrics=metrics, spans=spans, logs=logs,
                 events=events, topology=None, label=rec.model_dump(mode="json"),
                 redactor=Redactor(f.flag for f in catalog))
    return root / "episodes" / "w01-0001"


def live(telemetry, catalog):
    metrics, spans, logs, events = telemetry
    return LiveSource(prom=FakeProm(metrics), jaeger=FakeJaeger(spans), k8s=FakeK8s(logs, events),
                      redactor=Redactor(f.flag for f in catalog),
                      alert={"fired_at": NOW.isoformat(), "service": "checkout",
                             "summary": "checkout: error ratio 0.33 > 0.02"}, now=NOW)


# ---------------------------------------------------------------- the server
class Env:
    def __init__(self, base, issuer, server):
        self.base, self.issuer, self.server = base, issuer, server
        self.resource = f"{base}/mcp"

    def token(self, client="agent-a", tenant="replay:A", scope="obs:read", secret=None, resource=None):
        r = httpx.post(f"{self.base}/oauth/token", data={
            "grant_type": "client_credentials", "client_id": client, "client_secret": secret or f"pw-{client}",
            "tenant": tenant, "scope": scope, "resource": resource or self.resource})
        return r.json().get("access_token"), r

    def session(self, token, calls):
        """Run [(tool, args), ...] in one MCP session; returns (tool names, [(is_error, text), ...])."""
        class Bearer(httpx2.Auth):
            def auth_flow(self, request):
                request.headers["Authorization"] = f"Bearer {token}"
                yield request

        async def run():
            async with Client(self.resource, auth=Bearer()) as c:
                names = [t.name for t in (await c.list_tools()).tools]
                out = []
                for tool, args in calls:
                    r = await c.call_tool(tool, args)
                    out.append((bool(r.is_error), r.content[0].text if r.content else ""))
                return names, out
        return asyncio.run(run())


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    from nightshift.chaos.catalog import Catalog
    catalog = Catalog.load()
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    base = f"http://127.0.0.1:{port}"
    issuer = Issuer(f"{base}/oauth", [
        OAuthClient("agent-a", hash_secret("pw-agent-a"), ["replay:A", "staging"], ["obs:read", "obs:propose"]),
        OAuthClient("agent-b", hash_secret("pw-agent-b"), ["replay:B"], ["obs:read", "obs:propose", "obs:execute"]),
        OAuthClient("reader", hash_secret("pw-reader"), ["replay:*"], ["obs:read"])])
    tenants = {"replay:A": ObsTools(BundleSource(write(tmp_path_factory.mktemp("a"), A, catalog))),
               "replay:B": ObsTools(BundleSource(write(tmp_path_factory.mktemp("b"), B, catalog))),
               "staging": ObsTools(live(A, catalog))}
    server = ObsMCP(tenants, TokenChecker(issuer.public_keys(), issuer.url, f"{base}/mcp", set(tenants)),
                    Signer(b"test-key" * 4), issuer_url=issuer.url, resource_url=f"{base}/mcp")
    uv = uvicorn.Server(uvicorn.Config(build_app(server, issuer), port=port, log_level="warning"))
    th = threading.Thread(target=uv.run, daemon=True)
    th.start()
    for _ in range(100):
        if uv.started:
            break
        time.sleep(0.05)
    yield Env(base, issuer, server)
    uv.should_exit = True
    th.join(timeout=5)


EVERY_READ_CALL = [("get_alert", {}), ("list_metrics", {}), ("query_metric", {"name": "span_calls_rate"}),
                   ("query_metric", {"name": "span_calls_rate", "service": "beta-svc"}),
                   ("search_logs", {"min_severity": "TRACE", "minutes": 60, "limit": 200}),
                   ("search_logs", {"service": "beta-svc", "contains": "betaword", "min_severity": "TRACE"}),
                   ("error_traces", {"minutes": 60, "limit": 100}), ("error_traces", {"service": "cart"}),
                   ("service_graph", {"minutes": 60}), ("recent_changes", {"minutes": 60}),
                   ("top_anomalies", {"minutes": 60, "limit": 30}), ("trace_critical_path", {"minutes": 60}),
                   ("trace_critical_path", {"service": "beta-svc", "minutes": 60}),
                   ("log_patterns", {"min_severity": "TRACE", "minutes": 60}),
                   ("log_patterns", {"service": "beta-svc", "min_severity": "TRACE"}),
                   ("get_runbook", {"service": "beta-svc"}), ("get_runbook", {"service": "cart"})]


# ---------------------------------------------------------------- discovery and auth
def test_metadata_is_published_and_unauthenticated_requests_are_refused(env):
    prm = httpx.get(f"{env.base}/.well-known/oauth-protected-resource/mcp").json()
    assert prm["resource"] == env.resource and prm["authorization_servers"] == [env.issuer.url]
    assert set(prm["scopes_supported"]) == {"obs:read", "obs:propose", "obs:execute"}
    asm = httpx.get(f"{env.base}/.well-known/oauth-authorization-server/oauth").json()
    assert asm["token_endpoint"] == f"{env.issuer.url}/token" and asm["grant_types_supported"] == ["client_credentials"]
    r = httpx.post(env.resource, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert r.status_code == 401 and "resource_metadata" in r.headers.get("www-authenticate", "")


@pytest.mark.parametrize("kw,error", [
    ({"secret": "wrong"}, "invalid_client"),
    ({"scope": "obs:admin"}, "invalid_scope"),
    ({"scope": "obs:read obs:execute"}, "invalid_scope"),          # agent-a may not execute
    ({"tenant": "replay:B"}, "invalid_target"),                     # agent-a may not read B
    ({"resource": " "}, None),
])
def test_the_issuer_refuses_what_a_client_may_not_have(env, kw, error):
    tok, r = env.token(**kw)
    if error is None:   # a token for some other resource is issued, but the server will refuse it
        assert tok and env.server._token_verifier.checker.check(tok) is None
    else:
        assert tok is None and r.json()["error"] == error


def test_tokens_with_wrong_audience_expired_foreign_or_unknown_tenant_are_refused(env):
    def status(tok):
        return httpx.post(env.resource, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                          headers={"Authorization": f"Bearer {tok}", "Accept": "application/json, text/event-stream",
                                   "Content-Type": "application/json"}).status_code
    other_aud, _ = env.token(resource="http://elsewhere/mcp")
    expired = env.issuer.__class__(env.issuer.url, list(env.issuer.clients.values()), key=env.issuer.key,
                                   clock=lambda: time.time() - 3600).issue("agent-a", "pw-agent-a", tenant="replay:A",
                                                                          scope="obs:read", audience=env.resource)
    foreign = Issuer(env.issuer.url, list(env.issuer.clients.values())).issue(
        "agent-a", "pw-agent-a", tenant="replay:A", scope="obs:read", audience=env.resource)
    unknown = env.issuer.__class__(env.issuer.url, [OAuthClient("x", hash_secret("y"), ["*"], ["obs:read"])],
                                   key=env.issuer.key).issue("x", "y", tenant="replay:Z", scope="obs:read",
                                                             audience=env.resource)
    for tok in (other_aud, expired["access_token"], foreign["access_token"], unknown["access_token"], "not-a-jwt"):
        assert status(tok) == 401


# ---------------------------------------------------------------- schema and scopes
def test_read_tokens_see_only_read_tools_and_no_tool_takes_a_tenant(env):
    tok, _ = env.token()
    names, _ = env.session(tok, [])
    assert sorted(names) == sorted(READ_TOOLS)

    async def schemas():
        class Bearer(httpx2.Auth):
            def auth_flow(self, request):
                request.headers["Authorization"] = f"Bearer {tok}"
                yield request
        async with Client(env.resource, auth=Bearer()) as c:
            return {t.name: t.input_schema for t in (await c.list_tools()).tools}
    for name, schema in asyncio.run(schemas()).items():
        assert schema["type"] == "object", name
        assert not any("tenant" in p.lower() for p in schema.get("properties", {})), name


def test_write_tools_appear_only_with_their_scope_and_are_unknown_otherwise(env):
    read, _ = env.token()
    propose, _ = env.token(scope="obs:read obs:propose")
    execute, _ = env.token("agent-b", "replay:B", "obs:read obs:propose obs:execute")
    names, out = env.session(read, [("propose_action", {"action": "restart_deployment", "service": "payment",
                                                        "reason": "x", "evidence_ids": ["ev:x"]}),
                                    ("execute_action", {"proposal_id": "pr:x"})])
    assert "propose_action" not in names and all(err and "Unknown tool" in text for err, text in out)
    assert "propose_action" in env.session(propose, [])[0] and "execute_action" not in env.session(propose, [])[0]
    assert {"propose_action", "execute_action"} <= set(env.session(execute, [])[0])


def test_bad_arguments_are_errors_not_crashes(env):
    tok, _ = env.token()
    _, out = env.session(tok, [("query_metric", {"name": "up{job=~'.*'}"}), ("query_metric", {"name": "x",
                                                                                                 "minutes": 999}),
                               ("top_anomalies", {"minutes": 5}), ("search_logs", {"min_severity": "LOUD"})])
    assert all(err for err, _ in out)


# ---------------------------------------------------------------- tenants
def strings(x, skip=("query",)):
    """Every string value in a result, leaving out the echo of the caller's own arguments."""
    if isinstance(x, dict):
        return [s for k, v in x.items() if k not in skip for s in strings(v, skip)]
    if isinstance(x, list):
        return [s for v in x for s in strings(v, skip)]
    return [x] if isinstance(x, str) else []


def test_cross_tenant_reads_return_nothing_through_every_tool(env):
    tok, _ = env.token()                                   # tenant A, asking for B's services by name
    _, out = env.session(tok, EVERY_READ_CALL)
    assert not any(err for err, _ in out), [t for e, t in out if e]
    res = {i: json.loads(text) for i, (_, text) in enumerate(out)}
    seen = [s for (tool, _), r in zip(EVERY_READ_CALL, res.values(), strict=True) if tool != "get_runbook"
            for s in strings(r)]
    for mark in ("beta-svc", "betaword", "bbbbbbbb", "cfg-bbbbbbbb"):
        assert not any(mark in s for s in seen), mark
    assert "cart" not in seen
    by_name = dict(zip(range(len(EVERY_READ_CALL)), EVERY_READ_CALL, strict=True))
    for i, (tool, args) in by_name.items():                # every probe for B's services comes back empty
        if args.get("service") in ("beta-svc", "cart") and tool != "get_runbook":
            r = res[i]
            rows = (r if isinstance(r, list) else r.get("lines") if tool == "search_logs"
                    else r["error_origins"] + r["slow_operations"])
            assert rows == [], (tool, args)
    assert res[EVERY_READ_CALL.index(("get_runbook", {"service": "beta-svc"}))]["data"]["known"] is False
    assert any("alphaword" in s for s in seen) and any("cfg-aaaaaaaa" in s for s in seen)  # A's own data is there


def test_a_glob_client_still_gets_one_tenant_per_token(env):
    tok_a, _ = env.token("reader", "replay:A")
    tok_b, _ = env.token("reader", "replay:B")
    a = json.dumps(env.session(tok_a, EVERY_READ_CALL)[1])
    b = json.dumps(env.session(tok_b, EVERY_READ_CALL)[1])
    assert "betaword" in b and "betaword" not in a and "alphaword" not in b


def test_evidence_is_signed_for_the_caller_and_cannot_cross_tenants(env):
    tok_a, _ = env.token(scope="obs:read obs:propose")
    _, out = env.session(tok_a, [("top_anomalies", {"minutes": 60}), ("trace_critical_path", {"minutes": 60}),
                                 ("log_patterns", {"minutes": 60}), ("recent_changes", {})])
    facts = [f for _, text in out for f in collect(json.loads(text))]
    assert len(facts) >= 4 and all(f["id"].startswith("ev:") and f["sig"] for f in facts)
    signer = env.server.signer
    assert all(signer.verify("replay:A", f) and not signer.verify("replay:B", f) for f in facts)
    assert all(env.server.verify_citation("replay:A", f["id"]) for f in facts)
    # Ids are content hashes, so a fact both incidents share (checkout's errors rose in both) has one id; each
    # tenant holds its own copy, signed for it, and never the other's.
    assert not any(env.server.verify_citation("replay:B", f["id"]) == f for f in facts)
    kinds = {f["kind"] for f in facts}
    assert {"metrics", "traces", "logs", "changes"} <= kinds
    pay = next(f for f in facts if f["kind"] == "traces" and f["signal"] == "error_origin")
    assert pay["service"] == "payment"

    # B cannot act on evidence A was served, and A cannot execute or see B's proposals.
    tok_b, _ = env.token("agent-b", "replay:B", "obs:read obs:propose obs:execute")
    _, out_b = env.session(tok_b, [("propose_action", {"action": "restart_deployment", "service": "payment",
                                                       "reason": "copied", "evidence_ids": [pay["id"]]})])
    assert out_b[0][0] and "not recognised" in out_b[0][1]
    _, out_a = env.session(tok_a, [("propose_action", {"action": "rollback_config_change", "service": "payment",
                                                       "reason": "errors start in payment",
                                                       "evidence_ids": [pay["id"]]})])
    proposal = json.loads(out_a[0][1])
    assert proposal["status"] == "proposed" and proposal["proposal_id"].startswith("pr:")
    _, out_b = env.session(tok_b, [("execute_action", {"proposal_id": proposal["proposal_id"]})])
    assert out_b[0][0] and "no such proposal" in out_b[0][1]


# ---------------------------------------------------------------- live vs replay
def test_the_same_calls_give_the_same_results_live_and_replay(env):
    replay, _ = env.token(tenant="replay:A")
    live_tok, _ = env.token(tenant="staging")
    r = env.session(replay, EVERY_READ_CALL)[1]
    lv = env.session(live_tok, EVERY_READ_CALL)[1]

    def unsigned(text):
        def strip(x):
            if isinstance(x, dict):
                return {k: strip(v) for k, v in x.items() if k != "sig"}
            return [strip(v) for v in x] if isinstance(x, list) else x
        return json.dumps(strip(json.loads(text)), sort_keys=True)
    assert [unsigned(t) for _, t in r] == [unsigned(t) for _, t in lv]
    anomalies = json.loads(r[EVERY_READ_CALL.index(("top_anomalies", {"minutes": 60, "limit": 30}))][1])
    assert anomalies["anomalies"] and anomalies["order"]["data"]["candidates"][0] == "payment"


def test_replay_answers_are_byte_identical_across_calls(env):
    tok, _ = env.token()
    first = env.session(tok, EVERY_READ_CALL)[1]
    assert env.session(tok, EVERY_READ_CALL)[1] == first
