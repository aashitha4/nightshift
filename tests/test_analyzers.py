import json
from datetime import UTC, datetime

import pytest

from nightshift.analyzers.logs import log_patterns, template
from nightshift.analyzers.red import first_anomaly_order, metric_anomalies
from nightshift.analyzers.stats import change_point, robust_shift
from nightshift.analyzers.traces import error_origins, path_delays, slow_operations
from nightshift.evidence import Evidence, Signer, collect
from nightshift.replay.tools import runbooks

NOW = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)
T0 = NOW.timestamp()


# ---------------------------------------------------------------- evidence
def ev(value=0.3):
    return Evidence("metrics", "payment", "errors", "payment error ratio rose", {"incident": value},
                    {"tool": "top_anomalies", "minutes": 30})


def test_evidence_ids_are_stable_and_follow_the_content():
    a, b = ev(), ev()
    assert a.id == b.id and a.id.startswith("ev:metrics:payment:errors:")
    assert ev(0.4).id != a.id


def test_signatures_bind_the_fact_to_its_tenant():
    s = Signer(b"k" * 32)
    signed = s.sign("ep-1", ev().as_dict())
    assert s.verify("ep-1", signed)
    assert not s.verify("ep-2", signed)                                   # copied into another tenant
    assert not s.verify("ep-1", {**signed, "data": {"incident": 0.9}})    # value edited
    assert not s.verify("ep-1", {**signed, "sig": "0" * 32})
    assert not s.verify("ep-1", ev().as_dict())                            # never signed
    assert not Signer(b"x" * 32).verify("ep-1", signed)                    # another server's key


def test_sign_tree_signs_every_fact_in_a_tool_result():
    s = Signer(b"k" * 32)
    out = s.sign_tree("ep-1", {"anomalies": [ev().as_dict(), ev(0.5).as_dict()], "order": None, "more": 0})
    facts = collect(out)
    assert len(facts) == 2 and all(s.verify("ep-1", f) for f in facts)


# ---------------------------------------------------------------- statistics
def test_robust_shift_ignores_one_outlier_in_the_baseline():
    base = [10.0] * 20 + [500.0]
    assert abs(robust_shift(base, [10.5], floor_abs=1).z) < 1
    assert robust_shift(base, [40.0], floor_abs=1).z > 4


def test_change_point_finds_a_late_step_and_ignores_noise():
    pts = [(float(i), 1.0 + 0.01 * (i % 3)) for i in range(30)] + [(30.0, 5.0), (31.0, 5.1)]
    assert change_point(pts) == 30.0
    assert change_point([(float(i), 1.0 + 0.01 * (i % 3)) for i in range(30)]) is None


# ---------------------------------------------------------------- RED anomalies
def m(q, labels, minutes_ago, value):
    return {"ts": T0 - minutes_ago * 60, "query": q, "labels": json.dumps(labels), "value": value}


def series(q, labels, values_by_minute):
    return [m(q, labels, ago, v) for ago, v in values_by_minute]


def red_rows():
    rows = []
    mins = [x / 4 for x in range(80, 0, -1)]                         # 20 minutes of 15 s points
    for svc in ("payment", "checkout", "frontend"):
        for status in ("STATUS_CODE_UNSET", "STATUS_CODE_ERROR"):
            lab = {"service_name": svc, "span_kind": "SPAN_KIND_SERVER", "status_code": status}
            def val(ago, svc=svc, status=status):
                if status == "STATUS_CODE_UNSET":
                    return 2.0
                broken = svc in ("payment", "checkout") and ago <= 0.5
                return 1.0 if broken else 0.0
            rows += series("span_calls_rate", lab, [(a, val(a)) for a in mins])
    cpu = {"k8s_container_name": "ad", "k8s_pod_name": "ad-5f6-abc"}
    rows += series("k8s_pod_cpu", cpu, [(a, 0.05 + 0.001 * (int(a * 4) % 3)) for a in mins])
    fraud = {"service_name": "fraud-detection", "span_kind": "SPAN_KIND_CONSUMER", "status_code": "STATUS_CODE_UNSET"}
    rows += series("span_calls_rate", fraud, [(a, 0.5 if a > 3 else 0.05) for a in mins])
    rows += series("k8s_restarts", {"k8s_container_name": "email", "k8s_pod_name": "email-6c7-q1"},
                   [(a, 0 if a > 2 else 1) for a in mins])
    rows += series("k8s_pod_cpu", {"k8s_container_name": "jaeger", "k8s_pod_name": "jaeger-1-2"},
                   [(a, 0.01 if a > 1 else 2.0) for a in mins])      # plumbing: ignored
    return rows


def test_metric_anomalies_rank_real_shifts_and_skip_noise_and_plumbing():
    found = metric_anomalies(red_rows(), NOW)
    keys = [(e.service, e.signal) for e in found]
    assert ("payment", "errors") in keys and ("checkout", "errors") in keys
    assert ("email", "restarts") in keys and keys[0] == ("email", "restarts")
    assert ("fraud-detection", "rate") in keys                            # traffic draining away
    assert all(s not in ("ad", "jaeger", "frontend") for s, _ in keys)
    pay = next(e for e in found if (e.service, e.signal) == ("payment", "errors"))
    assert pay.data["baseline"] == 0 and pay.data["incident"] == pytest.approx(1 / 3, abs=1e-3)
    assert pay.query["metric"] == "span_calls_rate" and "z" in pay.data


def test_metric_anomalies_never_look_past_now():
    later = [dict(r, ts=r["ts"] + 3600) for r in red_rows() if "ERROR" in r["labels"]]
    found_before = [e.id for e in metric_anomalies(red_rows(), NOW)]
    assert [e.id for e in metric_anomalies(red_rows() + later, NOW)] == found_before


def test_first_anomaly_order_points_at_the_deepest_anomalous_service():
    found = metric_anomalies(red_rows(), NOW)
    edges = [{"from": "frontend", "to": "checkout"}, {"from": "checkout", "to": "payment"}]
    order = first_anomaly_order(found, edges)
    assert "payment" in order.data["candidates"] and "checkout" not in order.data["candidates"]


# ---------------------------------------------------------------- logs
def log(ago_s, svc, sev, msg):
    return {"ts": T0 - ago_s, "pod": f"{svc}-1-2", "container": svc, "service": svc, "severity": sev,
            "trace_id": None, "message": msg}


def test_templates_mask_ids_numbers_and_addresses():
    a = template("failed to charge card 4f2a9c1e77d04b21aa: timeout after 503ms from 10.42.0.17:8080")
    b = template("failed to charge card 99aa11bb22cc33dd44: timeout after 12ms from 10.42.1.3:8080")
    assert a == b and "503" not in a


def test_log_patterns_flag_new_and_surging_templates_only():
    rows = [log(600 - i * 20, "cart", "WARN", f"slow command took {i} ms") for i in range(10)]          # steady
    rows += [log(100 - i * 10, "payment", "ERROR", f"charge {i} failed: connection refused") for i in range(6)]
    rows += [log(100 - i * 10, "cart", "INFO", "cache miss") for i in range(9)]                       # below WARN
    found = log_patterns(rows, NOW)
    assert [e.service for e in found] == ["payment"]
    assert found[0].data["incident_count"] == 6 and found[0].data["baseline_per_min"] == 0


# ---------------------------------------------------------------- traces
def span(sid, parent, svc, name, kind, ago_s, dur_ms, error=False, trace="t1"):
    return {"trace_id": trace, "span_id": sid, "parent_span_id": parent, "service": svc, "name": name, "kind": kind,
            "start_us": int((T0 - ago_s) * 1e6), "duration_us": int(dur_ms * 1000), "error": error,
            "status_message": "boom" if error else "", "attributes": "{}"}


def test_error_origins_follow_the_chain_down_and_skip_the_users():
    spans = []
    for i in range(3):
        t = f"t{i}"
        spans += [span(f"l{i}", None, "load-generator", "POST", "client", 60, 30, True, t),
                  span(f"f{i}", f"l{i}", "frontend", "POST /api/checkout", "server", 60, 25, True, t),
                  span(f"c{i}", f"f{i}", "checkout", "PlaceOrder", "server", 60, 20, True, t),
                  span(f"p{i}", f"c{i}", "payment", "Charge", "server", 60, 10, True, t)]
    found = error_origins(spans, NOW)
    assert [(e.service, e.data["operation"], e.data["count"]) for e in found] == [("payment", "Charge", 3)]


def test_slow_operations_split_time_inside_and_outside_the_callee():
    spans = []
    for i in range(5):                                                   # baseline: fast
        spans += [span(f"b{i}", None, "checkout", "GetQuote", "client", 900 + i, 5, trace=f"b{i}"),
                  span(f"bs{i}", f"b{i}", "shipping", "GetQuote", "server", 900 + i, 4, trace=f"b{i}")]
    for i in range(5):                                                   # incident: shipping itself is slow
        spans += [span(f"i{i}", None, "checkout", "GetQuote", "client", 60 + i, 5005, trace=f"i{i}"),
                  span(f"is{i}", f"i{i}", "shipping", "GetQuote", "server", 60 + i, 5000, trace=f"i{i}")]
    found = slow_operations(spans, NOW)
    client = next(e for e in found if e.service == "checkout")
    assert client.data["callee"] == "shipping" and client.data["callee_server_ms"] == 5000
    assert client.data["outside_callee_ms"] == 5 and "inside the callee" in client.claim
    assert any(e.service == "shipping" and e.data["kind"] == "server" for e in found)


def calls(tag, caller, callee, ago, on_the_way, own, n=3):
    out = []
    for i in range(n):
        k = f"{tag}{caller}{callee}{i}"
        out += [span(k, None, caller, "Get", "client", ago + i, own + on_the_way, trace=k),
                span(k + "s", k, callee, "Get", "server", ago + i, own, trace=k)]
    return out


def test_path_delays_name_the_service_whose_calls_all_lose_time():
    before = [x for a, b in (("frontend", "currency"), ("checkout", "currency"), ("frontend", "ad"), ("cart", "ad"))
              for x in calls("b", a, b, 900, 2, 5)]
    # every call to currency is delayed; its callers' other calls are not
    slow_network = [*calls("i", "frontend", "currency", 60, 300, 5), *calls("i", "checkout", "currency", 60, 302, 5),
                    *calls("i", "frontend", "ad", 60, 2, 5)]
    [e] = path_delays(before + slow_network, NOW)
    assert e.service == "currency" and e.data["peers"] == ["checkout", "frontend"]
    assert 300 <= e.data["lost_ms"] <= 302 and e.data["baseline_lost_ms"] == 2 and e.data["samples"] == 6
    # the calls frontend makes are all delayed: frontend is the common end, not each of the services it calls
    [e] = path_delays(before + calls("i", "frontend", "currency", 60, 300, 5) + calls("i", "frontend", "ad", 60, 300, 5)
                      + calls("i", "checkout", "currency", 60, 2, 5) + calls("i", "cart", "ad", 60, 2, 5), NOW)
    assert e.service == "frontend" and e.data["peers"] == ["ad", "currency"]


def test_path_delays_stay_quiet_when_the_service_itself_is_slow_or_the_caller_gave_up():
    before = calls("b", "frontend", "currency", 900, 2, 5)
    assert path_delays(before + calls("i", "frontend", "currency", 60, 3, 5000), NOW) == []
    assert path_delays(before + calls("i", "frontend", "currency", 60, -2000, 5000), NOW) == []
    assert path_delays(before + calls("i", "load-generator", "frontend", 60, 900, 5), NOW) == []


# ---------------------------------------------------------------- runbooks
def test_runbooks_never_name_a_fault_or_the_injection_mechanism(catalog):
    text = json.dumps(runbooks()).lower()
    for f in catalog:
        assert f.flag.lower() not in text, f.flag
    for word in ("flagd", "feature flag", "openfeature", "ofrep", "inject"):
        assert word not in text, word
    assert all("safe_actions" in book for book in runbooks().values())
