import json
from datetime import UTC, datetime, timedelta

import pytest

from nightshift.bench.bundle import Redactor, write_bundle
from nightshift.bench.exporters import MetricSpec
from nightshift.chaos.groundtruth import GroundTruthRecord
from nightshift.replay.source import BundleSource, LabelAccessError, LiveSource
from nightshift.replay.tools import ObsTools, ToolError

ALERT = datetime(2026, 12, 18, 9, 0, tzinfo=UTC)
SPEC = MetricSpec(step_s=15, queries={"span_calls_rate": "x", "k8s_pod_cpu": "y"})


def ts(minutes: float) -> float:
    return (ALERT + timedelta(minutes=minutes)).timestamp()


def raw_telemetry():
    """Unredacted rows as the exporters return them: some before the alert, some after (recovery)."""
    metrics = [{"ts": ts(m), "query": "span_calls_rate", "labels": json.dumps({"service_name": svc}), "value": v}
               for m, svc, v in ((-10, "checkout", 1.0), (-1, "checkout", 0.2), (5, "checkout", 1.0),
                                 (-1, "flagd", 9.0))]
    metrics.append({"ts": ts(-2), "query": "k8s_pod_cpu", "labels": json.dumps({"k8s_pod_name": "payment-7d9-x2"}),
                    "value": 0.01})

    def span(sid, trace, svc, minutes, error, name="oteldemo.PaymentService/Charge", attrs=None):
        return {"trace_id": trace, "span_id": sid, "parent_span_id": None, "service": svc, "name": name,
                "kind": "server", "start_us": int(ts(minutes) * 1e6), "duration_us": 2500, "error": error,
                "status_message": "connection refused" if error else "",
                "attributes": json.dumps(attrs or {}, sort_keys=True)}

    spans = [span("a1", "t1", "checkout", -3, True, "oteldemo.CheckoutService/PlaceOrder"),
             span("a2", "t1", "payment", -3, True),
             span("b1", "t2", "payment", 4, True),                                  # after the alert
             span("c1", "t3", "flagd", -2, False, "flagd.evaluation.v1/ResolveBoolean"),
             span("d1", "t4", "cart", -2, False, attrs={"server.address": "flagd"})]
    spans[1]["parent_span_id"] = "a1"

    def log(minutes, svc, sev, msg):
        return {"ts": ts(minutes), "pod": f"{svc}-1-2", "container": svc, "service": svc, "severity": sev,
                "trace_id": None, "message": msg}

    logs = [log(-2, "checkout", "ERROR", "failed to charge card: paymentUnreachable"),
            log(-1, "checkout", "ERROR", "failed to charge card: connection refused"),
            log(-1, "checkout", "INFO", "order placed"),
            log(3, "checkout", "INFO", "recovered"),
            log(-1, "ad", "INFO", "dev.openfeature.contrib.providers.flagd: reconnected")]
    events = [{"ts": ts(-4), "type": "Normal", "reason": "ConfigChange", "object": "config/cfg-1a2b3c4d",
               "message": "configuration change cfg-1a2b3c4d applied", "count": 1},
              {"ts": ts(6), "type": "Normal", "reason": "ConfigChange", "object": "config/cfg-1a2b3c4d",
               "message": "configuration change cfg-1a2b3c4d rolled back", "count": 1}]
    return metrics, spans, logs, events


@pytest.fixture
def bundle(tmp_path, catalog):
    metrics, spans, logs, events = raw_telemetry()
    rec = GroundTruthRecord(episode_id="w01-0001", env="staging", flag="paymentUnreachable", variant="on",
                            mechanism="dependency_unreachable", root_cause_service="checkout",
                            affected_services=["checkout"], status="completed")
    alert = {"fired_at": ALERT.isoformat(), "service": "checkout", "summary": "checkout: error ratio 0.29 > 0.02"}
    write_bundle(tmp_path, "w01-0001", meta={"status": "completed"}, alert=alert, metrics=metrics, spans=spans,
                 logs=logs, events=events, topology=None, label=rec.model_dump(mode="json"),
                 redactor=Redactor(f.flag for f in catalog))
    return tmp_path


class FakeProm:
    def __init__(self, rows):
        self.rows = rows

    def export(self, start, end):
        return [r for r in self.rows if start.timestamp() <= r["ts"] <= end.timestamp()], {}, []


class FakeJaeger:
    def __init__(self, rows):
        self.rows = rows

    def export(self, start, end):
        return [r for r in self.rows if start.timestamp() <= r["start_us"] / 1e6 <= end.timestamp()]


class FakeK8s:
    def __init__(self, logs, events):
        self._logs, self._events = logs, events

    def logs(self, start, end):
        return [r for r in self._logs if start.timestamp() <= r["ts"] <= end.timestamp()]

    def events(self, start, end):
        return list(self._events)


def replay_tools(bundle):
    return ObsTools(BundleSource(bundle / "episodes" / "w01-0001"), spec=SPEC)


def live_tools(catalog, more_events=()):
    metrics, spans, logs, events = raw_telemetry()
    events = [*events, *more_events]
    src = LiveSource(prom=FakeProm(metrics), jaeger=FakeJaeger(spans), k8s=FakeK8s(logs, events),
                     redactor=Redactor(f.flag for f in catalog),
                     alert={"fired_at": ALERT.isoformat(), "service": "checkout",
                            "summary": "checkout: error ratio 0.29 > 0.02"}, now=ALERT)
    return ObsTools(src, spec=SPEC)


CALLS = [("get_alert", {}), ("list_metrics", {}), ("query_metric", {"name": "span_calls_rate"}),
         ("query_metric", {"name": "span_calls_rate", "service": "checkout", "minutes": 5}),
         ("query_metric", {"name": "k8s_pod_cpu", "service": "payment"}),
         ("search_logs", {}), ("search_logs", {"service": "checkout", "contains": "charge", "min_severity": "INFO"}),
         ("error_traces", {}), ("error_traces", {"service": "payment"}), ("service_graph", {}),
         ("recent_changes", {}), ("top_anomalies", {}), ("trace_critical_path", {}),
         ("trace_critical_path", {"service": "payment"}), ("log_patterns", {"min_severity": "INFO"}),
         ("get_runbook", {"service": "checkout"})]


@pytest.mark.parametrize("tool,args", CALLS)
def test_same_tool_call_gives_identical_results_live_and_replay(bundle, catalog, tool, args):
    replay = json.dumps(replay_tools(bundle).call(tool, **args), sort_keys=True)
    live = json.dumps(live_tools(catalog).call(tool, **args), sort_keys=True)
    assert replay == live


def test_replay_is_frozen_at_the_alert(bundle):
    tools = replay_tools(bundle)
    out = json.dumps([tools.call(t, **a) for t, a in CALLS])
    assert "recovered" not in out and "rolled back" not in out and "b1" not in out
    assert [p[1] for s in tools.query_metric("span_calls_rate") for p in s["points"]] == [1.0, 0.2]
    traces = tools.error_traces()
    assert [t["trace_id"] for t in traces] == ["t1"]
    assert [s["service"] for s in traces[0]["error_spans"]] == ["checkout", "payment"]
    assert tools.recent_changes()[0]["data"]["message"] == "configuration change cfg-1a2b3c4d applied"


def test_tool_outputs_never_contain_label_strings_or_the_injection_mechanism(bundle):
    label = json.loads((bundle / "labels" / "w01-0001.json").read_text())
    out = json.dumps([replay_tools(bundle).call(t, **a) for t, a in CALLS])
    for secret in (label["flag"], label["mechanism"], "flagd", "openfeature"):
        assert secret.lower() not in out.lower(), secret
    logs = replay_tools(bundle).search_logs(min_severity="ERROR")
    assert logs["total"] == 2 and "<flag>" in json.dumps(logs)       # the flag name in a log line is redacted


def test_replay_refuses_the_labels_folder_and_bundles_without_an_alert(bundle):
    with pytest.raises(LabelAccessError):
        BundleSource(bundle / "labels")
    ep = bundle / "episodes" / "w01-0001"
    (ep / "alert.json").write_text("null")
    with pytest.raises(ValueError, match="no alert"):
        BundleSource(ep)
    assert BundleSource(ep, freeze_at=ALERT).now() == ALERT


@pytest.mark.parametrize("tool,args,msg", [
    ("query_metric", {"name": "rate(up[5m])"}, "unknown metric"),            # no free PromQL
    ("query_metric", {"name": "span_calls_rate", "minutes": 0}, "minutes"),
    ("query_metric", {"name": "span_calls_rate", "minutes": 600}, "minutes"),
    ("search_logs", {"min_severity": "LOUD"}, "min_severity"),
    ("search_logs", {"limit": 10_000}, "limit"),
    ("execute_action", {}, "unknown tool"),                                  # write tools are not here
])
def test_tool_arguments_are_templated_and_bounded(bundle, tool, args, msg):
    with pytest.raises(ToolError, match=msg):
        replay_tools(bundle).call(tool, **args)


def test_injector_events_never_reach_the_tools_from_old_bundles_or_a_live_cluster(bundle, catalog):
    chaos = {"ts": ts(-3), "type": "Normal", "reason": "Updated", "object": "PodNetworkChaos/payment-6f7-x2x",
             "message": "Successfully update ObservedGeneration and PodIP of resource", "count": 1}
    old = bundle / "episodes" / "w01-0001" / "events.jsonl"     # as recorded before the filter covered events
    with old.open("a", encoding="utf-8") as f:
        f.write(json.dumps(chaos) + "\n")
    for tools in (replay_tools(bundle), live_tools(catalog, [chaos])):
        assert tools.recent_changes()
        assert "chaos" not in json.dumps([tools.call(t, **a) for t, a in CALLS]).lower()
