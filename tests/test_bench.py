import json
from datetime import UTC, datetime, timedelta

import httpx
import pyarrow.parquet as pq
import pytest

from nightshift.bench.bundle import Redactor, write_bundle
from nightshift.bench.exporters import (
    JaegerExporter,
    MetricSpec,
    PrometheusExporter,
    flatten_jaeger,
    flatten_otlp,
    parse_log_line,
    topology,
)
from nightshift.bench.index import write_index
from nightshift.bench.plan import plan_wave, shard
from nightshift.bench.recorder import Recorder, RecorderSettings, build_alert
from nightshift.bench.sink import HubSink, LocalSink
from nightshift.chaos.backends import BackendError
from nightshift.chaos.flags import active_faults
from nightshift.chaos.groundtruth import GroundTruthRecord

T0 = datetime(2026, 12, 18, 6, 0, tzinfo=UTC)


# --------------------------------------------------------------------------- plan


def test_plan_is_deterministic_and_shards_cover_it_once(catalog):
    a = plan_wave(catalog, wave=1, size=40)
    assert a == plan_wave(catalog, wave=1, size=40)
    assert a != plan_wave(catalog, wave=2, size=40)
    assert [i.episode_id for i in a[:2]] == ["w01-0000", "w01-0001"]
    shards = [shard(a, k, 4) for k in range(4)]
    assert sorted(i.episode_id for s in shards for i in s) == sorted(i.episode_id for i in a)
    assert all(300 <= i.hold_s <= 480 for i in a)
    assert "emitRawPii" not in {i.flag for i in a}                       # not usable as a fault
    pf = [i.variant for i in a if i.flag == "paymentFailure"]
    assert pf == ["10%", "50%"][: len(pf)]                               # variants are cycled


def test_plan_respects_flag_subset_and_fixed_hold(catalog):
    items = plan_wave(catalog, wave=3, size=4, hold_range_s=(60, 60), flags=["adFailure", "cartFailure"])
    assert {i.flag for i in items} == {"adFailure", "cartFailure"} and {i.hold_s for i in items} == {60}


# --------------------------------------------------------------------------- exporters


def jaeger_trace(trace_id, spans):
    return {"traceID": trace_id, "processes": {"p1": {"serviceName": "frontend"}, "p2": {"serviceName": "ad"}},
            "spans": spans}


def span(sid, pid, parent=None, error=False, extra=None):
    tags = [{"key": "span.kind", "value": "server"}] + ([{"key": "error", "value": True}] if error else [])
    tags += [{"key": k, "value": v} for k, v in (extra or {}).items()]
    refs = [{"refType": "CHILD_OF", "spanID": parent}] if parent else []
    return {"traceID": "t1", "spanID": sid, "processID": pid, "operationName": "op", "startTime": 1_000,
            "duration": 50, "tags": tags, "references": refs}


def test_flatten_keeps_all_errors_and_a_stable_sample_of_ok_spans():
    ok_ids = [f"{i:016x}" for i in range(400)]
    trace = jaeger_trace("t1", [span(s, "p1") for s in ok_ids] + [span("e1", "p2", error=True)])
    rows = flatten_jaeger([trace])
    assert any(r["span_id"] == "e1" and r["error"] and r["service"] == "ad" for r in rows)
    kept_ok = [r for r in rows if not r["error"]]
    assert 15 <= len(kept_ok) <= 70                                     # ~10 %
    assert rows == flatten_jaeger([trace])                              # deterministic


def test_flatten_keeps_every_slow_ok_span():
    slow = [span(f"{i:016x}", "p1") for i in range(40)]
    for s in slow:
        s["duration"] = 1_500_000
    rows = flatten_jaeger([jaeger_trace("t1", slow)])
    assert len(rows) == 40 and not any(r["error"] for r in rows)


def test_topology_counts_cross_service_edges():
    rows = flatten_jaeger([jaeger_trace("t1", [span("a", "p1", error=True), span("b", "p2", "a", error=True)])])
    topo = topology(rows)
    assert topo["edges"] == [{"from": "frontend", "to": "ad", "calls": 1, "errors": 1}]


def test_parse_log_line_extracts_severity_service_and_trace_id():
    row = parse_log_line("ad-6cdd5cc995-chfx5", "ad",
                         "2026-12-18T06:46:32.123Z 2026-12-18 06:46:32 - oteldemo.AdService - GetAds Failed WARN "
                         "trace_id=a454a0fb6d475783c59ee2187e9d3248 span_id=1")
    assert row["service"] == "ad" and row["severity"] == "WARN" and row["trace_id"].startswith("a454")
    assert parse_log_line("p-1-2", "c", "not-a-timestamp hello") is None
    cases = {
        "      'service.criticality': 'critical',": "",                     # payment's object dump, not a severity
        "  severityText: 'error',": "ERROR",
        '{"level":50,"time":1797657633975,"msg":"checkout failed"}': "ERROR",   # pino
        '{"level":30,"time":1797657633975}': "INFO",
        "[2026-12-19 05:20:43.260][8][warning][main] drain": "WARN",           # envoy
        '10.42.0.22 - - [19/Dec/2026] "GET /x.jpg HTTP/1.1" 503 12 "-"': "ERROR",  # access log
        '[2026-12-19 05:21:46+00:00] "POST /getquote HTTP/1.1" 200 4': "INFO",
        "2026-12-19T05:28:49.370Z  INFO 1 --- [recommendation] RecommendationService": "INFO",
        "time=... level=error msg=boom": "ERROR",
        "Order confirmation email sent, error handling enabled": "",          # lower-case word in prose
    }
    for text, want in cases.items():
        assert parse_log_line("p-1-2", "c", "2026-12-18T09:09:18Z " + text)["severity"] == want, text
    dotnet = parse_log_line("cart-74cbccc8d8-r997b", "cart",
                            "2026-12-18T09:09:18Z fail: cart.cartstore.ValkeyCartStore[1]")
    assert dotnet["severity"] == "ERROR"
    coloured = parse_log_line("shipping-6857474878-ms59t", "shipping",
                              "2026-12-18T09:09:18Z \x1b[2m2026\x1b[0m \x1b[32m INFO\x1b[0m shipping quote")
    assert coloured["severity"] == "INFO" and "\x1b" not in coloured["message"]


def test_prometheus_exporter_skips_nan_and_counts_series():
    def handler(request):
        q = request.url.params["query"]
        if q.startswith("sum by (service_name, span_kind, status_code)"):
            res = [{"metric": {"service_name": "ad"}, "values": [[1.0, "0.5"], [16.0, "NaN"]]}]
        else:
            res = []
        return httpx.Response(200, json={"status": "success", "data": {"resultType": "matrix", "result": res}})

    spec = MetricSpec.load()
    exp = PrometheusExporter("http://prom", spec, client=httpx.Client(transport=httpx.MockTransport(handler)))
    rows, counts, errors = exp.export(T0, T0 + timedelta(minutes=5))
    assert rows == [{"ts": 1.0, "query": "span_calls_rate", "labels": '{"service_name": "ad"}', "value": 0.5}]
    assert counts["span_calls_rate"] == 1 and counts["kafka_consumer_lag"] == 0 and errors == []


def test_prometheus_exporter_skips_a_rejected_query_and_keeps_the_rest():
    def handler(request):
        if "jvm_gc" in request.url.params["query"]:
            return httpx.Response(422, json={"status": "error", "errorType": "execution",
                                             "error": "vector cannot contain metrics with the same labelset"})
        res = [{"metric": {"service_name": "ad"}, "values": [[1.0, "1"]]}]
        return httpx.Response(200, json={"status": "success", "data": {"resultType": "matrix", "result": res}})

    exp = PrometheusExporter("http://prom", client=httpx.Client(transport=httpx.MockTransport(handler)))
    rows, counts, errors = exp.export(T0, T0 + timedelta(minutes=5))
    assert counts["jvm_gc_duration_rate"] == -1 and len(errors) == 1 and "same labelset" in errors[0]
    assert len(rows) == len(exp.spec.queries) - 1
    assert exp.spec.step_s == 15 and len(exp.spec.queries) >= 8


# --------------------------------------------------------------------------- leakage guard and bundle


def test_redactor_removes_flag_identities(catalog):
    r = Redactor(f.flag for f in catalog)
    spans = [
        {"service": "ad", "name": "GetAds", "status_message": "adFailure triggered", "error": True,
         "attributes": json.dumps({"feature_flag.key": "adFailure", "feature_flag.variant": "on", "x": "ADFAILURE"})},
        {"service": "flagd", "name": "resolve", "status_message": "", "error": False, "attributes": "{}"},
    ]
    out = r.spans(spans)
    assert len(out) == 1 and "feature_flag" not in out[0]["attributes"]
    assert "adfailure" not in json.dumps(out).lower()
    assert r.text("paymentFailure at 50%") == "<flag> at 50%"
    logs = [{"service": "shipping", "message": 'feature_flag_key="intlShippingSlowdown" value=0'},
            {"service": "ad", "message": "GetAds Failed"}]
    assert [x["message"] for x in r.logs(logs)] == ["GetAds Failed"]
    provider = [{"service": "recommendation", "message": "d.o.c.p.flagd.resolver.rpc.RpcResolver : Initializing"}]
    assert r.logs(provider) == []
    metrics = [{"ts": 1.0, "query": "span_calls_rate", "labels": '{"service_name": "flagd"}', "value": 1.0},
               {"ts": 1.0, "query": "k8s_pod_cpu", "labels": '{"k8s_pod_name": "flagd-b7d7cbf77-mk8hl"}', "value": 1.0},
               {"ts": 1.0, "query": "span_calls_rate", "labels": '{"service_name": "cart"}', "value": 2.0}]
    assert [m["value"] for m in r.metrics(metrics)] == [2.0]
    spans = [{"service": "recommendation", "name": "get_product_list", "status_message": "",
              "attributes": '{"demo.feature_flag.recommendation_cache": false, "demo.product.count": "10"}'},
             {"service": "cart", "name": "POST", "status_message": "",
              "attributes": '{"server.address": "flagd", "server.port": 8013}'}]
    kept = r.spans(spans)
    assert len(kept) == 1 and kept[0]["attributes"] == '{"demo.product.count": "10"}'
    meta = r.meta({"image_digests": {"cart": "ghcr.io/x@sha256:1", "flagd": "ghcr.io/open-feature/flagd@sha256:2"}})
    assert meta["image_digests"] == {"cart": "ghcr.io/x@sha256:1"}


def bundle_args(catalog, status="completed"):
    rec = GroundTruthRecord(episode_id="w01-0000", env="staging", flag="adFailure", variant="on",
                            mechanism="error_injection", root_cause_service="ad", affected_services=["ad"],
                            status=status)
    return dict(meta={"status": status}, alert={"service": "ad"},
                metrics=[{"ts": 1.0, "query": "q", "labels": "{}", "value": 1.0}],
                spans=flatten_jaeger([jaeger_trace("t1", [span("e1", "p2", error=True)])]),
                logs=[{"ts": 1.0, "pod": "ad-1-2", "container": "ad", "service": "ad", "severity": "WARN",
                       "trace_id": None, "message": "adFailure on"}],
                events=[{"ts": 1.0, "type": "Normal", "reason": "ConfigChange", "object": "config/cfg-1",
                         "message": "change", "count": 1}],
                topology={"edges": []}, label=rec.model_dump(mode="json"), redactor=Redactor(f.flag for f in catalog))


def test_write_bundle_keeps_label_outside_and_index_reports_coverage(catalog, tmp_path):
    entry = write_bundle(tmp_path, "w01-0000", **bundle_args(catalog))
    ep = tmp_path / "episodes" / "w01-0000"
    assert sorted(p.name for p in ep.iterdir()) == ["alert.json", "events.jsonl", "logs.parquet", "meta.json",
                                                   "metrics.parquet", "topology.json", "traces.parquet"]
    assert (tmp_path / "labels" / "w01-0000.json").exists()
    bundle_text = "".join(p.read_bytes().decode("latin-1") for p in ep.iterdir())
    assert "adFailure" not in bundle_text                               # the answer never ships in the bundle
    assert pq.read_table(ep / "logs.parquet").to_pylist()[0]["message"] == "<flag> on"
    assert entry["bytes"] > 0 and len(entry["files"]["meta.json"]["sha256"]) == 64

    write_bundle(tmp_path, "w01-0001", **bundle_args(catalog, status="no_effect"))
    idx = write_index(tmp_path)
    cov = json.loads((tmp_path / "labels" / "coverage.json").read_text())
    assert cov["episodes"] == 2 and cov["usable"] == 1 and cov["usable_by_flag"] == {"adFailure": 1}
    assert "adFailure" not in (tmp_path / "manifest.json").read_text()
    assert idx["coverage"]["by_status"] == {"completed": 1, "no_effect": 1}


def test_an_export_error_flags_an_episode_but_keeps_it_usable(catalog, tmp_path):
    write_bundle(tmp_path, "w02-0000", **bundle_args(catalog))
    args = bundle_args(catalog)
    args["meta"] = {**args["meta"], "export_errors": ["traces/hold: Jaeger answered 500"]}
    write_bundle(tmp_path, "w02-0001", **args)
    idx = write_index(tmp_path)
    assert idx["coverage"]["usable"] == 2 and idx["coverage"]["usable_partial"] == 1
    flagged = {e["episode_id"]: e["export_errors"] for e in idx["manifest"]["episodes"]}
    assert flagged == {"w02-0000": 0, "w02-0001": 1}


def test_build_alert_prefers_user_facing_service():
    rec = GroundTruthRecord(episode_id="e", env="s", flag="f", variant="v", mechanism="m", root_cause_service="payment",
                            affected_services=[], first_impact_at=T0,
                            first_impact={"payment": ["error ratio 0.3 > 0.02"], "checkout": ["error ratio 0.3"]})
    alert = build_alert(rec)
    assert alert["service"] == "checkout" and set(alert["firing"]) == {"checkout", "payment"}
    assert build_alert(GroundTruthRecord(episode_id="e", env="s", flag="f", variant="v", mechanism="m",
                                         root_cause_service="x", affected_services=[])) is None


# --------------------------------------------------------------------------- recorder end to end (fakes)


class FakeJaeger:
    def __init__(self):
        self.windows = []

    def export(self, start, end):
        self.windows.append((start, end))
        return flatten_jaeger([jaeger_trace("t1", [span(f"e{len(self.windows)}", "p2", error=True)])])


class FakeProm:
    spec = MetricSpec(step_s=15, queries={"q": "up"})

    def export(self, start, end):
        return [{"ts": start.timestamp(), "query": "q", "labels": "{}", "value": 1.0}], {"q": 1}, []


class FakeK8s:
    def logs(self, start, end):
        return []

    def events(self, start, end):
        return []

    def image_digests(self):
        return {"ad": "sha256:abc"}


def make_recorder(rig, catalog, tmp_path, **kw):
    orch = rig.make(hold_poll_s=30, no_effect_retries=0)
    clock = {"t": T0}

    def sleep(s):
        rig.clock.sleep(s)
        clock["t"] += timedelta(seconds=s)

    settings = RecorderSettings(wave=1, baseline_s=120, warmup_poll_s=1, **kw)
    jaeger = FakeJaeger()
    rec = Recorder(orch, catalog, tmp_path, settings, prom=FakeProm(), jaeger=jaeger, k8s=FakeK8s(),
                   log=rig.logs.append, sleep=sleep, monotonic=rig.clock.monotonic, now=lambda: clock["t"])
    return rec, jaeger


def test_recorder_writes_bundles_marks_progress_and_resumes(rig, catalog, tmp_path):
    items = plan_wave(catalog, 1, 2, hold_range_s=(60, 60), flags=["paymentFailure", "cartFailure"])
    rec, jaeger = make_recorder(rig, catalog, tmp_path)
    summary = rec.record(items)
    assert summary["stopped"] is None
    assert [r["final_status"] for r in summary["recorded"]] == ["completed", "completed"]
    for it in items:
        ep = tmp_path / "episodes" / it.episode_id
        meta = json.loads((ep / "meta.json").read_text())
        alert = json.loads((ep / "alert.json").read_text())
        assert meta["status"] == "completed" and meta["alert_at"] == alert["fired_at"]
        assert "flag" not in meta and meta["image_digests"] == {"ad": "sha256:abc"}
        label = json.loads((tmp_path / "labels" / f"{it.episode_id}.json").read_text())
        assert label["flag"] == it.flag and label["baseline_started_at"] and label["first_impact_at"]
        events = [json.loads(line) for line in (ep / "events.jsonl").read_text().splitlines()]
        assert [e["reason"] for e in events] == ["ConfigChange", "ConfigChange"]
        assert events[0]["object"].startswith("config/cfg-") and events[0]["object"] == events[1]["object"]
        assert events[0]["message"].endswith(" applied") and events[1]["message"].endswith(" rolled back")
        assert "flag" not in json.dumps(events).lower()
    assert len(jaeger.windows) == 6                                     # baseline, hold, recovery per episode
    assert LocalSink(tmp_path).done(1) == {i.episode_id for i in items}

    again, _ = make_recorder(rig, catalog, tmp_path)                    # a re-run of the wave skips finished items
    assert again.record(items)["skipped_done"] == 2


def test_recorder_retries_no_effect_and_stops_at_deadline(rig, catalog, tmp_path):
    from nightshift.chaos.health import HealthReport

    class Blind:
        calls = 0

        def check(self):
            return HealthReport([])

    rig.health = Blind()
    items = plan_wave(catalog, 1, 3, hold_range_s=(60, 60), flags=["adFailure"])
    rec, _ = make_recorder(rig, catalog, tmp_path, deadline_s=1500)  # room for one item (2 attempts x ~240 s), not two
    summary = rec.record(items)
    first = summary["recorded"][0]
    assert first["final_status"] == "no_effect"
    assert [a["episode_id"] for a in first["attempts"]] == ["w01-0000", "w01-0000-r1"]
    assert summary["stopped"].startswith("deadline") and summary["left"] == ["w01-0001", "w01-0002"]


def test_a_dirty_baseline_is_recorded_again_not_the_end_of_the_shard(rig, catalog, tmp_path):
    from nightshift.chaos.health import HealthReport, ServiceHealth

    real = rig.health

    class Blip:
        dirty = 0

        def check(self):
            if self.dirty:
                self.dirty -= 1
                return HealthReport([ServiceHealth("agent", 0.045, 180.0, ["error ratio 0.045 > 0.02"])])
            return real.check()

    blip = rig.health = Blip()
    items = plan_wave(catalog, 1, 2, hold_range_s=(60, 60), flags=["paymentFailure", "cartFailure"])
    rec, _ = make_recorder(rig, catalog, tmp_path)
    inner, baselines = rec.sleep, []

    def sleep(s):
        inner(s)
        if s == rec.s.baseline_s:
            baselines.append(s)
            if len(baselines) == 1:
                blip.dirty = 1  # the shop turns red right as the first baseline ends

    rec.sleep = sleep
    summary = rec.record(items)
    assert summary["stopped"] is None
    assert [r["final_status"] for r in summary["recorded"]] == ["completed", "completed"]
    assert len(baselines) == 3                                          # the spoiled one, then one per episode
    assert any("recording the baseline again" in line for line in rig.logs)


def test_watchdog_reverts_a_stuck_episode_and_keeps_the_finished_ones(rig, catalog, tmp_path):
    import time as real_time

    items = plan_wave(catalog, 1, 3, hold_range_s=(60, 60), flags=["paymentFailure", "cartFailure", "adFailure"])
    rec, jaeger = make_recorder(rig, catalog, tmp_path)
    rec.episode_limit = lambda item: 0.5 if item is items[1] else None
    fast_export = jaeger.export

    def export(start, end):
        if len(jaeger.windows) == 4:                    # the second item's hold export never comes back
            for _ in range(200):
                real_time.sleep(0.05)
        return fast_export(start, end)

    jaeger.export = export
    started = real_time.monotonic()
    summary = rec.record(items)
    assert real_time.monotonic() - started < 5
    assert summary["stopped"].startswith(f"{items[1].episode_id}: ran past")
    assert [r["item"] for r in summary["recorded"]] == [items[0].episode_id]
    assert summary["left"] == [items[1].episode_id, items[2].episode_id]
    assert LocalSink(tmp_path).done(1) == {items[0].episode_id}  # the next run records the other two
    stuck = rig.labels.read_all()[-1]
    assert stuck.episode_id == items[1].episode_id and stuck.status == "aborted" and stuck.reverted_at
    assert not active_faults(rig.store.config, catalog)


def test_export_time_budgets_skip_the_rest_and_say_so(rig, catalog, tmp_path):
    def handler(request):
        if request.url.path.endswith("/services"):
            return httpx.Response(200, json={"services": ["ad", "cart", "checkout"]})
        return httpx.Response(200, json=otlp_body())

    ticks = iter([0, 0, 400, 400])
    exp = JaegerExporter("http://jaeger", client=httpx.Client(transport=httpx.MockTransport(handler)),
                         budget_s=300, clock=lambda: next(ticks))
    exp.api = ("/api/v3", "v3")
    assert exp.export(T0, T0 + timedelta(minutes=5)) and exp.skipped == ["cart", "checkout"]

    items = plan_wave(catalog, 1, 1, hold_range_s=(60, 60), flags=["paymentFailure"])
    rec, jaeger = make_recorder(rig, catalog, tmp_path)
    jaeger.skipped = ["cart"]
    rec.record(items)
    meta = json.loads((tmp_path / "episodes" / items[0].episode_id / "meta.json").read_text())
    notes = [e for e in meta["export_errors"] if "time budget" in e]
    assert [n.split(":")[0] for n in notes] == ["traces/baseline", "traces/hold", "traces/recovery"]


def test_hub_sink_pushes_bundle_label_and_marker_to_separate_repos(tmp_path, catalog):
    class FakeApi:
        def __init__(self):
            self.calls = []

        def create_repo(self, repo, **kw):
            self.calls.append(("create", repo, kw["private"]))

        def list_repo_files(self, repo, repo_type):
            return ["progress/wave-01/w01-0003.json", "episodes/w01-0003/meta.json"]

        def upload_folder(self, **kw):
            self.calls.append(("folder", kw["repo_id"], kw["path_in_repo"]))

        def upload_file(self, **kw):
            self.calls.append(("file", kw["repo_id"], kw["path_in_repo"]))

    api = FakeApi()
    sink = HubSink(tmp_path, "me/nightshift-bench", "tok", api=api)
    write_bundle(tmp_path, "w01-0000", **bundle_args(catalog))
    sink.publish(tmp_path, "w01-0000")
    sink.mark(tmp_path, 1, "w01-0000", {"final_status": "completed"})
    assert ("create", "me/nightshift-bench-labels", True) in api.calls
    assert ("folder", "me/nightshift-bench", "episodes/w01-0000") in api.calls
    assert ("file", "me/nightshift-bench-labels", "labels/w01-0000.json") in api.calls
    assert ("file", "me/nightshift-bench", "progress/wave-01/w01-0000.json") in api.calls
    assert sink.done(1) == {"w01-0003", "w01-0000"}


class _HubError(Exception):
    def __init__(self, status):
        super().__init__(f"Server error '{status}'")
        self.response = type("R", (), {"status_code": status})()


class FlakyApi:
    """Fails the first `fail` commits with `status`, then accepts them."""

    def __init__(self, fail=0, status=502):
        self.fail, self.status, self.pushed = fail, status, []

    def create_repo(self, repo, **kw):
        pass

    def list_repo_files(self, repo, repo_type):
        return []

    def _commit(self, kw):
        if self.fail:
            self.fail -= 1
            raise _HubError(self.status)
        self.pushed.append(kw["path_in_repo"])

    upload_folder = upload_file = lambda self, **kw: self._commit(kw)


def test_hub_sink_rides_out_a_bad_gateway(tmp_path, catalog):
    waits, lines = [], []
    sink = HubSink(tmp_path, "me/b", "tok", api=FlakyApi(fail=2), sleep=waits.append, log=lines.append)
    write_bundle(tmp_path, "w02-0001", **bundle_args(catalog))
    sink.publish(tmp_path, "w02-0001")
    sink.mark(tmp_path, 2, "w02-0001", {"final_status": "completed", "attempts": [{"episode_id": "w02-0001"}]})
    assert sink.api.pushed == ["episodes/w02-0001", "labels/w02-0001.json", "progress/wave-02/w02-0001.json"]
    assert waits == [5.0, 10.0] and all("502" in line for line in lines)


def test_hub_sink_does_not_retry_a_refusal(tmp_path, catalog):
    waits = []
    sink = HubSink(tmp_path, "me/b", "tok", api=FlakyApi(fail=1, status=401), sleep=waits.append, log=print)
    write_bundle(tmp_path, "w02-0001", **bundle_args(catalog))
    with pytest.raises(_HubError):
        sink.publish(tmp_path, "w02-0001")
    assert waits == []


def test_an_episode_that_never_reached_the_hub_is_not_marked_done_there(tmp_path, catalog):
    lines = []
    sink = HubSink(tmp_path, "me/b", "tok", api=FlakyApi(fail=99), tries=3, sleep=lambda s: None, log=lines.append)
    write_bundle(tmp_path, "w02-0001", **bundle_args(catalog))
    with pytest.raises(_HubError):
        sink.publish(tmp_path, "w02-0001")
    sink.api.fail = 0
    sink.mark(tmp_path, 2, "w02-0001", {"final_status": "completed", "attempts": [{"episode_id": "w02-0001"}]})
    assert sink.api.pushed == []  # the next run of the wave records the item again
    assert "never reached the hub" in lines[-1]


def test_a_marker_that_cannot_be_pushed_does_not_end_the_shard(tmp_path):
    lines = []
    sink = HubSink(tmp_path, "me/b", "tok", api=FlakyApi(fail=99), tries=2, sleep=lambda s: None, log=lines.append)
    sink.mark(tmp_path, 2, "w02-0001", {"final_status": "completed", "attempts": []})
    assert "progress marker not pushed" in lines[-1]
    assert sink.done(2) == {"w02-0001"}  # kept locally


def test_push_existing_uploads_complete_bundles_labels_and_markers(tmp_path):
    calls = []

    class Api:
        def create_repo(self, repo, **kw):
            pass

        def upload_folder(self, **kw):
            calls.append(kw)

    for ep in ("w01-0000", "w01-0001"):
        (tmp_path / "episodes" / ep).mkdir(parents=True)
        (tmp_path / "episodes" / ep / "meta.json").write_text("{}")
        (tmp_path / "labels").mkdir(exist_ok=True)
        (tmp_path / "labels" / f"{ep}.json").write_text("{}")
    (tmp_path / "episodes" / "w01-0002").mkdir()                        # interrupted mid-write: no meta.json
    LocalSink(tmp_path).mark(tmp_path, 1, "w01-0000", {"final_status": "completed"})
    counts = HubSink(tmp_path, "me/bench", "tok", api=Api()).push_existing(tmp_path)
    assert counts == {"episodes": 2, "labels": 2, "markers": 1}
    data, labels = calls
    assert data["repo_id"] == "me/bench" and labels["repo_id"] == "me/bench-labels"
    assert "episodes/w01-0002/*" not in data["allow_patterns"] and "progress/*/*.json" in data["allow_patterns"]
    assert not any("labels" in p for p in data["allow_patterns"])           # the answer key stays separate
    assert labels["allow_patterns"] == ["labels/w01-0000.json", "labels/w01-0001.json"]


def test_cli_bench_plan(capsys):
    from nightshift.cli import main
    assert main(["bench", "plan", "--wave", "9", "--size", "6", "--shard", "1", "--of", "3"]) == 0
    out = capsys.readouterr().out
    assert "w09-0001" in out and "w09-0004" in out and "2 items" in out


@pytest.mark.parametrize("bad", [-1, 3])
def test_shard_bounds(catalog, bad):
    with pytest.raises(ValueError):
        shard(plan_wave(catalog, 1, 3), bad, 3)


def otlp_body(service="ad", error=True, span_id="00f067aa0ba902b7"):
    return {"result": {"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": service}}]},
        "scopeSpans": [{"spans": [{
            "traceId": "4bf92f3577b34da6a3ce929d0e0e4736", "spanId": span_id, "parentSpanId": "",
            "name": "oteldemo.AdService/GetAds", "kind": 2,
            "startTimeUnixNano": "1766040000000000000", "endTimeUnixNano": "1766040000050000000",
            "attributes": [{"key": "rpc.system", "value": {"stringValue": "grpc"}}],
            "status": {"code": 2 if error else 0, "message": "UNAVAILABLE"}}]}]}]}}


def test_flatten_otlp_matches_the_legacy_row_shape():
    rows = flatten_otlp(otlp_body())
    assert rows == [{"trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7",
                     "parent_span_id": None, "service": "ad", "name": "oteldemo.AdService/GetAds",
                     "kind": "server", "start_us": 1766040000000000, "duration_us": 50000, "error": True,
                     "status_message": "UNAVAILABLE", "attributes": '{"rpc.system": "grpc"}'}]
    b64 = otlp_body(span_id="APBnqgupArc=")                              # base64 ids are normalised to hex
    assert flatten_otlp(b64)[0]["span_id"] == "00f067aa0ba902b7"


@pytest.mark.parametrize("live_prefix,flavor", [("/api/v3", "v3"), ("/jaeger/ui/api", "legacy")])
def test_jaeger_exporter_finds_whichever_api_is_served(live_prefix, flavor):
    def handler(request):
        path = request.url.path
        if not path.startswith(live_prefix + "/") or (flavor == "legacy" and "/v3/" in path):
            return httpx.Response(404, text="404 page not found")
        if path.endswith("/services"):
            names = ["ad", "jaeger"]
            return httpx.Response(200, json={"services": names} if flavor == "v3" else {"data": names})
        if flavor == "v3":
            return httpx.Response(200, json=otlp_body())
        return httpx.Response(200, json={"data": [jaeger_trace("t1", [span("e1", "p2", error=True)])]})

    exp = JaegerExporter("http://jaeger", client=httpx.Client(transport=httpx.MockTransport(handler)))
    rows = exp.export(T0, T0 + timedelta(minutes=5))
    assert exp.api == (live_prefix, flavor)
    assert exp.services() == ["ad"] and rows and all(r["error"] for r in rows)


def test_jaeger_exporter_reports_what_it_tried_when_nothing_answers():
    exp = JaegerExporter("http://jaeger", client=httpx.Client(transport=httpx.MockTransport(
        lambda r: httpx.Response(404))))
    with pytest.raises(BackendError, match="no Jaeger query API found"):
        exp.services()



def test_bundle_never_mentions_the_injection_mechanism(catalog, tmp_path):
    args = bundle_args(catalog)
    digests = {"ad": "x@sha256:1", "flagd": "open-feature/flagd@sha256:2"}
    args["meta"] = {"status": "completed", "image_digests": digests}
    args["metrics"] += [{"ts": 1.0, "query": "span_calls_rate", "labels": '{"service_name": "flagd"}', "value": 1.0}]
    args["spans"] += [{**args["spans"][0], "span_id": "f1", "service": "flagd", "name": "flagd.evaluation.v1/Resolve"}]
    args["logs"] += [{**args["logs"][0], "message": "dev.openfeature.contrib.providers.flagd: stream reconnected"}]
    chaos = {"ts": 1.0, "type": "Normal", "reason": "Updated", "object": "PodNetworkChaos/cart-7d9f-abcde",
             "message": "Successfully update ObservedGeneration and PodIP of resource", "count": 1}
    kept = {"ts": 1.0, "type": "Warning", "reason": "Unhealthy", "object": "Pod/cart-7d9f-abcde",
            "message": "Readiness probe failed", "count": 1}
    args["events"] = [chaos, kept, {**chaos, "object": "Pod/cart-7d9f-abcde", "message": "by chaos-daemon"}]
    write_bundle(tmp_path, "w01-0000", **args)
    for f in (tmp_path / "episodes" / "w01-0000").iterdir():
        text = json.dumps(pq.read_table(f).to_pylist(), default=str) if f.suffix == ".parquet" else f.read_text()
        assert "adFailure" not in text, f.name
        for word in ("flagd", "feature_flag", "openfeature", "chaos"):
            assert word not in text.lower(), (f.name, word)


def test_a_frozen_plan_wins_over_the_catalog_and_pins_its_size(tmp_path, capsys):
    from nightshift.cli import main
    plans = tmp_path / "plans"
    assert main(["bench", "plan", "--wave", "7", "--size", "6", "--plans", str(plans), "--freeze"]) == 0
    frozen = json.loads((plans / "wave-07.json").read_text(encoding="utf-8"))
    assert frozen["size"] == 6 and len(frozen["items"]) == 6
    # Hand-edit the frozen file: the edit must be what `plan` prints, not a fresh computation.
    frozen["items"][0]["flag"], frozen["items"][0]["variant"] = "adFailure", "on"
    (plans / "wave-07.json").write_text(json.dumps(frozen), encoding="utf-8")
    capsys.readouterr()
    assert main(["bench", "plan", "--wave", "7", "--size", "6", "--plans", str(plans)]) == 0
    assert "w07-0000  adFailure=on" in capsys.readouterr().out
    with pytest.raises(SystemExit, match="frozen with 6 items"):
        main(["bench", "plan", "--wave", "7", "--size", "8", "--plans", str(plans)])
    with pytest.raises(SystemExit, match="exists"):
        main(["bench", "plan", "--wave", "7", "--size", "6", "--plans", str(plans), "--freeze"])


def test_wave_one_is_frozen_with_what_was_recorded():
    from nightshift.bench.plan import load_frozen
    from nightshift.cli import DEFAULT_PLANS
    items = load_frozen(DEFAULT_PLANS / "wave-01.json")
    assert len(items) == 20
    by_id = {i.episode_id: (i.flag, i.variant) for i in items}
    # Spot checks against the recorded bundles; the computed plan has moved on since faults were excluded.
    assert by_id["w01-0004"] == ("failedReadinessProbe", "on")
    assert by_id["w01-0014"] == ("recommendationCacheFailure", "on")
    assert by_id["w01-0019"] == ("adHighCpu", "on")


def test_hub_repo_takes_the_owner_from_the_token_and_refuses_placeholders():
    from nightshift.bench.sink import resolve_repo

    class Api:
        def whoami(self):
            return {"name": "someone"}

    assert resolve_repo("nightshift-bench", Api()) == "someone/nightshift-bench"
    assert resolve_repo("org/nightshift-bench", Api()) == "org/nightshift-bench"
    for bad in ("YOUR_HF_USERNAME/nightshift-bench", "<your-hf-username>/nightshift-bench", " "):
        with pytest.raises(ValueError, match="placeholder"):
            resolve_repo(bad, Api())


def test_hub_verify_reads_back_bundles_labels_markers_and_privacy(tmp_path):
    from types import SimpleNamespace

    from nightshift.bench.sink import HubSink

    class Api:
        def create_repo(self, *a, **k):
            pass

        def list_repo_files(self, repo, repo_type):
            if repo.endswith("-labels"):
                return ["labels/w01-0000.json", "labels/w01-0001.json", ".gitattributes"]
            return ["episodes/w01-0000/meta.json", "episodes/w01-0000/traces.parquet", "episodes/w01-0001/meta.json",
                    "progress/wave-01/w01-0000.json", "README.md"]

        def repo_info(self, repo, repo_type):
            return SimpleNamespace(private=True)

    held = HubSink(tmp_path, "me/bench", "tok", api=Api()).verify()
    assert held == {"episodes": 2, "markers": 1, "labels": 2, "private": True}
