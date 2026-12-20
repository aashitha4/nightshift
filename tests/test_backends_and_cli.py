import json
import subprocess

import httpx
import pytest
import yaml

from nightshift.chaos.backends import (
    BackendError,
    FileFlagStore,
    KubectlFlagStore,
    KubectlPodWatcher,
    OfrepVerifier,
)
from nightshift.chaos.health import PrometheusHealthChecker, SloConfig
from nightshift.cli import main

from .conftest import FIXTURE

# --------------------------------------------------------------------------- flag stores


def test_file_store_round_trip(tmp_path, demo_config):
    path = tmp_path / "demo.flagd.json"
    path.write_text(json.dumps(demo_config), encoding="utf-8")
    store = FileFlagStore(path)
    cfg = store.read()
    cfg["flags"]["adFailure"]["defaultVariant"] = "on"
    store.write(cfg)
    assert json.loads(path.read_text(encoding="utf-8"))["flags"]["adFailure"]["defaultVariant"] == "on"


def test_kubectl_store_uses_argument_lists_and_stdin(monkeypatch, demo_config):
    calls = []

    def fake_run(cmd, input=None, **kw):
        calls.append((cmd, input))
        out = json.dumps(demo_config) if "cat" in cmd else ""
        return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    store = KubectlFlagStore(namespace="otel-demo", context="k3d-nightshift-staging")
    assert store.read() == demo_config
    store.write(demo_config)
    read_cmd, write = calls[0][0], calls[1]
    assert read_cmd[:3] == ["kubectl", "--context", "k3d-nightshift-staging"]
    assert "deploy/flagd" in read_cmd and read_cmd[read_cmd.index("-c") + 1] == "flagd-ui"
    assert read_cmd[-2:] == ["cat", "/app/data/demo.flagd.json"]
    assert write[0][-3:] == ["sh", "-c", "cat > /app/data/demo.flagd.json"]
    assert json.loads(write[1]) == demo_config


def test_kubectl_store_surfaces_errors(monkeypatch):
    monkeypatch.setattr(subprocess, "run", lambda cmd, **kw: subprocess.CompletedProcess(
        cmd, 1, stdout="", stderr='Error from server (NotFound): deployments.apps "flagd" not found'))
    with pytest.raises(BackendError, match="NotFound"):
        KubectlFlagStore(namespace="otel-demo").read()


# --------------------------------------------------------------------------- OFREP


def test_ofrep_verifier_posts_context_and_returns_variant():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"key": "productCatalogFailure", "value": True, "variant": "on",
                                         "reason": "TARGETING_MATCH"})

    v = OfrepVerifier("http://127.0.0.1:18016/", client=httpx.Client(transport=httpx.MockTransport(handler)))
    assert v.evaluate("productCatalogFailure", {"product_id": "OLJCESPC7Z"}) == "on"
    assert seen["url"] == "http://127.0.0.1:18016/ofrep/v1/evaluate/flags/productCatalogFailure"
    assert seen["body"]["context"]["product_id"] == "OLJCESPC7Z"


def test_ofrep_verifier_raises_on_http_error():
    client = httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(404, text="flag not found")))
    with pytest.raises(BackendError, match="404"):
        OfrepVerifier("http://x", client=client).evaluate("nope", {})


# --------------------------------------------------------------------------- Prometheus


def prom_vector(values):
    return {"status": "success", "data": {"resultType": "vector", "result": [
        {"metric": {"service_name": s}, "value": [0, str(v)]} for s, v in values.items()]}}


def test_health_checker_flags_threshold_breaches_and_missing_services():
    slo = SloConfig.load()

    def handler(request: httpx.Request) -> httpx.Response:
        q = request.url.params["query"]
        if "histogram_quantile" in q:
            return httpx.Response(200, json=prom_vector({"frontend": 210, "checkout": 2600, "cart": "NaN"}))
        return httpx.Response(200, json=prom_vector({"frontend": 0.001, "checkout": 0.31, "cart": 0.0}))

    checker = PrometheusHealthChecker("http://prom", slo, client=httpx.Client(
        transport=httpx.MockTransport(handler)))
    report = checker.check()
    by = {s.service: s for s in report.services}
    assert by["frontend"].ok
    assert not by["checkout"].ok and len(by["checkout"].problems) == 2   # errors and latency
    assert by["cart"].ok and by["cart"].p95_ms is None                     # NaN dropped, errors fine
    assert "no span metrics" in by["payment"].problems[0]                  # absent entirely
    assert not report.ok


def test_slo_queries_render_valid_promql():
    slo = SloConfig.load()
    q = slo.error_ratio_query.format(window="5m", span_kind="SPAN_KIND_SERVER")
    assert '{span_kind="SPAN_KIND_SERVER",status_code="STATUS_CODE_ERROR"}[5m]' in q
    assert "{" not in slo.p95_query.format(window="5m", span_kind="SPAN_KIND_CONSUMER").split("(", 1)[0]
    assert 'span_kind="SPAN_KIND_CONSUMER"' in slo.p95_query.format(window="5m", span_kind="SPAN_KIND_CONSUMER")


def test_consumer_services_are_measured_on_consumer_spans_and_may_be_optional():
    slo = SloConfig.load()
    assert slo.span_kind("fraud-detection") == "SPAN_KIND_CONSUMER" and not slo.optional("fraud-detection")
    slo.services["fraud-detection"]["optional"] = True               # exercise the optional path
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        q = request.url.params["query"]
        seen.append(q)
        consumer = "SPAN_KIND_CONSUMER" in q
        if "histogram_quantile" in q:
            return httpx.Response(200, json=prom_vector({"fraud-detection": 3200} if consumer else {}))
        return httpx.Response(200, json=prom_vector({}))

    checker = PrometheusHealthChecker("http://prom", slo, client=httpx.Client(
        transport=httpx.MockTransport(handler)))
    by = {s.service: s for s in checker.check().services}
    assert len(seen) == 5                                           # server and consumer pairs, plus CPU
    assert by["fraud-detection"].problems == ["p95 3200 ms > 500 ms"]

    def empty(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=prom_vector({}))

    checker = PrometheusHealthChecker("http://prom", slo, client=httpx.Client(transport=httpx.MockTransport(empty)))
    by = {s.service: s for s in checker.check().services}
    assert by["fraud-detection"].ok                                 # optional: missing data is fine
    assert "no span metrics" in by["checkout"].problems[0]          # required: missing data is a problem


def test_cpu_saturation_is_a_problem_but_missing_cpu_data_is_not():
    slo = SloConfig.load()
    assert slo.max_cpu("ad") == 0.25 and slo.max_cpu("cart") is None
    q = slo.cpu_query.format(window="5m")
    assert '{__name__=~"container_cpu_usage(_ratio)?"}[2m]' in q and '"service_name"' in q

    def handler(cpu):
        def h(request: httpx.Request) -> httpx.Response:
            query = request.url.params["query"]
            if "container_cpu" in query:
                if cpu is None:
                    return httpx.Response(422, json={"status": "error", "error": "no such metric"})
                return httpx.Response(200, json=prom_vector(cpu))
            return httpx.Response(200, json=prom_vector({s: 0.0 for s in slo.services}))
        return h

    def check(cpu):
        client = httpx.Client(transport=httpx.MockTransport(handler(cpu)))
        c = PrometheusHealthChecker("http://prom", slo, client=client)
        return {s.service: s for s in c.check().services}

    by = check({"ad": 0.49, "cart": 0.9})
    assert by["ad"].problems == ["cpu 0.49 cores > 0.25"] and by["ad"].cpu_cores == 0.49
    assert by["cart"].ok                                             # no CPU limit configured for cart
    assert check({"ad": 0.01})["ad"].ok
    assert check(None)["ad"].ok                                      # metric missing on this build: skipped


# --------------------------------------------------------------------------- CLI, end to end offline


def test_cli_list_and_validate(capsys):
    assert main(["chaos", "list"]) == 0
    assert "productCatalogLockContention" in capsys.readouterr().out
    assert main(["chaos", "validate", "--flag-config", str(FIXTURE)]) == 0


def test_cli_cycle_against_a_real_flag_file(tmp_path, capsys):
    flag_file = tmp_path / "demo.flagd.json"
    flag_file.write_text(FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    envs = tmp_path / "envs.yaml"
    envs.write_text(yaml.safe_dump({"envs": {"compose": {
        "kind": "compose", "flag_file": str(flag_file),
        "ofrep_url": "http://127.0.0.1:1", "prom_url": "http://127.0.0.1:1"}}}), encoding="utf-8")
    labels = tmp_path / "labels.jsonl"
    common = ["--env", "compose", "--envs", str(envs), "--labels", str(labels), "--no-verify", "--skip-health"]

    code = main(["chaos", "cycle", "--hold", "0", *common])
    out = capsys.readouterr().out
    assert code == 0, out
    assert "5 episodes for 5 faults, all reverted" in out and "impact not measured" in out
    assert json.loads(flag_file.read_text(encoding="utf-8")) == json.loads(FIXTURE.read_text(encoding="utf-8"))
    assert len(labels.read_text(encoding="utf-8").splitlines()) == 5


def test_pod_watcher_sums_container_restarts_by_service_label(monkeypatch):
    pods = {"items": [
        {"metadata": {"name": "recommendation-1"}, "status": {"containerStatuses": [
            {"restartCount": 2, "lastState": {"terminated": {"reason": "OOMKilled"}}}]}},
        {"metadata": {"name": "recommendation-2"}, "status": {}},          # still pending: no statuses yet
    ]}
    seen = []

    def fake_run(cmd, **kw):
        seen.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(pods), stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    out = KubectlPodWatcher("otel-demo", context="k3d-x").restarts("recommendation")
    assert out == {"recommendation-1": (2, "OOMKilled"), "recommendation-2": (0, "")}
    assert seen[0][-4:] == ["-l", "opentelemetry.io/name=recommendation", "-o", "json"]
    assert "k3d-x" in seen[0]
