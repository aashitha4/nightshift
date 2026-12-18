import pytest

from nightshift.chaos.flags import active_faults, config_hash, parse_flag_spec
from nightshift.chaos.orchestrator import NotCleanError, OrchestratorError
from nightshift.cli import WEEK1_CYCLE


def specs(catalog, names):
    return [parse_flag_spec(n, catalog) for n in names]


def test_week1_cycle_injects_and_reverts_five_faults_back_to_clean(rig, catalog, demo_config):
    orch = rig.make()
    result = orch.cycle(specs(catalog, WEEK1_CYCLE), hold_s=60)

    assert result.ok, result.reason
    assert [r.flag for r in result.records] == [s.split(":")[0] for s in WEEK1_CYCLE]
    assert all(r.status == "completed" for r in result.records)
    assert active_faults(rig.store.config, catalog) == {}
    assert config_hash(rig.store.config) == config_hash(demo_config)
    labels = rig.labels.read_all()
    assert len(labels) == 5
    for r in labels:
        assert r.config_hash_before == r.config_hash_after == config_hash(demo_config)
        assert r.config_hash_injected != r.config_hash_before
        assert r.injected_at and r.reverted_at and r.recovered_at
        assert r.recovery_seconds is not None and r.recovery_seconds >= 0
    assert labels[2].mechanism == "db_lock_contention"
    assert labels[2].root_cause_service == "product-catalog"


def test_preflight_refuses_when_a_fault_is_already_active(rig, catalog):
    orch = rig.make()
    fault, variant = parse_flag_spec("adFailure", catalog)
    orch.inject(fault, variant)
    writes = rig.store.writes
    with pytest.raises(NotCleanError, match="already active"):
        orch.run_episode(*parse_flag_spec("paymentFailure:50%", catalog), hold_s=10)
    assert rig.store.writes == writes                       # nothing touched
    assert rig.labels.read_all()[-1].status == "aborted"    # but the attempt is logged


def test_preflight_refuses_when_baseline_slos_are_red(rig, catalog):
    rig.health = type(rig.health)(rig.store, catalog, recovery_checks=3, start_unhealthy=True)
    orch = rig.make()
    with pytest.raises(NotCleanError, match="SLOs not green"):
        orch.run_episode(*parse_flag_spec("adFailure", catalog), hold_s=10)
    assert rig.store.writes == 0


@pytest.mark.parametrize("exc", [RuntimeError("boom"), KeyboardInterrupt()])
def test_revert_always_runs_even_if_the_hold_is_interrupted(rig, catalog, exc):
    orch = rig.make()
    fault, variant = parse_flag_spec("cartFailure:50%", catalog)
    with pytest.raises(type(exc)), orch.episode(fault, variant):
        assert active_faults(rig.store.config, catalog) == {"cartFailure": "50%"}
        raise exc
    assert active_faults(rig.store.config, catalog) == {}
    rec = rig.labels.read_all()[-1]
    assert rec.status == "aborted" and rec.reverted_at is not None
    assert type(exc).__name__ in rec.notes[0]


def test_write_only_counts_once_flagd_serves_it(rig, catalog):
    rig.flagd.lag = 3   # flagd answers with the old variant three times before reloading
    orch = rig.make()
    orch.inject(*parse_flag_spec("adFailure", catalog))
    assert rig.flagd.calls >= 4
    assert rig.clock.slept  # it polled


def test_flagd_never_picks_up_the_file_fails_and_still_reverts_the_file(rig, catalog):
    rig.flagd.broken = True
    orch = rig.make(verify_timeout_s=6)
    result = orch.cycle(specs(catalog, ["adFailure", "paymentFailure"]), hold_s=10)
    assert result.stopped_early and "did not serve" in result.reason
    assert len(result.records) == 1                        # the second fault never ran
    assert active_faults(rig.store.config, catalog) == {}  # file put back
    assert result.records[0].status in {"inject_failed", "revert_failed"}


def test_cycle_stops_when_the_shop_does_not_recover(rig, catalog):
    rig.health = type(rig.health)(rig.store, catalog, recovery_checks=10_000)
    orch = rig.make(recovery_timeout_s=60)
    result = orch.cycle(specs(catalog, ["adFailure", "paymentFailure"]), hold_s=10)
    assert result.stopped_early
    assert [r.status for r in result.records] == ["not_recovered"]
    assert "did not recover" in result.records[0].notes[-1]


def test_memory_leak_faults_restart_the_service_on_revert(rig, catalog):
    orch = rig.make()
    rec = orch.run_episode(*parse_flag_spec("emailMemoryLeak:1000x", catalog), hold_s=30)
    assert rig.restarter.restarted == ["email"]
    assert rec.restarted_services == ["email"] and rec.status == "completed"


def test_inject_is_idempotent(rig, catalog):
    orch = rig.make()
    fault, variant = parse_flag_spec("paymentFailure:50%", catalog)
    orch.inject(fault, variant)
    writes = rig.store.writes
    before, after = orch.inject(fault, variant)
    assert rig.store.writes == writes and before == after


def test_multi_fault_needs_explicit_opt_in(rig, catalog):
    orch = rig.make()
    orch.inject(*parse_flag_spec("adFailure", catalog))
    with pytest.raises(OrchestratorError, match="other faults active"):
        orch.inject(*parse_flag_spec("paymentFailure", catalog))
    multi = rig.make(allow_multi=True)
    multi.inject(*parse_flag_spec("paymentFailure", catalog))
    assert set(active_faults(rig.store.config, catalog)) == {"adFailure", "paymentFailure"}
    assert set(multi.revert_all()) == {"adFailure", "paymentFailure"}
    assert active_faults(rig.store.config, catalog) == {}


def test_kubernetes_only_fault_is_refused_on_compose(rig, catalog):
    orch = rig.make(is_kubernetes=False)
    with pytest.raises(OrchestratorError, match="only works on Kubernetes"):
        orch.inject(*parse_flag_spec("failedReadinessProbe", catalog))


def test_impact_is_recorded_at_the_end_of_the_hold(rig, catalog):
    orch = rig.make()
    rec = orch.run_episode(*parse_flag_spec("paymentFailure:50%", catalog), hold_s=30)
    assert rec.status == "completed"
    assert rec.impact == {"checkout": ["error ratio 0.300 > 0.02"], "payment": ["error ratio 0.300 > 0.02"]}
    assert rec.impact_visible is True
    assert rig.labels.read_all()[-1].impact_visible is True


def test_fault_with_no_visible_impact_ends_no_effect(rig, catalog):
    class Blind:  # health never changes: the fault is invisible to the SLOs
        def check(self):
            from nightshift.chaos.health import HealthReport, ServiceHealth
            return HealthReport([ServiceHealth("checkout", 0.0, 50.0, [])])

    rig.health = Blind()
    orch = rig.make()
    rec = orch.run_episode(*parse_flag_spec("adFailure", catalog), hold_s=30)
    assert rec.status == "no_effect" and rec.reverted_at and rec.recovered_at
    assert rec.impact == {} and rec.impact_visible is False
    assert any("no visible impact" in line for line in rig.logs)


def test_a_broken_impact_check_does_not_skip_the_revert(rig, catalog):
    class Flaky:
        calls = 0

        def check(self):
            from nightshift.chaos.health import HealthReport
            Flaky.calls += 1
            if Flaky.calls == 2:  # 1 = preflight, 2 = impact check, 3 = recovery
                raise RuntimeError("prometheus down")
            return HealthReport([])

    rig.health = Flaky()
    orch = rig.make()
    rec = orch.run_episode(*parse_flag_spec("adFailure", catalog), hold_s=30)
    assert rec.reverted_at is not None and rec.impact is None
    assert rec.status == "completed"  # a failed measurement is noted, not treated as a failed episode
    assert any("impact check failed" in n for n in rec.notes)
    assert active_faults(rig.store.config, catalog) == {}


class _BlindFor:
    """Health that is blind to faults for the first `n` impact checks, then sees the root cause."""

    def __init__(self, rig, catalog, n):
        self.rig, self.catalog, self.n = rig, catalog, n

    def check(self):
        from nightshift.chaos.health import HealthReport, ServiceHealth
        active = active_faults(self.rig.store.config, self.catalog)
        if active and self.n > 0:
            self.n -= 1
            return HealthReport([])
        return HealthReport([ServiceHealth(self.catalog.get(f).root_cause_service, 0.3, 100.0, ["bad"])
                             for f in active])


def test_cycle_retries_a_no_effect_episode_and_keeps_going(rig, catalog):
    rig.health = _BlindFor(rig, catalog, n=1)
    result = rig.make().cycle(specs(catalog, ["adFailure", "paymentFailure"]), hold_s=10)
    assert result.ok and not result.stopped_early
    assert [(r.flag, r.status) for r in result.records] == [
        ("adFailure", "no_effect"), ("adFailure", "completed"), ("paymentFailure", "completed")]
    assert [r.flag for r in result.usable] == ["adFailure", "paymentFailure"]
    assert any("retrying adFailure" in line for line in rig.logs)
    assert len(rig.labels.read_all()) == 3                     # the no_effect attempt is kept in the log


def test_fault_that_never_shows_is_given_up_after_the_retries(rig, catalog):
    rig.health = _BlindFor(rig, catalog, n=10)
    result = rig.make(no_effect_retries=2).cycle(specs(catalog, ["adFailure", "paymentFailure"]), hold_s=10)
    assert result.ok                                           # safe: everything reverted and recovered
    assert [r.status for r in result.records] == ["no_effect"] * 3 + ["no_effect"] * 3
    assert result.usable == []
    assert active_faults(rig.store.config, catalog) == {}


def test_before_inject_hook_runs_after_preflight_and_rechecks(rig, catalog):
    calls = []

    def baseline(rec):
        calls.append(("baseline", rig.health.calls))
        rec.baseline_started_at = rec.started_at

    orch = rig.make()
    fault, variant = parse_flag_spec("paymentFailure:50%", catalog)
    with orch.episode(fault, variant, episode_id="w01-0001", before_inject=baseline) as rec:
        orch.hold(fault, rec, 10)
    assert rec.episode_id == "w01-0001" and rec.status == "completed"
    assert calls == [("baseline", 1)]                 # after the first preflight check
    assert rec.baseline_started_at is not None


def test_hold_polling_times_the_first_impact(rig, catalog):
    orch = rig.make(hold_poll_s=30)
    rec = orch.run_episode(*parse_flag_spec("paymentFailure:50%", catalog), hold_s=100)
    assert rec.first_impact_at is not None and "payment" in rec.first_impact
    assert rec.impact_visible is True
    assert sum(rig.clock.slept[-5:]) >= 100 or rig.clock.now >= 100
