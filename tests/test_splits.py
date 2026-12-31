"""Frozen splits: deterministic, held-out families and faults, never reshuffled, agent-safe public view."""

from __future__ import annotations

import json

import pytest

from nightshift.bench import splits
from nightshift.eval.grade import grade, load_labels, markdown


def catalog_families(catalog):
    fam: dict[str, set[str]] = {}
    for f in catalog:
        if f.usable and f.bench_variants:
            fam.setdefault(f.mechanism, set()).add(f.flag)
    return fam


def fake_labels(catalog, per_fault=6):
    labels, i = {}, 0
    for f in sorted(catalog, key=lambda f: f.flag):
        if f.usable and f.bench_variants:
            for _ in range(per_fault):
                labels[f"w02-{i:04d}"] = {"fault": f.flag, "family": f.mechanism}
                i += 1
    return labels


def test_rule_holds_out_families_and_one_fault_per_big_family(catalog):
    labels = fake_labels(catalog)
    doc = splits.build(labels, None, catalog_families(catalog))
    assert set(doc["unseen_faults"]) == {"error_injection", "network_latency"}   # the families with >= 3 faults
    for ep, e in doc["episodes"].items():
        fam, fault = labels[ep]["family"], labels[ep]["fault"]
        if fam in splits.UNSEEN_FAMILIES:
            assert (e["split"], e["subset"]) == ("test", "unseen_family")
        elif doc["unseen_faults"].get(fam) == fault:
            assert (e["split"], e["subset"]) == ("test", "unseen_fault")
        else:
            assert e["subset"] == "seen"
    # no training episode of a held-out family or fault
    train = [labels[ep] for ep, e in doc["episodes"].items() if e["split"] == "train"]
    assert not {t["family"] for t in train} & set(splits.UNSEEN_FAMILIES)
    assert not {t["fault"] for t in train} & set(doc["unseen_faults"].values())
    c = doc["counts"]
    assert c["train"] > c["test"] > c["validation"] > 0
    assert c["test"] == c["test/seen"] + c["test/unseen_fault"] + c["test/unseen_family"]


def test_same_inputs_same_splits_and_order_does_not_matter(catalog):
    labels = fake_labels(catalog)
    a = splits.build(labels, None, catalog_families(catalog))
    b = splits.build(dict(reversed(list(labels.items()))), None, catalog_families(catalog))
    assert a == b


def test_frozen_assignments_survive_later_waves(catalog, tmp_path):
    fam = catalog_families(catalog)
    first = dict(list(fake_labels(catalog).items())[:40])
    doc1 = splits.build(first, None, fam)
    splits.write(doc1, tmp_path / "v1.json")
    more = {**first, "w03-0000": {"fault": "adFailure", "family": "error_injection"}}
    doc2 = splits.build(more, splits.load(tmp_path / "v1.json"), fam)
    assert all(doc2["episodes"][ep] == e for ep, e in doc1["episodes"].items())
    assert doc2["unseen_faults"] == doc1["unseen_faults"] and "w03-0000" in doc2["episodes"]


def test_earlier_pick_is_kept_even_if_the_rule_would_choose_another(catalog):
    fam = catalog_families(catalog)
    frozen = {"version": splits.VERSION, "unseen_faults": {"error_injection": "adFailure"}, "episodes": {}}
    doc = splits.build({"w01-0000": {"fault": "adFailure", "family": "error_injection"}}, frozen, fam)
    assert doc["unseen_faults"]["error_injection"] == "adFailure"
    assert doc["episodes"]["w01-0000"] == {"split": "test", "subset": "unseen_fault"}


def test_changed_label_under_a_frozen_split_is_an_error(catalog):
    fam = catalog_families(catalog)
    doc = splits.build({"w01-0000": {"fault": "netLoss@payment", "family": "packet_loss"}}, None, fam)
    with pytest.raises(splits.SplitError, match="frozen"):
        splits.build({"w01-0000": {"fault": "adHighCpu", "family": "cpu_saturation"}}, doc, fam)


def test_public_view_names_no_family_fault_or_subset(catalog, tmp_path):
    doc = splits.build(fake_labels(catalog), None, catalog_families(catalog))
    splits.write(doc, tmp_path / "sealed.json", tmp_path / "public.json")
    text = (tmp_path / "public.json").read_text()
    pub = json.loads(text)
    assert set(pub) == {"version", "episodes", "counts"} and set(pub["episodes"].values()) <= set(splits.SPLITS)
    for word in ("unseen", "family", "fault", "packet", "memory", "@"):
        assert word not in text


def test_grade_reports_accuracy_by_split(tmp_path):
    labels_dir = tmp_path / "labels"
    labels_dir.mkdir()
    eps = {"w01-0000": ("cart", "train", "seen"), "w01-0001": ("payment", "test", "unseen_family"),
           "w01-0002": ("ad", "test", "seen")}
    for ep, (svc, _, _) in eps.items():
        (labels_dir / f"{ep}.json").write_text(json.dumps(
            {"episode_id": ep, "root_cause_service": svc, "mechanism": "error_injection"}))
    (labels_dir / "coverage.json").write_text("{}")          # sits beside the labels; must be skipped
    sp = tmp_path / "v1.json"
    sp.write_text(json.dumps({"episodes": {ep: {"split": s, "subset": u} for ep, (_, s, u) in eps.items()}}))
    runs = [{"system": "B0", "episode": ep, "model": None, "wall_s": 1.0, "citations": [],
             "usage": {"tool_calls": 1, "llm_calls": 0, "input_tokens": 0, "output_tokens": 0},
             "verdict": {"service": "cart", "mechanism": None, "escalate": False, "ranked": ["cart"]}}
            for ep in eps]
    res = grade(runs, load_labels(labels_dir, sp))
    bs = res["systems"]["B0"]["by_split"]
    assert bs["train"]["service_acc"] == 1.0 and bs["test"]["service_acc"] == 0.0
    assert bs["test/unseen_family"]["incidents"] == 1 and "validation" not in bs
    assert "test/unseen_family" in markdown(res)
    assert grade(runs, load_labels(labels_dir))["systems"]["B0"]["by_split"] == {}


def test_release_writes_card_manifest_and_splits_without_pushing(tmp_path, catalog):
    import subprocess
    import sys
    ep = tmp_path / "out" / "episodes" / "w01-0000"
    ep.mkdir(parents=True)
    (ep / "meta.json").write_text(json.dumps({"status": "completed", "wave": 1}))
    (tmp_path / "out" / "labels").mkdir()
    (tmp_path / "out" / "labels" / "w01-0000.json").write_text(json.dumps(
        {"episode_id": "w01-0000", "flag": "netLoss@payment", "mechanism": "packet_loss", "family": "packet_loss",
         "root_cause_service": "payment"}))
    frozen = tmp_path / "frozen.json"
    proc = subprocess.run([sys.executable, "-m", "nightshift.cli", "bench", "release", "--out", str(tmp_path / "out"),
                           "--frozen", str(frozen), "--version", "v9.9"], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
    card = (tmp_path / "out" / "README.md").read_text(encoding="utf-8")
    assert card.startswith("---\npretty_name: NightShift-Bench") and "NightShift-Bench v9.9" in card
    assert "| test | 1 |" in card and "netLoss" not in card and "w01-0000" not in card
    assert json.loads((tmp_path / "out" / "splits.json").read_text())["episodes"] == {"w01-0000": "test"}
    assert json.loads(frozen.read_text())["episodes"]["w01-0000"]["subset"] == "unseen_family"


def test_a_system_scored_on_fewer_incidents_is_compared_on_the_shared_ones():
    from nightshift.eval.grade import same_incidents

    def ep(name, **ok):
        return {"episode": name, "systems": {s: {"trials_ok": int(v), "trials": 1, "mechanism_ok": v}
                                             for s, v in ok.items()}}
    results = {"systems": {"B1": {"service_mechanism_acc": None}, "B2": {"service_mechanism_acc": 0.5},
                           "S1": {"service_mechanism_acc": 1.0}},
               "episodes": [ep("a", B1=True, B2=True), ep("b", B1=False, B2=False, S1=True),
                            ep("c", B1=False, B2=True, S1=True)]}
    assert same_incidents(results) == {"incidents": 2, "systems": {
        "B1": {"service": 0.0, "both": None}, "B2": {"service": 0.5, "both": 0.5}, "S1": {"service": 1.0, "both": 1.0}}}
    results["episodes"] = results["episodes"][1:]
    assert same_incidents(results) is None                         # all systems ran the same incidents
