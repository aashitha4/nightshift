import copy

import pytest

from nightshift.chaos.catalog import OFF_VARIANT
from nightshift.chaos.flags import (
    FlagError,
    active_faults,
    all_off,
    config_hash,
    injected_variant,
    parse_flag_spec,
    set_variant,
)


def test_catalog_matches_pinned_demo_config_exactly(catalog, demo_config):
    assert catalog.validate_against(demo_config) == []
    assert sum(f.kind == "flag" for f in catalog) == 22


def test_catalog_detects_drift(catalog, demo_config):
    drifted = copy.deepcopy(demo_config)
    drifted["flags"]["brandNewFlag"] = {"state": "ENABLED", "variants": {"off": False}, "defaultVariant": "off"}
    del drifted["flags"]["paymentFailure"]["variants"]["50%"]
    problems = catalog.validate_against(drifted)
    assert any("brandNewFlag" in p for p in problems)
    assert any("paymentFailure" in p and "50%" in p for p in problems)


def test_pristine_demo_config_has_no_active_faults(catalog, demo_config):
    assert active_faults(demo_config, catalog) == {}


def test_set_variant_default_mode_does_not_mutate_input(catalog, demo_config):
    before = copy.deepcopy(demo_config)
    new = set_variant(demo_config, catalog.get("paymentFailure"), "50%")
    assert demo_config == before
    assert new["flags"]["paymentFailure"]["defaultVariant"] == "50%"
    assert active_faults(new, catalog) == {"paymentFailure": "50%"}


def test_set_variant_rejects_unknown_variant(catalog, demo_config):
    with pytest.raises(FlagError, match="no variant"):
        set_variant(demo_config, catalog.get("paymentFailure"), "33%")  # real variants: 10/25/50/75/90/100%


def test_targeting_flag_changes_then_branch_only(catalog, demo_config):
    fault = catalog.get("productCatalogFailure")
    new = set_variant(demo_config, fault, "on")
    spec = new["flags"]["productCatalogFailure"]
    assert spec["defaultVariant"] == OFF_VARIANT          # other products stay healthy
    assert spec["targeting"]["if"][1] == "on"             # the targeted product fails
    assert spec["targeting"]["if"][2] == OFF_VARIANT
    assert injected_variant(new, fault) == "on"
    assert injected_variant(set_variant(new, fault, OFF_VARIANT), fault) == OFF_VARIANT


def test_all_off_restores_the_pristine_hash(catalog, demo_config):
    dirty = demo_config
    for spec in ["adFailure", "cartFailure:100%", "productCatalogFailure", "kafkaQueueProblems:5sec"]:
        fault, variant = parse_flag_spec(spec, catalog)
        dirty = set_variant(dirty, fault, variant)
    assert len(active_faults(dirty, catalog)) == 4
    clean = all_off(dirty, catalog)
    assert active_faults(clean, catalog) == {}
    assert config_hash(clean) == config_hash(demo_config)


def test_config_hash_ignores_key_order():
    assert config_hash({"a": 1, "b": {"c": 2, "d": 3}}) == config_hash({"b": {"d": 3, "c": 2}, "a": 1})


def test_parse_flag_spec(catalog):
    fault, variant = parse_flag_spec("paymentFailure:10%", catalog)
    assert (fault.flag, variant) == ("paymentFailure", "10%")
    fault, variant = parse_flag_spec("cartFailure", catalog)
    assert variant == "100%"  # strongest bench intensity by default
    with pytest.raises(FlagError, match="not usable"):
        parse_flag_spec("emitRawPii", catalog)
    with pytest.raises(ValueError, match="unknown fault flag"):
        parse_flag_spec("noSuchFlag", catalog)
