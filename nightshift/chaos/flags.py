"""Pure functions over a flagd flag-definition document. No I/O here, so all of it is unit-tested."""

from __future__ import annotations

import copy
import hashlib
import json
from typing import Any

from .catalog import OFF_VARIANT, Catalog, Fault


class FlagError(ValueError):
    pass


def config_hash(config: dict[str, Any]) -> str:
    """Stable hash of a flag config, recorded in the ground truth before and after every change."""
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _flag(config: dict[str, Any], name: str) -> dict[str, Any]:
    try:
        return config["flags"][name]
    except KeyError:
        raise FlagError(f"flag {name!r} not found in flag config") from None


def _targeting_branch(spec: dict[str, Any], name: str) -> list[Any]:
    rule = spec.get("targeting", {}).get("if")
    if not (isinstance(rule, list) and len(rule) == 3):
        raise FlagError(f"flag {name!r}: expected targeting of the form {{'if': [cond, then, else]}}")
    return rule


def injected_variant(config: dict[str, Any], fault: Fault) -> str:
    """The variant this fault is currently set to ('off' means not injected)."""
    spec = _flag(config, fault.flag)
    if fault.mode == "targeting":
        return _targeting_branch(spec, fault.flag)[1]
    return spec.get("defaultVariant", OFF_VARIANT)


def set_variant(config: dict[str, Any], fault: Fault, variant: str) -> dict[str, Any]:
    """Return a new config with the fault set to `variant`. The input is never mutated."""
    spec = _flag(config, fault.flag)
    if variant not in spec.get("variants", {}):
        raise FlagError(f"flag {fault.flag!r} has no variant {variant!r}; choose from {sorted(spec['variants'])}")
    if spec.get("state", "ENABLED") != "ENABLED":
        raise FlagError(f"flag {fault.flag!r} is {spec.get('state')}; enable it in flagd first")
    new = copy.deepcopy(config)
    new_spec = new["flags"][fault.flag]
    if fault.mode == "targeting":
        rule = _targeting_branch(new_spec, fault.flag)
        rule[1] = variant          # the "then" branch: only matching requests get the fault
        rule[2] = OFF_VARIANT      # everyone else stays healthy
        new_spec["defaultVariant"] = OFF_VARIANT
    else:
        new_spec["defaultVariant"] = variant
    return new


def active_faults(config: dict[str, Any], catalog: Catalog) -> dict[str, str]:
    """Flags in the catalog that are currently injected, as {flag: variant}."""
    active = {}
    for fault in catalog:
        if fault.flag in config.get("flags", {}):
            variant = injected_variant(config, fault)
            if variant != OFF_VARIANT:
                active[fault.flag] = variant
    return active


def all_off(config: dict[str, Any], catalog: Catalog) -> dict[str, Any]:
    """Return a new config with every catalogued fault switched off (other settings untouched)."""
    new = copy.deepcopy(config)
    for fault in catalog:
        if fault.flag in new.get("flags", {}) and injected_variant(new, fault) != OFF_VARIANT:
            new = set_variant(new, fault, OFF_VARIANT)
    return new


def parse_flag_spec(text: str, catalog: Catalog) -> tuple[Fault, str]:
    """Parse 'flag' or 'flag:variant' (e.g. 'paymentFailure:50%') into (fault, variant)."""
    name, _, variant = text.partition(":")
    fault = catalog.get(name.strip())
    if not fault.usable:
        raise FlagError(f"flag {fault.flag!r} is not usable as a fault: {fault.notes}")
    return fault, (variant.strip() or fault.default_variant)
