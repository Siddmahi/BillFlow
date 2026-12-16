"""Feed registry loader: feeds/registry.yml -> validated Contract objects. Topics: A1, A3, D6, D8.

WHY A REGISTRY
  With 50+ feeds, one notebook per feed rots. Every feed becomes a registry entry (data, not
  code); the pipeline, the control job, the generator and the tests are all driven from it.
  Onboarding a feed = one reviewed pull request that adds an entry.

FAMILIES
  Feeds that share a template (five position feeds, fifty change-tracked tables) are declared
  once with a list of members. Adding a member is one line. A member may override any template
  field (a table that is weekly instead of daily).

FAIL AT LOAD, NOT AT 3 A.M.
  validate() collects every problem and raises once. A bad registry must break CI, not production.
"""
from __future__ import annotations

import re
from functools import lru_cache
from pathlib import Path

import yaml

from billflow.contracts import FORMATS, MODES, SIZE_CLASSES, VOLUME_KINDS, Contract

REGISTRY_FILE = Path(__file__).resolve().parent / "feeds" / "registry.yml"
NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
WEEKDAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")
NESTED = ("landing", "layout", "size", "type_checks", "parquet_types", "synthetic")


class RegistryError(ValueError):
    """Raised once, listing every problem found."""


def _merge(base: dict, over: dict) -> dict:
    """Shallow merge, but nested config blocks (landing, layout, ...) merge key by key."""
    out = {**base}
    for k, v in over.items():
        out[k] = {**out.get(k, {}), **v} if k in NESTED and isinstance(v, dict) else v
    return out


def _fmt(value, ctx: dict):
    return value.format(**ctx) if isinstance(value, str) else value


def _expand(doc: dict) -> list[dict]:
    """Registry document -> flat list of raw feed dicts (singles first, then family members)."""
    defaults = doc.get("defaults", {})
    raw = [_merge(defaults, f) for f in doc.get("feeds", [])]
    for fam, spec in doc.get("families", {}).items():
        template = _merge(defaults, spec.get("template", {}))
        name_template = spec.get("name_template", fam + "_{n}")
        for m in spec.get("members", []):
            member = m if isinstance(m, dict) else {"n": m}
            ctx = {"family": fam, **member}
            feed = _merge(template, {k: v for k, v in member.items() if k != "n" and k in _FEED_KEYS})
            feed["family"] = fam
            feed["name"] = member.get("name") or name_template.format(**ctx)
            ctx["name"] = feed["name"]
            raw.append(_format_strings(feed, ctx))
    return raw


_FEED_KEYS = {
    "description", "landing", "format", "delimiter", "glob", "table", "layout", "size", "cadence",
    "completeness", "columns", "optional_columns", "amount_column", "type_checks", "parquet_types",
    "max_bad_value_rate", "allow_repeated_content", "anomaly_check", "min_history", "date_column",
    "date_grain", "version_column", "discovery", "synthetic", "version", "engine",
}


def _format_strings(feed: dict, ctx: dict) -> dict:
    out = {}
    for k, v in feed.items():
        if isinstance(v, dict):
            out[k] = {kk: _fmt(vv, ctx) for kk, vv in v.items()}
        else:
            out[k] = _fmt(v, ctx)
    return out


def _cadence_ok(c: str) -> bool:
    if c in ("business_days", "daily", "month_end"):
        return True
    return c.startswith("weekly:") and c.split(":", 1)[1] in WEEKDAYS


def _build(f: dict) -> Contract:
    landing, layout, size = f.get("landing", {}), f.get("layout", {}), f.get("size", {})
    name = f["name"]
    family = f.get("family")
    size_class = size.get("class", "small")
    return Contract(
        source=name,
        version=str(f.get("version", "1")),
        completeness_mode=f.get("completeness", "NONE"),
        fmt=f.get("format", ""),
        required_columns=tuple(f.get("columns", [])),
        cadence=f.get("cadence", ""),
        amount_column=f.get("amount_column"),
        delimiter=f.get("delimiter", ","),
        optional_columns=tuple(f.get("optional_columns", [])),
        type_checks=dict(f.get("type_checks", {})),
        parquet_types=dict(f.get("parquet_types", {})),
        max_bad_value_rate=float(f.get("max_bad_value_rate", 0.05)),
        allow_repeated_content=bool(f.get("allow_repeated_content", False)),
        family=family,
        volume=landing.get("volume", "files"),
        volume_kind=landing.get("kind", "managed"),
        path=landing.get("path") or (f"{family}/{name}" if family else name),
        glob=f.get("glob", "*"),
        table=f.get("table") or name,
        layout=layout.get("kind", "plain"),
        header_tag=str(layout.get("header_tag", "H")),
        footer_tag=str(layout.get("footer_tag", "T")),
        header_date_index=int(layout.get("header_date_index", 1)),
        footer_count_index=int(layout.get("footer_count_index", 1)),
        size_class=size_class,
        typical_mb=int(size.get("typical_mb", 1)),
        max_mb=int(size.get("max_mb", 100)),
        engine=f.get("engine") or ("spark" if size_class == "large" else "python"),
        anomaly_check=bool(f.get("anomaly_check", True)),
        min_history=int(f.get("min_history", 3)),
        date_column=f.get("date_column"),
        date_grain=f.get("date_grain", "day"),
        version_column=f.get("version_column"),
        discovery=f.get("discovery", "listing"),
        synthetic=dict(f.get("synthetic", {})),
        description=f.get("description", ""),
    )


def validate(contracts: list[Contract]) -> list[str]:
    errs: list[str] = []
    seen: set[str] = set()
    paths: dict[tuple, str] = {}
    for c in contracts:
        n = c.source
        if not NAME_RE.match(n):
            errs.append(f"{n}: name must be lower snake case")
        if n in seen:
            errs.append(f"{n}: duplicate feed name")
        seen.add(n)
        if (prior := paths.get((c.volume, c.path or n))):
            errs.append(f"{n}: landing path already used by {prior} (two feeds would read each other's files)")
        paths[(c.volume, c.path or n)] = n
        if c.fmt not in FORMATS:
            errs.append(f"{n}: format must be one of {FORMATS}")
        if c.completeness_mode not in MODES:
            errs.append(f"{n}: completeness must be one of {MODES}")
        if c.volume_kind not in VOLUME_KINDS:
            errs.append(f"{n}: landing.kind must be one of {VOLUME_KINDS}")
        if c.size_class not in SIZE_CLASSES:
            errs.append(f"{n}: size.class must be one of {SIZE_CLASSES}")
        if not _cadence_ok(c.cadence):
            errs.append(f"{n}: cadence must be business_days, daily, month_end or weekly:MON..SUN")
        if c.engine not in ("python", "spark"):
            errs.append(f"{n}: engine must be python or spark")
        if c.size_class == "large" and c.engine == "python":
            errs.append(f"{n}: a large feed cannot be inspected by the in-process python engine")
        if c.fmt in ("delimited", "json") and not c.required_columns:
            errs.append(f"{n}: columns are required for {c.fmt} feeds")
        if c.fmt == "parquet" and not c.parquet_types:
            errs.append(f"{n}: parquet feeds need parquet_types (exact expected types)")
        if c.amount_column and c.amount_column not in c.required_columns:
            errs.append(f"{n}: amount_column '{c.amount_column}' is not in columns")
        for col in c.type_checks:
            if col not in c.required_columns:
                errs.append(f"{n}: type_checks column '{col}' is not in columns")
        if c.date_column and c.date_column not in c.required_columns:
            errs.append(f"{n}: date_column '{c.date_column}' is not in columns")
        if c.date_grain not in ("day", "month"):
            errs.append(f"{n}: date_grain must be day or month")
        if c.completeness_mode == "HEADER_FOOTER" and (c.layout != "header_footer" or c.fmt != "delimited"):
            errs.append(f"{n}: HEADER_FOOTER needs format delimited and layout.kind header_footer")
        if c.layout == "header_footer" and c.completeness_mode != "HEADER_FOOTER":
            errs.append(f"{n}: layout header_footer requires completeness HEADER_FOOTER")
        if c.completeness_mode == "CT_SEQUENCE" and (c.fmt != "parquet" or not c.version_column):
            errs.append(f"{n}: CT_SEQUENCE needs format parquet and a version_column")
        if c.completeness_mode == "NONE" and c.anomaly_check and c.min_history < 2:
            errs.append(f"{n}: a feed with no evidence needs min_history >= 2 for its volume check")
    return errs


def build_contracts(doc: dict) -> dict[str, Contract]:
    contracts = []
    for raw in _expand(doc):
        if "name" not in raw:
            raise RegistryError("every feed needs a name")
        contracts.append(_build(raw))
    errs = validate(contracts)
    if errs:
        raise RegistryError("invalid feed registry:\n  " + "\n  ".join(errs))
    return {c.source: c for c in contracts}


@lru_cache(maxsize=4)
def _load(path: str) -> tuple:
    doc = yaml.safe_load(Path(path).read_text())
    return tuple(build_contracts(doc).items())


def load_registry(path: Path | str | None = None) -> dict[str, Contract]:
    return dict(_load(str(path or REGISTRY_FILE)))


def families(contracts: dict[str, Contract]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for c in contracts.values():
        if c.family:
            out.setdefault(c.family, []).append(c.source)
    return out
