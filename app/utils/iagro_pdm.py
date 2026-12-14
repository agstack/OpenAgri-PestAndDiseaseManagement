"""Agrobit's iAgro Pest & Disease Fuzzy Risk Model, version 3.0, as published by Agrobit srl (in app/iagro_pdm/).

Risk models whose definition says {"engine": {"name": "iagro-pdm", ...}} are calculated by Agrobit's own engine and
rule table instead of this service's fuzzy engine: their rules belong to Agrobit's package, which is replaced as a whole
when Agrobit publishes a new version (see MODELS.md). This module loads the package once and turns its results into the
service's rows; the package's files are never changed here.
"""

from __future__ import annotations

import functools
import importlib.util
import sys
import warnings
from pathlib import Path
from typing import Iterable, Optional

import pandas as pd

ENGINE_NAME = "iagro-pdm"
VERSION = "3.0"
PACKAGE_DIR = Path(__file__).resolve().parent.parent / "iagro_pdm"
RULES_FILE = PACKAGE_DIR / "db_crops_PDM_v3.xlsx"
PEST_FILE = PACKAGE_DIR / "pest.json"

# The package's parameters with the same name and meaning as this service's bio parameters (shown, read-only).
SHARED_PARAMS = ("t_base", "t_lethal_min", "t_lethal_max", "t_optimal_min", "t_optimal_max", "pheno_lo", "pheno_hi",
                 "pheno_frac_lo", "pheno_frac_hi", "min_wetness_hours_critical", "min_wetness_hours_high")
# The package's extra outputs, per day.
EXTRA_COLUMNS = ("persistent_alert", "optimal_conditions", "meteo_imputed")


def engine_of(definition) -> Optional[dict]:
    """The package entry a stored definition points to ({"name", "version", "crop", "pest_key"}), or None."""
    engine = definition.get("engine") if isinstance(definition, dict) else None
    return engine if isinstance(engine, dict) and engine.get("name") == ENGINE_NAME else None


@functools.lru_cache(maxsize=1)
def _package():
    """(risk_model module, rules, pest parameters), loaded once.

    risk_model.py imports its settings with "from config import ...": its folder is put first on the path only while
    it loads, and the "config" module it leaves behind is taken away again, so the service's own modules are untouched.
    It also turns all Python warnings off when it loads; the warning settings are put back.
    """
    saved_filters = warnings.filters[:]
    saved_config = sys.modules.pop("config", None)
    sys.path.insert(0, str(PACKAGE_DIR))
    try:
        spec = importlib.util.spec_from_file_location("iagro_pdm_risk_model", PACKAGE_DIR / "risk_model.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        rules = module.load_rules(RULES_FILE)
        pests = module.load_pest_config(PEST_FILE)
    finally:
        sys.path.remove(str(PACKAGE_DIR))
        sys.modules.pop("config", None)
        if saved_config is not None:
            sys.modules["config"] = saved_config
        warnings.filters[:] = saved_filters
    return module, rules, pests


def entries() -> list[dict]:
    """The package's entries: crop, pest_key, scientific and common name, in the order of its rule table."""
    _, rules, _ = _package()
    seen, out = set(), []
    for rule in rules:
        key = (rule["crop"], rule["pest_key"])
        if key in seen:
            continue
        seen.add(key)
        common = rule["pest"].split(",", 1)[1].strip() if "," in rule["pest"] else rule["pest_key"]
        out.append({"crop": rule["crop"], "pest_key": rule["pest_key"], "common_name": common})
    return out


def display_definition(engine: dict) -> dict:
    """The entry's rules and shared parameters, as this service shows definitions (for reading; nothing uses them)."""
    _, rules, pests = _package()
    crop, key = engine.get("crop"), engine.get("pest_key")
    params = pests.get((crop, key), {})
    fuzzy_rules = []
    for rule in rules:
        if rule["crop"] != crop or rule["pest_key"] != key:
            continue
        shown = {"hum_lo": rule["hum_lo"], "hum_hi": rule["hum_hi"], "temp_lo": rule["temp_lo"],
                 "temp_hi": rule["temp_hi"], "rain_min": rule["rain_min"], "risk_level": str(rule["risk"]).lower()}
        if rule.get("rain_max") is not None:
            shown["rain_max"] = rule["rain_max"]
        fuzzy_rules.append(shown)
    return {
        "engine": engine,
        "bio_params": {k: params[k] for k in SHARED_PARAMS if params.get(k) is not None},
        "fuzzy_rules": fuzzy_rules,
    }


def calculate_iagro_risk(
    weather_df: pd.DataFrame,
    threat_models: Iterable,
    score_from=None,
) -> pd.DataFrame:
    """Agrobit's daily risk for the given risk models (each with an "iagro-pdm" engine in its definition).

    weather_df has one row per day: date, temp_max, temp_min, humidity, rainfall (as the service builds it). Days
    before score_from only feed the degree-day totals and windows, as in the service's own engine. Returns the
    service's columns (date, scientific_name, common_name, risk_score, risk_class, detail, model_uuid, model_version)
    and the package's persistent_alert, optimal_conditions and meteo_imputed.
    """
    module, rules, pests = _package()
    wanted: dict[tuple, list] = {}
    for tm in threat_models:
        engine = engine_of(tm.definition)
        if engine:
            wanted.setdefault((engine.get("crop"), engine.get("pest_key")), []).append(tm)
    columns = ["date", "scientific_name", "common_name", "risk_score", "risk_class", "detail", "model_uuid",
               "model_version", *EXTRA_COLUMNS]
    if not wanted:
        return pd.DataFrame(columns=columns)

    weather = weather_df[["date", "temp_max", "temp_min", "humidity", "rainfall"]].copy()
    weather["date"] = pd.to_datetime(weather["date"])
    out = []
    for crop in sorted({c for c, _ in wanted}):
        crop_rules = [r for r in rules if r["crop"] == crop and (crop, r["pest_key"]) in wanted]
        if not crop_rules:
            continue
        result = module.run_model(crop_rules, pests, weather.copy())
        key_of = {r["pest"]: r["pest_key"] for r in crop_rules}
        for _, row in result.iterrows():
            for tm in wanted.get((crop, key_of.get(row["pest"])), []):
                model_uuid = getattr(tm, "model_uuid", None)
                out.append({
                    "date": row["date"], "scientific_name": tm.scientific_name, "common_name": tm.common_name,
                    "risk_score": row["risk_score"], "risk_class": row["risk_class"], "detail": row["detail"],
                    "model_uuid": str(model_uuid) if model_uuid is not None else None,
                    "model_version": getattr(tm, "version", None),
                    **{c: bool(row[c]) for c in EXTRA_COLUMNS if c in row},
                })
    df = pd.DataFrame(out, columns=columns)
    if score_from is not None and not df.empty:
        df = df[pd.to_datetime(df["date"]) >= pd.Timestamp(score_from)]
    return df.reset_index(drop=True)
