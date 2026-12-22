"""
Fuzzy pest/disease risk engine

Public API
──────────
compute_features(df, extra_t_bases)  → enriched DataFrame
calculate_fuzzy_risk(weather_df, threat_models) → results DataFrame
"""

from __future__ import annotations

import datetime
import functools
import logging
import uuid
from typing import Any, List, Optional

import numpy as np
import pandas as pd
from fastapi import HTTPException
from sqlalchemy.orm import Session

import crud
from schemas.threat_model import ThreatModelDB
from utils.custom_schemas import context as OPENAGRI_CONTEXT
from utils.fuzzy_config import (
    FUZZY_TRANSITION_FRACTION,
    FUZZY_MIN_MU,
    RISK_THRESHOLD_CRITICAL,
    RISK_THRESHOLD_HIGH,
    RISK_THRESHOLD_MODERATE,
    STREAK_MIN_FACTOR,
    PHENOLOGY_T_BASE,
    PHENO_FUZZY_MARGIN_FRAC,
    WETNESS_HOURS_BY_RH,
    WETNESS_HOURS_BY_RAIN,
    OPEN_METEO_ARCHIVE_LAG_DAYS,
    OBSERVED_SEASON_CACHE_SIZE,
)
from utils.data import fetch_archive_hourly_for_range, fetch_forecast_hourly_for_range, open_meteo_client
from core.config import settings
from utils import iagro_pdm

logger = logging.getLogger(__name__)

_RISK_SCORE_MAP = {
    "critical": 100,
    "high":      80,
    "moderate":  40,
    "medium":    40,
    "low":       10,
}

# Genera whose behaviour is better modelled with 7-day moving averages: the fungi and bacteria, found by their genus in
# the scientific name. A model of a fungus or bacterium of another genus needs its genus here, or it is scored like an
# insect (Cercospora was missing until 14 December 2026).
_PATHOGEN_KEYWORDS = {
    "Venturia", "Plasmopora", "Plasmopara", "Uncinula", "Erysiphe",
    "Botrytis", "Monilia", "Monilinia", "Taphrina", "Erwinia",
    "Guignardia", "Phomopsis", "Colletotrichum", "Pseudomonas",
    "Pseudocercospora", "Alternaria", "Hemileia", "Phytophthora",
    "Moniliophthora", "Cercospora",
}


# ─────────────────────────────────────────────────────────────────────────────
# FEATURE ENGINEERING
# ─────────────────────────────────────────────────────────────────────────────

def _wetness_hours(rh_series: pd.Series, rain_series: pd.Series) -> pd.Series:
    rh   = rh_series.values
    rain = rain_series.values
    h_rh = np.zeros(len(rh))
    for thr, hrs in sorted(WETNESS_HOURS_BY_RH, key=lambda x: x[0]):
        h_rh = np.where(rh >= thr, hrs, h_rh)
    h_rain = np.zeros(len(rain))
    for thr, hrs in sorted(WETNESS_HOURS_BY_RAIN, key=lambda x: x[0]):
        h_rain = np.where(rain >= thr, hrs, h_rain)
    return pd.Series(np.minimum(24.0, h_rh + h_rain), index=rh_series.index)


def _gdd_season_key(date_series: pd.Series, gdd_reset_month: int) -> pd.Series:
    years  = date_series.dt.year
    months = date_series.dt.month
    if gdd_reset_month == 1:
        return years
    return np.where(months >= gdd_reset_month, years, years - 1)


def compute_features(
    df: pd.DataFrame,
    extra_t_bases: set[float] | None = None,
) -> pd.DataFrame:
    """Enrich a raw daily weather DataFrame with derived features.

    Required input columns: date, temp_max, temp_min, humidity, rainfall
    extra_t_bases: additional GDD base temperatures beyond {0, 5, 10}
    """
    gdd_reset_month = settings.GDD_RESET_MONTH

    df = df.copy().sort_values("date").reset_index(drop=True)
    df["temp_avg"] = (df["temp_max"] + df["temp_min"]) / 2.0

    for w in [3, 7, 14]:
        df[f"temp_avg_{w}d"] = df["temp_avg"].rolling(w, min_periods=1).mean()
        df[f"humidity_{w}d"] = df["humidity"].rolling(w, min_periods=1).mean()
        df[f"rainfall_{w}d"] = df["rainfall"].rolling(w, min_periods=1).sum()

    df["rain_3d"]  = df["rainfall_3d"]
    df["rain_10d"] = df["rainfall"].rolling(10, min_periods=1).sum()

    df["wetness_h"]  = _wetness_hours(df["humidity"], df["rainfall"])
    df["wetness_3d"] = df["wetness_h"].rolling(3, min_periods=1).sum()

    df["season_year"] = _gdd_season_key(pd.to_datetime(df["date"]), gdd_reset_month)

    _all_bases = sorted({0.0, 5.0, 10.0} | (extra_t_bases or set()))
    for t_base in _all_bases:
        label = f"{int(t_base)}b"
        if f"gdd_cum_{label}" not in df.columns:
            daily = np.maximum(0.0, df["temp_avg"] - t_base)
            df[f"gdd_daily_{label}"] = daily
            df[f"gdd_cum_{label}"]   = (
                df.groupby("season_year")[f"gdd_daily_{label}"].transform("cumsum")
            )

    df["gdd_daily_pheno"] = np.maximum(0.0, df["temp_avg"] - PHENOLOGY_T_BASE)
    df["gdd_cum_pheno"]   = (
        df.groupby("season_year")["gdd_daily_pheno"].transform("cumsum")
    )

    for t_base in _all_bases:
        label      = f"{int(t_base)}b"
        col        = f"gdd_daily_{label}"
        seasons_b  = df.groupby("season_year")[col].agg(count="count", total="sum")
        complete_b = seasons_b[seasons_b["count"] >= 350]
        if len(complete_b) > 0:
            ref_b = float(complete_b["total"].mean())
        else:
            last_b = seasons_b.iloc[-1]
            ref_b  = float(last_b["total"]) * (365.0 / max(int(last_b["count"]), 1))
        df[f"gdd_annual_ref_{label}"] = ref_b

    df["gdd_annual_ref"] = df["gdd_annual_ref_5b"]

    _e_sat     = 0.6108 * np.exp(17.27 * df["temp_avg"] / (df["temp_avg"] + 237.3))
    df["vpd"]  = ((1.0 - df["humidity"] / 100.0) * _e_sat).clip(lower=0.0)
    df["vpd_3d"] = df["vpd"].rolling(3, min_periods=1).mean()
    df["vpd_7d"] = df["vpd"].rolling(7, min_periods=1).mean()

    for thr in [60, 70, 80, 85, 90, 95]:
        count, streak = 0, []
        for h in df["humidity"]:
            count = count + 1 if h >= thr else 0
            streak.append(count)
        df[f"streak_hum{thr}"] = streak

    return df


# ─────────────────────────────────────────────────────────────────────────────
# FUZZY MEMBERSHIP FUNCTIONS
# ─────────────────────────────────────────────────────────────────────────────

def _trapezoid(x: float, a: float, b: float, c: float, d: float) -> float:
    if x <= a or x >= d:
        return 0.0
    if b <= x <= c:
        return 1.0
    if a < x < b:
        return (x - a) / (b - a)
    return (d - x) / (d - c)


def membership_humidity(h: float, lo: float, hi: float) -> float:
    """How far humidity h fits the range [lo, hi], from 0 to 1, with a sloped edge on each side."""
    if lo == 0.0 and hi == 100.0:
        return 1.0
    width      = max(hi - lo, 5.0)
    transition = width * FUZZY_TRANSITION_FRACTION
    return _trapezoid(h, lo - transition, lo, hi, hi + transition)


def membership_temp(t: float, lo: float, hi: float) -> float:
    """How far temperature t fits the range [lo, hi], from 0 to 1, with sloped edges of at least 1.5 °C."""
    if lo <= -900 and hi >= 900:
        return 1.0
    width      = max(hi - lo, 2.0)
    transition = max(width * FUZZY_TRANSITION_FRACTION, 1.5)
    return _trapezoid(t, lo - transition, lo, hi, hi + transition)


def membership_rainfall(r_cum_3d: float, rain_min: float) -> float:
    """How far the 3-day rain fits a rule asking for at least rain_min: full from rain_min to three times
    it, sloping to nothing at 0.4 and 6 times it.
    """
    if rain_min == 0.0:
        return 1.0
    return _trapezoid(r_cum_3d, rain_min * 0.4, rain_min, rain_min * 3, rain_min * 6)


def membership_phenology(gdd_now: float, lo: float, hi: float) -> float:
    """How far the season's degree days are inside the pest's window [lo, hi], from 0 to 1, with a margin
    of PHENO_FUZZY_MARGIN_FRAC of its width on each side.
    """
    width  = hi - lo
    margin = width * PHENO_FUZZY_MARGIN_FRAC
    if lo <= gdd_now <= hi:
        return 1.0
    if (lo - margin) < gdd_now < lo:
        return (gdd_now - (lo - margin)) / margin
    if hi < gdd_now < (hi + margin):
        return ((hi + margin) - gdd_now) / margin
    return 0.0


# ─────────────────────────────────────────────────────────────────────────────
# PER-DAY SCORING
# ─────────────────────────────────────────────────────────────────────────────

def _lethal_temperature(t_raw: float, pest_params: dict) -> Optional[dict]:
    """The day's result when its mean temperature is beyond the pest's lethal limits, else None."""
    t_lethal_max_p = pest_params.get("t_lethal_max")
    t_lethal_min_p = pest_params.get("t_lethal_min")

    if t_lethal_max_p is not None and t_raw > float(t_lethal_max_p):
        return {
            "score":      0.0,
            "risk_class": "Low",
            "detail":     f"T={t_raw:.1f}°C > t_lethal_max={t_lethal_max_p}°C",
        }
    if t_lethal_min_p is not None and t_raw < float(t_lethal_min_p):
        return {
            "score":      0.0,
            "risk_class": "Low",
            "detail":     f"T={t_raw:.1f}°C < t_lethal_min={t_lethal_min_p}°C",
        }
    return None


def _phenology_window(weather_row: pd.Series, pest_params: dict) -> tuple[float, Any, Any]:
    """(degree days of the season so far, window start, window end) for the pest's phenological gate.

    The window comes from fractions of the annual degree-day total when the pest has them and the total is known,
    else from fixed degree-day limits; (gdd, None, None) when the pest has neither.
    """
    pheno_lo = pest_params.get("pheno_lo")
    pheno_hi = pest_params.get("pheno_hi")
    frac_lo  = pest_params.get("pheno_frac_lo")
    frac_hi  = pest_params.get("pheno_frac_hi")

    _tb = pest_params.get("t_base")
    t_base_pest  = _tb if _tb is not None else PHENOLOGY_T_BASE
    gdd_col_pest = f"gdd_cum_{int(t_base_pest)}b"
    ref_col_pest = f"gdd_annual_ref_{int(t_base_pest)}b"
    gdd_now = float(weather_row.get(gdd_col_pest, weather_row.get("gdd_cum_pheno", 0)))
    gdd_ref = float(weather_row.get(ref_col_pest, weather_row.get("gdd_annual_ref", 0)))

    if frac_lo is not None and frac_hi is not None and gdd_ref > 0:
        return gdd_now, frac_lo * gdd_ref, frac_hi * gdd_ref
    if pheno_lo is not None and pheno_hi is not None:
        return gdd_now, pheno_lo, pheno_hi
    return gdd_now, None, None


def _effective_weather(weather_row: pd.Series, pest_key: str) -> tuple[Any, Any, Any, int]:
    """(temperature, humidity, rain, days in a humid streak) the rules are applied to.

    Fungi and bacteria (recognised by genus) react to the 7-day averages and a streak of days at 70% humidity
    or more; insects to the day itself and a streak at 60% or more. Rain is the 3-day total for both.
    """
    if any(kw in pest_key for kw in _PATHOGEN_KEYWORDS):
        t_eff      = weather_row.get("temp_avg_7d",  weather_row["temp_avg"])
        h_eff      = weather_row.get("humidity_7d",  weather_row["humidity"])
        r_eff      = weather_row.get("rain_3d",      weather_row["rainfall"])
        streak_col = "streak_hum70"
    else:
        t_eff      = weather_row["temp_avg"]
        h_eff      = weather_row["humidity"]
        r_eff      = weather_row.get("rain_3d", weather_row["rainfall"])
        streak_col = "streak_hum60"
    return t_eff, h_eff, r_eff, int(weather_row.get(streak_col, 0))


def _activated_rules(rules_pest: list[dict], t_eff, h_eff, r_eff) -> list[tuple]:
    """(degree of truth, risk score, risk label) of every rule the day's weather fits to more than FUZZY_MIN_MU:
    the least of its temperature, humidity and rain memberships (Mamdani AND)."""
    activated = []
    for rule in rules_pest:
        mu_t = membership_temp(t_eff,  rule["temp_lo"], rule["temp_hi"])
        mu_h = membership_humidity(h_eff, rule["hum_lo"],  rule["hum_hi"])
        mu_r = membership_rainfall(r_eff, rule["rain_min"])
        mu   = min(mu_t, mu_h, mu_r)
        if mu > FUZZY_MIN_MU:
            activated.append((mu, rule["risk_score"], rule["risk"]))
    return activated


def _after_streak(score: float, streak: int, pest_params: dict) -> float:
    """The score lowered when the humid streak is shorter than the pest needs (min_streak days)."""
    min_streak = pest_params.get("min_streak") or 1
    if streak >= min_streak:
        return score
    if min_streak >= 2:
        streak_factor = streak / max(min_streak, 1)
    else:
        streak_factor = max(STREAK_MIN_FACTOR, streak / max(min_streak, 1))
    return score * streak_factor


def _after_leaf_wetness(score: float, wh: float, pest_params: dict) -> float:
    """The score kept below Critical, or High, when the leaves were wet for fewer hours than the pest needs for
    that level (Mills-type gate)."""
    min_wh_crit  = pest_params.get("min_wetness_hours_critical")
    min_wh_high  = pest_params.get("min_wetness_hours_high")

    if (min_wh_crit is not None
            and isinstance(min_wh_crit, (int, float))
            and score >= RISK_THRESHOLD_CRITICAL
            and wh < float(min_wh_crit)):
        score = min(score, float(RISK_THRESHOLD_CRITICAL) - 0.1)

    if (min_wh_high is not None
            and isinstance(min_wh_high, (int, float))
            and score >= RISK_THRESHOLD_HIGH
            and wh < float(min_wh_high)):
        score = min(score, float(RISK_THRESHOLD_HIGH) - 0.1)
    return score


def _risk_class(score: float) -> str:
    """Critical, High, Moderate or Low, by the thresholds in fuzzy_config."""
    if score >= RISK_THRESHOLD_CRITICAL:
        return "Critical"
    if score >= RISK_THRESHOLD_HIGH:
        return "High"
    if score >= RISK_THRESHOLD_MODERATE:
        return "Moderate"
    return "Low"


def score_day(
    weather_row: pd.Series,
    rules_pest:  list[dict],
    pest_key:    str,
    pest_params: dict,
) -> dict:
    """Mamdani fuzzy inference for one (pest, day) pair.

    rules_pest: list of dicts with hum_lo/hi, temp_lo/hi, rain_min, risk_score, risk
    pest_key:   scientific_name — used for pathogen genus detection
    pest_params: bio_params dict from ThreatModel.definition
    """
    t_raw = float(weather_row["temp_avg"])
    lethal = _lethal_temperature(t_raw, pest_params)
    if lethal:
        return lethal

    # Phenological gating
    gdd_now, lo_pheno, hi_pheno = _phenology_window(weather_row, pest_params)
    if lo_pheno is not None and hi_pheno is not None:
        mu_pheno = (
            1.0 if hi_pheno >= 9000
            else membership_phenology(gdd_now, lo_pheno, hi_pheno)
        )
        if mu_pheno == 0.0:
            return {
                "score":      0.0,
                "risk_class": "Out of season",
                "detail":     f"GDD={gdd_now:.0f} outside [{lo_pheno:.0f},{hi_pheno:.0f}]",
            }
    else:
        mu_pheno = 1.0

    # Fuzzification + Mamdani AND aggregation
    t_eff, h_eff, r_eff, streak = _effective_weather(weather_row, pest_key)
    activated = _activated_rules(rules_pest, t_eff, h_eff, r_eff)
    if not activated:
        return {"score": 0.0, "risk_class": "Low", "detail": "no active rules"}

    # Weighted defuzzification, then the streak and leaf-wetness limits
    total_mu = sum(m for m, _, _ in activated)
    score    = sum(m * s for m, s, _ in activated) / total_mu
    score    = _after_streak(score, streak, pest_params)
    wh       = float(weather_row.get("wetness_h", 0))
    score    = _after_leaf_wetness(score, wh, pest_params)

    # Phenological scaling + classification
    score = min(100.0, round(score * mu_pheno, 1))
    best = max(activated, key=lambda x: x[0])
    return {
        "score":      score,
        "risk_class": _risk_class(score),
        "detail": (
            f"best_rule={best[2]} mu={best[0]:.2f} "
            f"mu_pheno={mu_pheno:.2f} streak={streak}d wh={wh:.0f}h"
        ),
    }


# ─────────────────────────────────────────────────────────────────────────────
# PUBLIC ENGINE ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

def _nf(val: Any, default: float) -> float:
    """Return float(val) or default when val is None (key absent OR explicit null)."""
    return default if val is None else float(val)


def _definition_to_rules(definition: dict) -> list[dict]:
    """Convert ThreatModel.definition fuzzy_rules to score_day format."""
    rules = []
    for r in definition.get("fuzzy_rules", []):
        raw_level  = r.get("risk_level")
        risk_label = str(raw_level).lower() if raw_level is not None else "low"
        rules.append({
            "hum_lo":     _nf(r.get("hum_lo"),    0.0),
            "hum_hi":     _nf(r.get("hum_hi"),  100.0),
            "temp_lo":    _nf(r.get("temp_lo"), -999.0),
            "temp_hi":    _nf(r.get("temp_hi"),  999.0),
            "rain_min":   _nf(r.get("rain_min"),  0.0),
            "risk":       risk_label.capitalize(),
            "risk_score": _RISK_SCORE_MAP.get(risk_label, 10),
        })
    return rules


def calculate_fuzzy_risk(
    weather_df:    pd.DataFrame,
    threat_models: list[Any],
    score_from:    Optional[datetime.date] = None,
) -> pd.DataFrame:
    """Run the fuzzy risk model for all threat models over the weather period.

    threat_models: objects with .scientific_name, .common_name, .definition
                   (.definition is a dict with 'bio_params' and 'fuzzy_rules')
    score_from:    first day to score (default: every day). Earlier days only feed
                   the degree-day totals, the annual reference and the moving
                   averages; no risk is returned for them.

    Returns DataFrame with columns:
      date, scientific_name, common_name, risk_score, risk_class, detail,
      and model_uuid, model_version (the model that gave the risk; None for models without them).
    Models whose definition names Agrobit's iAgro PDM engine are calculated by that package (utils.iagro_pdm); their
    rows also have persistent_alert, optimal_conditions and meteo_imputed (None for the other models' rows).
    """
    packaged = [tm for tm in threat_models if iagro_pdm.engine_of(getattr(tm, "definition", None))]
    own = [tm for tm in threat_models if not iagro_pdm.engine_of(getattr(tm, "definition", None))]
    if packaged:
        theirs = iagro_pdm.calculate_iagro_risk(weather_df, packaged, score_from=score_from)
        ours = calculate_fuzzy_risk(weather_df, own, score_from=score_from) if own else pd.DataFrame()
        combined = pd.concat([ours, theirs], ignore_index=True) if not ours.empty else theirs
        for column in iagro_pdm.EXTRA_COLUMNS:
            combined[column] = combined[column].astype(object).where(combined[column].notna(), None)
        return combined

    extra_t_bases = {
        float(v if (v := (tm.definition.get("bio_params") or {}).get("t_base")) is not None else 5.0)
        for tm in threat_models
    }
    enriched = compute_features(weather_df, extra_t_bases=extra_t_bases)
    if score_from is not None:
        enriched = enriched[pd.to_datetime(enriched["date"]) >= pd.Timestamp(score_from)]

    results = []
    for tm in threat_models:
        definition  = tm.definition if isinstance(tm.definition, dict) else {}
        bio_params  = definition.get("bio_params") or {}
        rules       = _definition_to_rules(definition)

        if not rules:
            continue

        model_uuid    = getattr(tm, "model_uuid", None)
        model_uuid    = str(model_uuid) if model_uuid is not None else None
        model_version = getattr(tm, "version", None)
        for _, row in enriched.iterrows():
            res = score_day(row, rules, tm.scientific_name, bio_params)
            results.append({
                "date":           row["date"],
                "scientific_name": tm.scientific_name,
                "common_name":    tm.common_name,
                "risk_score":     res["score"],
                "risk_class":     res["risk_class"],
                "detail":         res["detail"],
                "model_uuid":     model_uuid,
                "model_version":  model_version,
            })

    return pd.DataFrame(results)


# ─── endpoint helpers ────────────────────────────────────────────────────────

def _weather_rows_to_daily_df(rows) -> pd.DataFrame:
    """Aggregate DB hourly rows to one row per calendar day."""
    if not rows:
        return pd.DataFrame(columns=["date", "temp_max", "temp_min", "humidity", "rainfall"])
    records = [
        {
            "date":     r.date,
            "temp":     r.atmospheric_temperature,
            "humidity": r.atmospheric_relative_humidity,
            "rainfall": r.precipitation or 0.0,
        }
        for r in rows
        if r.atmospheric_temperature is not None
    ]
    if not records:
        return pd.DataFrame(columns=["date", "temp_max", "temp_min", "humidity", "rainfall"])
    df = pd.DataFrame(records)
    daily = df.groupby("date").agg(
        temp_max=("temp", "max"),
        temp_min=("temp", "min"),
        humidity=("humidity", "mean"),
        rainfall=("rainfall", "sum"),
    ).reset_index()
    daily["date"] = pd.to_datetime(daily["date"])
    return daily.sort_values("date").reset_index(drop=True)


def _openmeteo_to_daily_df(latitude: float, longitude: float, days_ahead: int) -> pd.DataFrame:
    """Fetch hourly forecast from OpenMeteo and aggregate to daily."""
    if days_ahead < settings.OPEN_METEO_MIN_FORECAST_DAYS:
        days_ahead = settings.OPEN_METEO_MIN_FORECAST_DAYS
    if days_ahead > settings.OPEN_METEO_MAX_FORECAST_DAYS:
        days_ahead = settings.OPEN_METEO_MAX_FORECAST_DAYS

    client = open_meteo_client(expire_after=3600, retries=3)

    try:
        responses = client.weather_api(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude":      latitude,
                "longitude":     longitude,
                "hourly":        ["temperature_2m", "relative_humidity_2m", "precipitation"],
                "forecast_days": days_ahead,
            },
        )
    except Exception as e:
        logger.warning("Open-Meteo forecast for (%s, %s) failed: %s", latitude, longitude, e)
        raise HTTPException(status_code=502, detail=f"OpenMeteo error: {e}") from e
    finally:
        client.session.close()

    hourly = responses[0].Hourly()
    dates  = pd.date_range(
        start=pd.to_datetime(hourly.Time(),    unit="s", utc=True),
        end=pd.to_datetime(hourly.TimeEnd(),   unit="s", utc=True),
        freq=pd.Timedelta(seconds=hourly.Interval()),
        inclusive="left",
    ).tz_localize(None)

    df = pd.DataFrame({
        "date":     dates.date,
        "temp":     hourly.Variables(0).ValuesAsNumpy(),
        "humidity": hourly.Variables(1).ValuesAsNumpy(),
        "rainfall": hourly.Variables(2).ValuesAsNumpy(),
    })
    daily = df.groupby("date").agg(
        temp_max=("temp", "max"),
        temp_min=("temp", "min"),
        humidity=("humidity", "mean"),
        rainfall=("rainfall", "sum"),
    ).reset_index()
    daily["date"] = pd.to_datetime(daily["date"])
    return daily.sort_values("date").reset_index(drop=True)


def _hourly_df_to_daily(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate an OpenMeteo hourly DataFrame (DB column names) to daily records."""
    if df.empty:
        return pd.DataFrame(columns=["date", "temp_max", "temp_min", "humidity", "rainfall"])
    work = pd.DataFrame({
        "date":     pd.to_datetime(df["date"]).dt.tz_localize(None).dt.date,
        "temp":     df["atmospheric_temperature"],
        "humidity": df["atmospheric_relative_humidity"],
        "rainfall": df["precipitation"].fillna(0.0),
    })
    daily = work.groupby("date").agg(
        temp_max=("temp",     "max"),
        temp_min=("temp",     "min"),
        humidity=("humidity", "mean"),
        rainfall=("rainfall", "sum"),
    ).reset_index()
    daily["date"] = pd.to_datetime(daily["date"])
    return daily.sort_values("date").reset_index(drop=True)


# Hourly variables the risk engine reads: temperature, humidity and rainfall
_RISK_HOURLY_FIELDS = ["temperature_2m", "relative_humidity_2m", "precipitation"]


def _season_start(day: datetime.date) -> datetime.date:
    """First day of the degree-day season that day falls in: 1 January, or the
    first of GDD_RESET_MONTH, as _gdd_season_key counts seasons."""
    reset_month = settings.GDD_RESET_MONTH
    year = day.year if day.month >= reset_month else day.year - 1
    return datetime.date(year, reset_month, 1)


def _observed_daily_df(
    latitude:  float,
    longitude: float,
    first_day: datetime.date,
    last_day:  datetime.date,
) -> pd.DataFrame:
    """Observed daily weather for scoring the days from first_day on.

    Runs from the start of the season before the one first_day falls in up to
    last_day. compute_features then counts the degree days of the current season
    from its first day (1 January by default), and takes the total of the
    previous, complete season as the annual reference of the phenological gate.

    Days at least OPEN_METEO_ARCHIVE_LAG_DAYS old come from the OpenMeteo archive
    in one request; later ones, which the archive may not hold yet, from the past
    days of the forecast API, so that no day is missing. Days without a
    temperature are left out. Nothing is stored.

    Results are kept in memory per location, period and current date, so asking
    again the same day (other threats, other days ahead) fetches nothing new.
    """
    season_start = _season_start(first_day)
    return _observed_daily_df_cached(
        round(float(latitude), 4),
        round(float(longitude), 4),
        season_start.replace(year=season_start.year - 1),
        last_day,
        datetime.date.today(),
    ).copy()


@functools.lru_cache(maxsize=OBSERVED_SEASON_CACHE_SIZE)
def _observed_daily_df_cached(
    latitude:   float,
    longitude:  float,
    start_date: datetime.date,
    end_date:   datetime.date,
    today:      datetime.date,
) -> pd.DataFrame:
    """Fetching behind _observed_daily_df. The result is shared through the cache: do not change it."""
    archive_end = min(end_date, today - datetime.timedelta(days=OPEN_METEO_ARCHIVE_LAG_DAYS))
    recent_start = max(start_date, archive_end + datetime.timedelta(days=1))

    parts = []
    if start_date <= archive_end:
        hourly = fetch_archive_hourly_for_range(
            latitude, longitude, start_date, archive_end,
            hourly_fields=_RISK_HOURLY_FIELDS,
            disk_cache=False,  # the range moves every day; the memory cache holds it instead
        )
        parts.append((_hourly_df_to_daily(hourly), start_date, archive_end))
    if recent_start <= end_date:
        hourly = fetch_forecast_hourly_for_range(
            latitude, longitude, recent_start, end_date,
            hourly_fields=_RISK_HOURLY_FIELDS,
        )
        parts.append((_hourly_df_to_daily(hourly), recent_start, end_date))

    # Keep each source to its own days: the archive is asked for whole local days
    # but the hours are labelled in UTC, which can spill into a neighbouring day.
    frames = [
        daily[(daily["date"] >= pd.Timestamp(lo)) & (daily["date"] <= pd.Timestamp(hi))]
        for daily, lo, hi in parts
    ]
    frames = [f for f in frames if not f.empty]
    if not frames:
        return pd.DataFrame(columns=["date", "temp_max", "temp_min", "humidity", "rainfall"])
    daily = pd.concat(frames, ignore_index=True).dropna(subset=["temp_max", "temp_min"])
    return daily.sort_values("date").reset_index(drop=True)


def _model_node(row) -> dict:
    """The JSON-LD node of the model that gave a risk: named by its model_uuid, the same on every installation."""
    model_uuid = row.get("model_uuid") if hasattr(row, "get") else None
    node = {
        "@id":   f"urn:openagri:pdm:model:{model_uuid or uuid.uuid4()}",
        "@type": ["Sensor", "FuzzyRiskModel"],
        "name":  "Fuzzy Pest & Disease Risk Model",
    }
    version = row.get("model_version") if hasattr(row, "get") else None
    if version:
        node["version"] = version
    return node


def _results_to_jsonld(results_df: pd.DataFrame, parcel, include_meta: bool = True) -> dict:
    """Convert calculate_fuzzy_risk output to OpenAGRI JSON-LD envelope."""
    graph = []
    for sci_name, grp in results_df.groupby("scientific_name"):
        common = grp["common_name"].iloc[0]
        observations = []
        for _, row in grp.iterrows():
            obs = {
                "@id":             f"urn:openagri:fuzzyRisk:obs:{uuid.uuid4()}",
                "@type":           ["Observation", "PestInfestationRisk"],
                "phenomenonTime":  str(row["date"].date()),
                "hasSimpleResult": f"{row['risk_score']:.1f}",
                "riskClass":       row["risk_class"],
            }
            if include_meta and row.get("detail"):
                obs["meta"] = row["detail"]
            observations.append(obs)

        graph.append({
            "@id":   f"urn:openagri:fuzzyRisk:col:{uuid.uuid4()}",
            "@type": ["ObservationCollection"],
            "description": f"Fuzzy risk for {sci_name} ({common})",
            "observedProperty": {
                "@id":   f"urn:openagri:fuzzyRisk:op:{uuid.uuid4()}",
                "@type": ["ObservableProperty", "PestInfection"],
                "name":  sci_name,
                "commonName": common,
            },
            "madeBySensor": _model_node(grp.iloc[0]),
            "hasFeatureOfInterest": {
                "@id":   f"urn:openagri:fuzzyRisk:foi:{uuid.uuid4()}",
                "@type": ["FeatureOfInterest", "Point"],
                "long":  str(parcel.longitude),
                "lat":   str(parcel.latitude),
            },
            "resultTime": datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
            "hasMember":  observations,
        })

    return {"@context": OPENAGRI_CONTEXT, "@graph": graph}


def _format_results(results_df: pd.DataFrame, parcel, fmt: str) -> dict | list:
    """Return raw JSON records or OpenAGRI JSON-LD envelope."""
    if fmt == "json":
        out = results_df.copy()
        out["date"] = pd.to_datetime(out["date"]).dt.strftime("%Y-%m-%d")
        return out.to_dict(orient="records")
    return _results_to_jsonld(results_df, parcel)


def _resolve_threat_models(
    db: Session, threat_model_ids: Optional[List[uuid.UUID]]
) -> List[ThreatModelDB]:
    if threat_model_ids:
        models = [crud.threat_model.get(db=db, id=tid) for tid in threat_model_ids]
        missing = [str(tid) for tm, tid in zip(models, threat_model_ids) if tm is None]
        if missing:
            raise HTTPException(status_code=404, detail=f"ThreatModels not found: {missing}")
    else:
        models = crud.threat_model.get_multi(db=db, limit=crud.CATALOGUE_LIMIT)
    return [ThreatModelDB.model_validate(tm) for tm in models]
