"""
FUZZY PEST & DISEASE RISK MODEL  v3.0
Agrobit S.r.l.

PIPELINE
  STEP 1  load_rules()       – parse fuzzy rules from Excel
          load_pest_config() – parse biological parameters from JSON
          load_weather()     – parse and normalise weather data

  STEP 2  compute_features() – derived weather features
            GDD accumulation respecting GDD_RESET_MONTH (hemisphere-aware)
            Improved leaf wetness estimation (RH + rainfall combined)
            Streak counters for multiple humidity thresholds
            Multi-window moving averages and rainfall cumulates

  STEP 3  Membership functions
            _trapezoid()             – core trapezoidal μ function
            membership_humidity()
            membership_temp()
            membership_rainfall()
            membership_phenology()   – NEW: fuzzy phenological window
                                       accounts for year-to-year variability

  STEP 4  score_day()  – per-day, per-pest Mamdani fuzzy inference
            1. Fuzzy phenological gating (replaces binary in/out)
            2. Weather input selection (fungi: 7d MA; insects: daily)
            3. Fuzzification of T, RH, rain for every rule
            4. Mamdani AND aggregation (min)
            5. Weighted defuzzification
            6. Leaf-wetness hours gate (Mills-type)
            7. Phenological multiplier applied

  STEP 5  run_model() – iterate over all (day × crop × pest) combinations
"""

import json
import re
import warnings
from collections import defaultdict
from pathlib import Path

import math
import numpy as np
import pandas as pd

from config import (
    FUZZY_TRANSITION_FRACTION,
    FUZZY_SPAN_CAP,
    FUZZY_MIN_MU,
    RISK_THRESHOLD_HIGH,
    RISK_THRESHOLD_MODERATE,
    PHENOLOGY_T_BASE,
    PEST_T_BASES,
    GDD_RESET_MONTH,
    PHENO_FUZZY_MARGIN_FRAC,
    WEATHER_COLUMNS,
    DATE_FORMAT,
    WETNESS_HOURS_BY_RH,
    WETNESS_HOURS_BY_RAIN,
    VPD_LOW_THRESHOLD,
    VPD_HIGH_THRESHOLD,
    VPD_BOOST_FACTOR,
    VPD_PENALTY_FACTOR,
    T_LETHAL_TRANSITION,
    # Structural fixes, update 2026-12 (each one can be switched off in config.py)
    FIX_RESIDUAL_RULE,
    RESIDUAL_RULE_SCORE,
    GENERATION_MODEL,
    GENERATION_MIN_DD_7D,
    PERSISTENT_ALERT_DAYS,
    PERSISTENT_ALERT_MIN_HIGH,
    GDD_METHOD,
    GENERATION_THRESHOLDS,
    GENERATION_HIGH,
    GENERATION_MODERATE,
    GENERATION_SCORES,
    FIX_RAIN_SATURATING,
    FIX_RAIN_PARSER,
    RAIN_UPPER_RAMP,
    FIX_PHENO_MARGIN_CLAMP,
    FIX_MISSING_DATA,
    # Fuzzy inference revision, update 2026-12 (see 09_logica-fuzzy_variazioni.md)
    FUZZY_AGGREGATION,
    FUZZY_DEFUZZ,
    PHENO_MARGIN_BOUNDARY_FRAC,
    PHENO_MARGIN_MIN_GDD,
    MAMDANI_OUTPUT_HALFWIDTH,
    FUZZY_MIN_TRANSITION_T,
    FUZZY_MIN_TRANSITION_RH,
    PHENO_MARGIN_MAX_GDD,
)
import sys

warnings.filterwarnings("ignore")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 1 — DATA LOADING
# ─────────────────────────────────────────────────────────────────────────────

_MAMDANI_Z = np.arange(-60.0, 170.5, 0.5)   # output universe for the optional centroid defuzzification
_RISK_SCORE_MAP = {
    "High":     100,
    "Moderate":  50,
    "Medium":    50,
    "Low":       10,
}

# Pathogen genera whose behaviour is better modelled with 7-day moving averages
# (slow environmental response typical of fungi and bacteria)
_PATHOGEN_KEYWORDS = {
    "Venturia", "Plasmopora", "Plasmopara", "Uncinula", "Erysiphe",
    "Botrytis", "Monilia", "Monilinia", "Taphrina",
    "Guignardia", "Phomopsis", "Colletotrichum", "Pseudomonas",
    "Pseudocercospora", "Alternaria", "Hemileia", "Phytophthora",
    "Moniliophthora",
    # Update 2026-12 (Kiwi, Pomegranate): new pathogen genera
    "Sclerotinia", "Coniella", "Xanthomonas",
    # Update 2026-12 (logic review): mango powdery mildew (Oidium mangiferae) was not matched by any keyword
    # and was scored as an insect, unlike grapevine powdery mildew (Uncinula).
    "Oidium",
    # NOTE: "Erwinia" intentionally excluded — fire blight is episodic (1-3 day
    # events driven by daily T spikes), not a sustained-wetness pathogen.
    # Using daily temperature (not 7-day MA) captures infection windows correctly.
}


def _parse_humidity(raw: str) -> tuple[float, float]:
    """Parse a humidity string to a numeric (lo, hi) range."""
    h = str(raw).strip().replace('%', '').replace(' ', '')
    if not h or h.lower() == 'whatever':
        return (0.0, 100.0)
    if h.startswith('>='):
        return (float(h[2:]), 100.0)
    if h.startswith('>'):
        return (float(h[1:]), 100.0)
    if h.startswith('<='):
        return (0.0, float(h[2:]))
    if h.startswith('<'):
        return (0.0, float(h[1:]))
    if '-' in h:
        parts = h.split('-')
        if len(parts) == 2:
            try:
                return (float(parts[0]), float(parts[1]))
            except ValueError:
                pass
    try:
        v = float(h)
        return (v, v)
    except ValueError:
        return (0.0, 100.0)


def _parse_temp(raw: str) -> tuple[float, float]:
    """
    Parse a temperature string to a numeric (lo, hi) range.

    Handles all formats found in the PDM database:
      Double-bound: "20<=T<=25", "25<T<=30", "5<=T<20", "10<T<30"
      Single lower: "T>=10", "T>30", ">30"
      Single upper: "T<=30", "T<5",  "<5"
      Whatever:     "whatever", empty
    """
    raw_clean = str(raw).strip().replace(' ', '')
    if not raw_clean or raw_clean.lower() == 'whatever':
        return (-999.0, 999.0)

    t = raw_clean.upper()

    # ── Case 1: explicit double-bound WITH T in the middle ────────────────
    # Patterns: "LO<=T<=HI", "LO<T<=HI", "LO<=T<HI", "LO<T<HI"
    m = re.match(
        r'^([-\d.]+)\s*[<>]=?\s*T\s*[<>]=?\s*([-\d.]+)$',
        t, re.IGNORECASE
    )
    if m:
        return (float(m.group(1)), float(m.group(2)))

    # ── Case 2: T removed — try single-bound and exact forms ─────────────
    t2 = t.replace('T', '').strip()

    if t2.startswith('>='):
        return (float(t2[2:]), 999.0)
    if t2.startswith('>'):
        return (float(t2[1:]), 999.0)
    if t2.startswith('<='):
        return (-999.0, float(t2[2:]))
    if t2.startswith('<'):
        return (-999.0, float(t2[1:]))

    # ── Case 3: exact numeric value ──────────────────────────────────────
    try:
        v = float(t2)
        return (v, v)
    except ValueError:
        return (-999.0, 999.0)


def _parse_rainfall(raw: str) -> float:
    """Parse a rainfall threshold string to a minimum mm value."""
    r = str(raw).strip().lower()
    if not r or r == 'whatever' or r == 'nan':
        return 0.0
    r = r.replace('mm', '').replace('<', '').replace('>', '').replace('=', '').strip()
    try:
        return max(0.0, float(r))
    except ValueError:
        return 0.0


def _parse_rainfall_range(raw: str) -> tuple[float, float | None, bool]:
    """
    FIX C4 (update 2026-12) -- parse a rainfall cell as written.

      "5 mm", ">5 mm", ">=5 mm"  -> (5.0, None)   minimum rainfall
      "<5 mm", "<=5 mm"          -> (0.0, 5.0)    maximum rainfall
      "5-15 mm"                  -> (5.0, 15.0)   range
      "whatever", "", "0 mm"     -> (0.0, None)   no condition

    Returns (rain_min, rain_max, understood).  Before the fix "<5 mm" was read
    as a MINIMUM of 5 mm and ranges were read as "no condition".
    """
    r = str(raw).strip().lower().replace(',', '.')
    if not r or r in ('whatever', 'nan', 'none'):
        return (0.0, None, True)
    r = r.replace('mm', '').replace('≤', '<=').replace('≥', '>=').replace('–', '-').strip()
    num = r'(\d+(?:\.\d+)?)'
    m = re.match(rf'^{num}\s*-\s*{num}$', r)
    if m:
        a, b = float(m.group(1)), float(m.group(2))
        return (min(a, b), max(a, b), True)
    m = re.match(rf'^<\s*=?\s*{num}$', r)
    if m:
        return (0.0, float(m.group(1)), True)
    m = re.match(rf'^(?:>\s*=?\s*)?{num}$', r)
    if m:
        return (float(m.group(1)), None, True)
    return (0.0, None, False)


def load_rules(xlsx_path: Path) -> list[dict]:
    """
    Load the fuzzy rules Excel file.

    Returns a list of dicts with keys:
      crop, pest, pest_key, hum_lo, hum_hi, temp_lo, temp_hi,
      rain_min, risk, risk_score

    Crop aliases normalise legacy names in the Excel file so that
    pest.json, the PDF report, and the output CSV all use the same label.
    """
    # Normalise legacy Excel crop names to the canonical names used in
    # pest.json and the report (add entries here if other aliases exist).
    CROP_ALIASES: dict[str, str] = {
        # 'Vineyard' → 'Grape' alias removed: pest.json now uses 'Vineyard'
        # as the canonical key, matching the Excel crop label directly.
    }

    df = pd.read_excel(xlsx_path)
    # Accept any column order; map by position
    df.columns = ['crop', 'pest', 'humidity', 'temp', 'rainfall', 'risk', 'type']

    rules = []
    for _, row in df.iterrows():
        if pd.isna(row['crop']):
            continue

        risk_str  = str(row['risk']).strip()
        if risk_str not in _RISK_SCORE_MAP:
            continue   # skip header rows or unrecognised values
        pest_str  = str(row['pest']).strip()
        # Base pest_key: scientific name before first comma.
        # e.g. "Taphrina deformans, Peach leaf curl (fruits)" → "Taphrina deformans"
        pest_key  = pest_str.split(',')[0].strip()
        # If the full pest name ends with a parenthetical variant like "(fruits)" or
        # "(shoots)", append it to pest_key so it matches the pest.json key exactly.
        # e.g. pest_key becomes "Taphrina deformans (fruits)" to match pest.json.
        _variant_match = re.search(r'(\([^)]+\))\s*$', pest_str)
        if _variant_match:
            _variant = _variant_match.group(1)
            # Only append if not already present in pest_key (avoid duplicates)
            if _variant not in pest_key:
                pest_key = f'{pest_key} {_variant}'
        crop_raw  = str(row['crop']).strip()
        crop_name = CROP_ALIASES.get(crop_raw, crop_raw)  # apply alias

        hum_lo, hum_hi   = _parse_humidity(str(row['humidity']))
        temp_lo, temp_hi = _parse_temp(str(row['temp']))
        if FIX_RAIN_PARSER:
            rain_min, rain_max, _ok = _parse_rainfall_range(str(row['rainfall']))
            if not _ok:
                print(f"[PDM] WARNING rainfall cell not understood, read as 'no condition': "
                      f"{crop_name} | {pest_str} | {row['rainfall']!r}", file=sys.stderr)
        else:
            rain_min, rain_max = _parse_rainfall(str(row['rainfall'])), None

        rules.append({
            'crop':       crop_name,
            'pest':       pest_str,
            'pest_key':   pest_key,
            'hum_lo':     hum_lo,
            'hum_hi':     hum_hi,
            'temp_lo':    temp_lo,
            'temp_hi':    temp_hi,
            'rain_min':   rain_min,
            'rain_max':   rain_max,
            'risk':       risk_str,
            'risk_score': _RISK_SCORE_MAP.get(risk_str, 10),
        })

    return rules


def _window(params: dict):
    """Phenological window in the units of the active GDD method (update 2026-12)."""
    if GDD_METHOD == "sine" and params.get('phenology_window_gdd_sine'):
        return params['phenology_window_gdd_sine']
    return params.get('phenology_window_gdd', [None, None])


def load_pest_config(json_path: Path) -> dict:
    """
    Load biological parameters per (crop, pest_key) from JSON.

    Returns a dict keyed by (crop, pest_key) with fields:
      t_base, pheno_lo, pheno_hi, pheno_frac_lo, pheno_frac_hi,
      t_optimal_min, t_optimal_max (optional)
    """
    with open(json_path, encoding='utf-8') as f:
        raw = json.load(f)

    config = {}
    for crop, pests in raw.items():
        if not isinstance(pests, dict):
            continue   # skip _metadata or other non-pest keys
        for pest_key, params in pests.items():
            if not isinstance(params, dict):
                continue
            # t_lethal_max: support both field names (t_lethal_max and the
            # older t_lethal_infection_max used for Taphrina).
            t_lethal_max = (
                params.get('t_lethal_max')
                or params.get('t_lethal_infection_max')
            )
            # pheno_t_base: optional override for the GDD base used ONLY for
            # phenological gating. Decouples the pathogen activity threshold
            # (t_base, e.g. 18°C for Erwinia) from the HOST phenology GDD
            # (pheno_t_base=5°C tracks pear flowering in March-April, not
            # heat accumulation above 18°C which peaks in summer).
            pheno_t_base = params.get('pheno_t_base', params.get('t_base', 10.0))
            # rain_window_days: 1 = use daily rainfall, 3 = use rain_3d (default).
            # Set to 1 for pathogens where the infection rule refers to a 24-h
            # rain event (e.g. Plasmopora viticola Goidanich rule: >=10 mm/24h).
            rain_window_days = int(params.get('rain_window_days', 3))

            config[(crop, pest_key)] = {
                't_base':             params.get('t_base', 10.0),
                'pheno_t_base':       pheno_t_base,
                'rain_window_days':   rain_window_days,
                # Improvement 1: configurable RH averaging window (days).
                # Default 3 for most pathogens; set to 7 in pest.json for
                # slow-response tropical fungi (Black Sigatoka, coffee rust).
                'humidity_window_days': int(params.get('humidity_window_days', 3)),
                # Improvement 2: bypass rain membership when biology doesn't
                # require rainfall (e.g. Botrytis, Phomopsis, Monilia).
                'ignore_rain_rule':   bool(params.get('ignore_rain_rule', False)),
                'pheno_lo':           _window(params)[0],
                'pheno_hi':        _window(params)[1],
                'pheno_frac_lo':   params.get('pheno_fraction', [None, None])[0],
                'pheno_frac_hi':   params.get('pheno_fraction', [None, None])[1],
                # Update 2026-12 (critical point D1): optional ABSOLUTE width, in GDD, of the
                # soft margin of the phenological window.  When absent the margin stays
                # PHENO_FUZZY_MARGIN_FRAC x window width, as before.
                'pheno_margin_gdd': (params.get('pheno_margin_gdd_sine', params.get('pheno_margin_gdd', None)) if GDD_METHOD == 'sine' else params.get('pheno_margin_gdd', None)),
                'generation_model': params.get('generation_model', None),   # update 2026-12: insect generation model
                't_optimal_min':   params.get('t_optimal_min', None),
                't_optimal_max':   params.get('t_optimal_max', None),
                # Lethal temperature bounds
                't_lethal_min':    params.get('t_lethal_min', None),
                't_lethal_max':    t_lethal_max,
                # Mills-type wetness-hours gate
                'min_wetness_hours_critical': params.get('min_wetness_hours_critical', None),
                'min_wetness_hours_high':     params.get('min_wetness_hours_high', None),
            }
    return config


def _detect_date_format(series: pd.Series) -> str:
    """Auto-detect date format from sample values."""
    sample = str(series.dropna().iloc[0])
    if re.match(r'^\d{4}-\d{2}-\d{2}', sample):
        return '%Y-%m-%d'
    if re.match(r'^\d{2}-\d{2}-\d{4}', sample):
        return '%d-%m-%Y'
    if re.match(r'^\d{2}/\d{2}/\d{4}', sample):
        return '%d/%m/%Y'
    if re.match(r'^\d{4}/\d{2}/\d{2}', sample):
        return '%Y/%m/%d'
    return '%Y-%m-%d'


def load_weather(excel_path: Path) -> pd.DataFrame:
    """
    Load daily weather data, normalise column names, handle missing values.

    Accepts .xlsx and .xls; auto-detects date format when DATE_FORMAT='auto'.
    """
    path = Path(excel_path)
    if path.suffix.lower() == '.xls':
        df = pd.read_excel(path, engine='xlrd')
    else:
        df = pd.read_excel(path)

    col_map = {v: k for k, v in WEATHER_COLUMNS.items()}
    df = df.rename(columns=col_map)

    # Required columns check
    for col in ['date', 'temp_max', 'temp_min', 'humidity', 'rainfall']:
        if col not in df.columns:
            raise ValueError(
                f"Missing column '{col}' in weather file. "
                f"Available: {list(df.columns)}"
            )

    # Date parsing
    fmt = DATE_FORMAT if DATE_FORMAT != 'auto' else _detect_date_format(df['date'])
    df['date'] = pd.to_datetime(df['date'], format=fmt, dayfirst=True, errors='coerce')
    df = df.dropna(subset=['date']).sort_values('date').reset_index(drop=True)

    if FIX_MISSING_DATA:
        # FIX B2 (update 2026-12): leave gaps as NaN here; compute_features()
        # interpolates them and flags the days (column meteo_imputed).
        for col in ['temp_max', 'temp_min', 'humidity', 'rainfall']:
            df[col] = pd.to_numeric(df[col], errors='coerce')
        df['rainfall'] = df['rainfall'].clip(lower=0)
        return df[['date', 'temp_max', 'temp_min', 'humidity', 'rainfall']].copy()

    # Interpolate temperature; forward-fill humidity and rainfall
    for col in ['temp_max', 'temp_min']:
        df[col] = pd.to_numeric(df[col], errors='coerce').interpolate('linear')
    df['humidity'] = (
        pd.to_numeric(df['humidity'], errors='coerce').ffill().fillna(70.0)
    )
    df['rainfall'] = (
        pd.to_numeric(df['rainfall'], errors='coerce').fillna(0.0).clip(lower=0)
    )

    return df[['date', 'temp_max', 'temp_min', 'humidity', 'rainfall']].copy()


# ─────────────────────────────────────────────────────────────────────────────
# STEP 2 — FEATURE ENGINEERING
# ─────────────────────────────────────────────────────────────────────────────

def _wetness_hours(rh_series: pd.Series, rain_series: pd.Series) -> pd.Series:
    """
    Estimate daily leaf-wetness hours from relative humidity and rainfall.

    Combines two independent contributions:
      1. RH-based hours (principle: Sentelhas et al. 2008; daily table: PDM assumption)
      2. Rain-based additional hours (additive)
    Capped at 24 h/day.
    """
    rh   = rh_series.values
    rain = rain_series.values
    h_rh = np.zeros(len(rh))
    for thr, hrs in sorted(WETNESS_HOURS_BY_RH, key=lambda x: x[0]):
        h_rh = np.where(rh >= thr, hrs, h_rh)

    h_rain = np.zeros(len(rain))
    for thr, hrs in sorted(WETNESS_HOURS_BY_RAIN, key=lambda x: x[0]):
        h_rain = np.where(rain >= thr, hrs, h_rain)

    return pd.Series(np.minimum(24.0, h_rh + h_rain), index=rh_series.index)


def _gdd_season_key(date_series: pd.Series) -> pd.Series:
    """
    Compute the 'season year' label for each date, respecting GDD_RESET_MONTH.

    Northern Hemisphere (reset month=1): season_year = calendar year
    Southern Hemisphere (reset month=7):
      dates in Jul-Dec → season_year = calendar year
      dates in Jan-Jun → season_year = calendar year - 1
    This ensures cumulative GDD resets on the first day of GDD_RESET_MONTH.
    """
    years  = date_series.dt.year
    months = date_series.dt.month
    if GDD_RESET_MONTH == 1:
        return years
    # For any other reset month: seasons span two calendar years
    return np.where(months >= GDD_RESET_MONTH, years, years - 1)


def compute_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Add derived weather features to the daily weather DataFrame.

    New columns
    ───────────────────────────────────────────────────────────────────────
    temp_avg            (Tmax + Tmin) / 2

    temp_avg_{N}d       rolling mean temperature (N = 3, 7, 14 days)
    humidity_{N}d       rolling mean humidity
    rainfall_{N}d       rolling sum rainfall

    rain_3d / rain_10d  3- and 10-day cumulative rainfall

    wetness_h           estimated leaf-wetness hours per day (RH + rain)
    wetness_3d          3-day rolling sum of wetness_h

    gdd_daily_{tag}     daily GDD for bases 0°C, 5°C, 10°C, phenology
    gdd_cum_{tag}       cumulative GDD from start of season
                        (respects GDD_RESET_MONTH for SH compatibility)
    gdd_annual_ref      estimated full-season GDD5 (for pheno_fraction)
    ───────────────────────────────────────────────────────────────────────
    """
    df = df.copy().sort_values('date').reset_index(drop=True)
    # Coerce numeric columns — prevents object-dtype errors when API returns empty data
    if FIX_MISSING_DATA:
        # FIX B2 (update 2026-12): a missing value is no longer turned into 0
        # (0% RH, 0 C).  Temperature and humidity gaps are interpolated in time,
        # missing rainfall is read as 0 mm; every affected day is flagged in
        # the column meteo_imputed and reported on stderr.
        _cols = ('temp_max', 'temp_min', 'humidity', 'rainfall')
        for _col in _cols:
            df[_col] = pd.to_numeric(df[_col], errors='coerce')
        _missing = df[list(_cols)].isna()
        for _col in ('temp_max', 'temp_min', 'humidity'):
            if df[_col].notna().sum() == 0:
                raise ValueError(f"Weather data: column '{_col}' has no valid values; the model cannot run.")
            df[_col] = df[_col].interpolate('linear', limit_direction='both')
        df['rainfall'] = df['rainfall'].fillna(0.0)
        df['meteo_imputed'] = _missing.any(axis=1)
        _n = int(df['meteo_imputed'].sum())
        if _n:
            _by = ', '.join(f"{c}={int(_missing[c].sum())}" for c in _cols if _missing[c].any())
            print(f"[PDM] WARNING {_n} day(s) with missing weather values were filled in ({_by}); "
                  f"see column meteo_imputed.", file=sys.stderr)
    else:
        for _col in ('temp_max', 'temp_min', 'humidity', 'rainfall'):
            df[_col] = pd.to_numeric(df[_col], errors='coerce').fillna(0.0)
    df['temp_avg'] = (df['temp_max'] + df['temp_min']) / 2.0

    # ── Rolling averages and cumulates ──────────────────────────────────
    for w in [3, 7, 14]:
        df[f'temp_avg_{w}d'] = df['temp_avg'].rolling(w, min_periods=1).mean()
        df[f'humidity_{w}d'] = df['humidity'].rolling(w, min_periods=1).mean()
        df[f'rainfall_{w}d'] = df['rainfall'].rolling(w, min_periods=1).sum()

    df['rain_3d']  = df['rainfall_3d']
    df['rain_10d'] = df['rainfall'].rolling(10, min_periods=1).sum()

    # ── Leaf wetness ─────────────────────────────────────────────────────
    df['wetness_h']  = _wetness_hours(df['humidity'], df['rainfall'])
    df['wetness_3d'] = df['wetness_h'].rolling(3, min_periods=1).sum()

    # ── Season key (hemisphere-aware) ────────────────────────────────────
    df['season_year'] = _gdd_season_key(pd.to_datetime(df['date']))

    # ── GDD accumulation — standard bases + all pest-specific bases ───────
    # Compute GDD for every unique t_base used by pests (from PEST_T_BASES).
    # Columns: gdd_daily_{X}b  and  gdd_cum_{X}b  where X = int(t_base).
    # This allows score_day() to use each pest's own thermal threshold for
    # phenological window gating (improvement 3.1.2).
    _all_bases = sorted(PEST_T_BASES | {0.0, 5.0, 10.0})
    for t_base in _all_bases:
        label = f'{int(t_base)}b'
        if f'gdd_cum_{label}' not in df.columns:
            daily = _gdd_daily(df, t_base)
            df[f'gdd_daily_{label}'] = daily
            df[f'gdd_cum_{label}']   = df.groupby('season_year')[f'gdd_daily_{label}'].transform('cumsum')

    # Phenological proxy GDD (kept for backward-compatibility)
    t_p = PHENOLOGY_T_BASE
    df['gdd_daily_pheno'] = _gdd_daily(df, t_p)
    df['gdd_cum_pheno']   = df.groupby('season_year')['gdd_daily_pheno'].transform('cumsum')

    # Update 2026-12 (insect generation model): degree-days with the single-sine method and a
    # horizontal cut-off at the upper threshold, cumulated from 1 January of the calendar year.
    _yr = pd.to_datetime(df['date']).dt.year
    for _lo, _hi in GENERATION_THRESHOLDS:
        _c = f'gdd_sine_{_lo}_{_hi}'
        _d = pd.Series([_dd_sine(a, b, _lo, _hi) for a, b in zip(df['temp_min'], df['temp_max'])], index=df.index)
        df[_c] = _d.groupby(_yr).cumsum()
        df[_c + '_7d'] = _d.rolling(7, min_periods=1).sum()   # development of the last 7 days
        # Update 2026-12: the same sum with the simple average method (daily mean minus the lower threshold, no upper
        # cut-off), for generation models whose source used it (generation_model['dd_method'] = 'mean').
        _m = ((df['temp_min'] + df['temp_max']) / 2.0 - _lo).clip(lower=0.0)
        df[f'gdd_mean_{_lo}'] = _m.groupby(_yr).cumsum()
        df[f'gdd_mean_{_lo}_7d'] = _m.rolling(7, min_periods=1).sum()

    # ── Per-base annual GDD reference (for pheno_fraction normalisation) ──
    # gdd_annual_ref_{X}b: mean annual cumulative GDD for each t_base.
    # Used in score_day() to convert pheno_frac → absolute GDD for the pest's
    # own thermal model, making the phenological window climate-independent.
    for t_base in _all_bases:
        label  = f'{int(t_base)}b'
        col    = f'gdd_daily_{label}'
        seasons_b = df.groupby('season_year')[col].agg(count='count', total='sum')
        complete_b = seasons_b[seasons_b['count'] >= 350]
        if len(complete_b) > 0:
            ref_b = float(complete_b['total'].mean())
        else:
            last_b = seasons_b.iloc[-1]
            ref_b = float(last_b['total']) * (365.0 / max(int(last_b['count']), 1))
        df[f'gdd_annual_ref_{label}'] = ref_b

    # Backward-compatible global annual ref (uses 5b base)
    df['gdd_annual_ref'] = df['gdd_annual_ref_5b']

    # ── Vapour Pressure Deficit (Tetens formula, kPa) ─────────────────────
    # VPD = (1 − RH/100) × e_sat ;  e_sat = 0.6108 × exp(17.27T/(T+237.3))
    # VPD < 0.43 kPa → optimal fungal pathogen conditions (Grossiord et al.
    # 2020 New Phytol.; Novick et al. 2024 Plant Cell Environ.)
    _e_sat = 0.6108 * np.exp(17.27 * df['temp_avg'] / (df['temp_avg'] + 237.3))
    df['vpd']    = ((1.0 - df['humidity'] / 100.0) * _e_sat).clip(lower=0.0)
    df['vpd_3d'] = df['vpd'].rolling(3, min_periods=1).mean()
    df['vpd_7d'] = df['vpd'].rolling(7, min_periods=1).mean()

    return df


# ─────────────────────────────────────────────────────────────────────────────
# STEP 3 — FUZZY MEMBERSHIP FUNCTIONS
# ─────────────────────────────────────────────────────────────────────────────

def _trapezoid(x: float, a: float, b: float, c: float, d: float) -> float:
    """
    Trapezoidal membership function.

      μ = 0    for x <= a or x >= d
      μ = 1    for b <= x <= c
      μ = linear ramp on [a,b] and [c,d]
    """
    if x <= a or x >= d:
        return 0.0
    if b <= x <= c:
        return 1.0
    if a < x < b:
        return (x - a) / (b - a)
    return (d - x) / (d - c)


def _dd_above(tmin: float, tmax: float, thr: float) -> float:
    """Degree-days above one threshold, single-sine method (no upper limit)."""
    if tmax <= thr:
        return 0.0
    m = (tmax + tmin) / 2.0
    if tmin >= thr:
        return m - thr
    a = (tmax - tmin) / 2.0
    th = math.asin((thr - m) / a)
    return ((m - thr) * (math.pi / 2.0 - th) + a * math.cos(th)) / math.pi


def _gdd_daily(df, t_base: float):
    """Daily degree-days above t_base.  GDD_METHOD "mean" = max(0, daily mean - base) (original);
    "sine" = single-sine method on daily minimum and maximum (update 2026-12): it also counts the
    warm hours of the days whose mean is below the base, so it does not depend on the daily range."""
    if GDD_METHOD == "sine":
        return pd.Series([_dd_above(a, b, t_base) for a, b in zip(df['temp_min'], df['temp_max'])], index=df.index)
    return np.maximum(0.0, df['temp_avg'] - t_base)


def _dd_sine(tmin: float, tmax: float, lower: float, upper: float) -> float:
    """Single sine with horizontal cut-off: above the upper threshold development goes on at its maximum rate."""
    return _dd_above(tmin, tmax, lower) - _dd_above(tmin, tmax, upper)


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def score_generation(weather_row, gen: dict):
    """
    Insect generation model (update 2026-12, see README.md, 'Insect generation model').

    The share of larvae born in each generation is a normal curve on the degree-days cumulated
    from 1 January.  High = start of larval emergence of a generation (GENERATION_HIGH, 5-25%);
    Moderate = emergence going on (GENERATION_MODERATE, 25-95%); Low = between generations;
    Out of season = before the first flight.  After the last calibrated generation the function
    returns None and the caller falls back to the weather rules.
    """
    lo, hi = gen['thresholds']
    _col = f'gdd_mean_{lo}' if gen.get('dd_method') == 'mean' else f'gdd_sine_{lo}_{hi}'   # update 2026-12: method of the source
    dd = weather_row.get(_col)
    if dd is None or pd.isna(dd):
        return None
    dd = float(dd)
    ff = gen.get('first_flight')
    if ff and _norm_cdf((dd - ff['centre']) / ff['spread']) < GENERATION_HIGH[0]:
        return {'score': GENERATION_SCORES['Out of season'], 'risk_class': 'Out of season',
                'detail': f'generation model: before the first flight (DD={dd:.0f})'}
    # Guard (update 2026-12): with almost no development in the last 7 days no new larvae are born, so a
    # generation that stalls in late autumn does not keep the alert on for weeks.
    _d7 = weather_row.get(_col + '_7d')
    _stalled = _d7 is not None and not pd.isna(_d7) and float(_d7) < GENERATION_MIN_DD_7D
    best = None
    for c in gen['larvae']:
        f = _norm_cdf((dd - c['centre']) / c['spread'])
        if _stalled and GENERATION_HIGH[0] <= f < GENERATION_MODERATE[1]:
            return {'score': GENERATION_SCORES['Low'], 'risk_class': 'Low',
                    'detail': f"generation model: generation {c['generation']} at {f*100:.0f}% but development stalled (DD={dd:.0f})"}
        if GENERATION_HIGH[0] <= f < GENERATION_HIGH[1]:
            return {'score': GENERATION_SCORES['High'], 'risk_class': 'High',
                    'detail': f"generation model: larvae of generation {c['generation']} at {f*100:.0f}% (DD={dd:.0f})" + (' - extrapolated generation' if c.get('extrapolated') else '')}
        if GENERATION_MODERATE[0] <= f < GENERATION_MODERATE[1] and best is None:
            best = (c['generation'], f)
    if best:
        return {'score': GENERATION_SCORES['Moderate'], 'risk_class': 'Moderate',
                'detail': f'generation model: larvae of generation {best[0]} at {best[1]*100:.0f}% (DD={dd:.0f})'}
    last = gen['larvae'][-1]
    if _norm_cdf((dd - last['centre']) / last['spread']) >= GENERATION_MODERATE[1]:
        if gen.get('season_end'):
            return {'score': GENERATION_SCORES['Low'], 'risk_class': 'Low',
                    'detail': f'generation model: end of season after the last generation (DD={dd:.0f})'}
        return None      # beyond the modelled generations: weather rules
    return {'score': GENERATION_SCORES['Low'], 'risk_class': 'Low',
            'detail': f'generation model: between generations (DD={dd:.0f})'}


def membership_humidity(h: float, lo: float, hi: float) -> float:
    """Fuzzy membership of humidity in range [lo, hi].

    FUZZY_SPAN_CAP prevents sentinel-bounded rules (e.g. RH=[0,75]) from
    generating excessively wide transition zones that fire at unintended values.
    """
    if lo == 0.0 and hi == 100.0:
        return 1.0
    raw_width      = hi - lo
    eff_width      = min(max(raw_width, 5.0), FUZZY_SPAN_CAP)
    # Update 2026-12: the transition is never narrower than FUZZY_MIN_TRANSITION_RH
    # (0 = previous behaviour), so that it is not smaller than the uncertainty of the input.
    transition     = max(eff_width * FUZZY_TRANSITION_FRACTION, FUZZY_MIN_TRANSITION_RH)
    return _trapezoid(h, lo - transition, lo, hi, hi + transition)


def membership_temp(t: float, lo: float, hi: float) -> float:
    """
    Fuzzy membership of temperature in range [lo, hi].

    For 'whatever' ranges (-999 to 999), always returns 1.0.
    Minimum transition width 1.5°C prevents over-sharp boundaries.
    FUZZY_SPAN_CAP (30°C) prevents sentinel-bounded rules such as T=[-999, 5]
    from producing transition zones of 150°C that fire spuriously at 20°C.
    """
    if lo <= -900 and hi >= 900:
        return 1.0
    raw_width  = hi - lo
    eff_width  = min(max(raw_width, 2.0), FUZZY_SPAN_CAP)
    transition = max(eff_width * FUZZY_TRANSITION_FRACTION, FUZZY_MIN_TRANSITION_T)   # was the constant 1.5
    return _trapezoid(t, lo - transition, lo, hi, hi + transition)


def membership_rainfall(r_cum_3d: float, rain_min: float, rain_max: float | None = None) -> float:
    """
    Fuzzy membership of cumulative rainfall against the rule's rainfall condition.

    Uses 3-day cumulate because most pathogens integrate rainfall over time.

    Original behaviour (FIX_RAIN_SATURATING = False): above 3x the minimum the
    membership decreases and reaches 0 at 6x ("excess water can inhibit spores").

    FIX C3 (update 2026-12): the membership stays at 1 above the minimum, so that
    more rain never lowers the risk of a rule that asks for rain.
    FIX C4 (update 2026-12): an optional upper bound rain_max ("<x mm", "a-b mm")
    is honoured; above it the membership falls to 0 at RAIN_UPPER_RAMP x rain_max.
    """
    # lower side (minimum rainfall)
    if rain_min == 0.0:
        mu_lo = 1.0
    elif FIX_RAIN_SATURATING or rain_max is not None:
        if r_cum_3d >= rain_min:
            mu_lo = 1.0
        elif r_cum_3d <= rain_min * 0.4:
            mu_lo = 0.0
        else:
            mu_lo = (r_cum_3d - rain_min * 0.4) / (rain_min * 0.6)
    else:
        return _trapezoid(r_cum_3d,
                          rain_min * 0.4,
                          rain_min,
                          rain_min * 3,
                          rain_min * 6)
    # upper side (maximum rainfall), only when the rule states one
    if rain_max is None:
        return mu_lo
    top = max(rain_max * RAIN_UPPER_RAMP, rain_max + 0.5)
    if r_cum_3d <= rain_max:
        mu_hi = 1.0
    elif r_cum_3d >= top:
        mu_hi = 0.0
    else:
        mu_hi = (top - r_cum_3d) / (top - rain_max)
    return min(mu_lo, mu_hi)


def membership_phenology(
    gdd_now: float,
    lo: float,
    hi: float,
    margin_abs: float | None = None,
) -> float:
    """
    Fuzzy phenological window membership.

    Unlike the previous binary in/out check, this returns a continuous
    membership value in [0, 1] with soft transitions at the window edges.

    This accounts for interannual phenological variability (±7-14 days,
    equivalent to ±50-100 GDD5 — Linkosalo et al. 2008; Menzel et al. 2006).
    Update 2026-12 (logic review): the two references could not be confirmed as the source of a
    margin in GDD (Menzel et al. 2006 report days per degree C).  Each soft edge is now also bounded
    by PHENO_MARGIN_BOUNDARY_FRAC x the GDD value of its limit, from the variability measured on the
    Tuscan phenology surveys 2020-2025 (see BIBLIOGRAPHY.md, section 6).

    Transition margin = PHENO_FUZZY_MARGIN_FRAC × (hi - lo).
    """
    width  = hi - lo
    margin = width * PHENO_FUZZY_MARGIN_FRAC
    # Update 2026-12: a window can state its margin in GDD (pest.json "pheno_margin_gdd"),
    # so that widening the window does not also widen its soft edges.
    if margin_abs is not None and margin_abs > 0:
        margin = float(margin_abs)
    elif PHENO_MARGIN_MAX_GDD:
        # Update 2026-12: the proportional margin is capped.  config.py motivates the margin with a
        # year-to-year variability of 50-100 GDD: 12% of a wide window gave two or three times that.
        margin = min(margin, float(PHENO_MARGIN_MAX_GDD))
    # FIX D1 (update 2026-12): cumulative GDD cannot be negative, so the ramp
    # before the window must not start below 0.  Before the fix a window such as
    # [60, 1600] was already 68% "open" at GDD 0, i.e. on the day of the reset.
    # Update 2026-12: each soft edge is also limited to a fraction of the GDD value of its own limit
    # (PHENO_MARGIN_BOUNDARY_FRAC).  In the Tuscan phenology surveys 2020-2025 the GDD at which one
    # stage is first recorded varies in proportion to the GDD of the stage (SD 6-18% of the value),
    # not to the width of a window: measured on the Tuscan phenology surveys.
    margin_hi = margin
    _margin_lo_raw = margin
    if not (margin_abs is not None and margin_abs > 0) and PHENO_MARGIN_BOUNDARY_FRAC:
        _margin_lo_raw = min(margin, max(lo * PHENO_MARGIN_BOUNDARY_FRAC, PHENO_MARGIN_MIN_GDD))
        margin_hi      = min(margin, max(hi * PHENO_MARGIN_BOUNDARY_FRAC, PHENO_MARGIN_MIN_GDD))
    margin_lo = min(_margin_lo_raw, max(lo, 0.0)) if FIX_PHENO_MARGIN_CLAMP else _margin_lo_raw

    # Fully inside window
    if lo <= gdd_now <= hi:
        return 1.0
    # Ramp-up zone: just before season start
    if margin_lo > 0 and (lo - margin_lo) < gdd_now < lo:
        return (gdd_now - (lo - margin_lo)) / margin_lo
    # Ramp-down zone: just after season end
    if margin_hi > 0 and hi < gdd_now < (hi + margin_hi):
        return ((hi + margin_hi) - gdd_now) / margin_hi
    # Outside all zones
    return 0.0


# ─────────────────────────────────────────────────────────────────────────────
# STEP 4 — PER-DAY SCORING
# ─────────────────────────────────────────────────────────────────────────────

def score_day(
    weather_row:      pd.Series,
    rules_crop_pest:  list[dict],
    pest_key:         str,
    pest_params:      dict,
) -> dict:
    """
    Compute the risk score for one (crop, pest) pair on a single day.

    Pipeline
    ────────────────────────────────────────────────────────────────────
    1. PHENOLOGICAL GATING (fuzzy)
       Compute the phenological multiplier μ_pheno ∈ [0,1].
       If μ_pheno = 0: return Out of season (no computation needed).
       If μ_pheno < 1: score is scaled proportionally (partial season).
       This replaces the old binary hard cutoff.

    2. WEATHER INPUT SELECTION
       Fungi/bacteria: 7-day moving average (slow environmental response)
       Insects/mites:  current-day values (fast thermal response)

    3. FUZZIFICATION
       For each rule, compute μ_T, μ_RH, μ_rain via trapezoidal functions.
       If pest.json sets ignore_rain_rule=true, μ_rain is fixed at 1.0.

    4. MAMDANI AND AGGREGATION
       μ_rule = min(μ_T, μ_RH, μ_rain)

    5. WEIGHTED DEFUZZIFICATION
       score = Σ(μ_i × score_i) / Σ(μ_i)

    5b. VPD SOFT MODIFIER (pathogens only)
        VPD < VPD_LOW_THRESHOLD  → score × VPD_BOOST_FACTOR   (near-saturation)
        VPD > VPD_HIGH_THRESHOLD → score × VPD_PENALTY_FACTOR  (dry stress)

    6. LEAF-WETNESS HOURS GATE (Mills-type)
       If pest.json specifies min_wetness_hours, cap score when daily
       wetness_h is insufficient for the configured risk level.

    7. PHENOLOGICAL SCALING
       final_score = score × μ_pheno

    8. CLASSIFICATION
       High / Moderate / Low based on configured thresholds.
    ────────────────────────────────────────────────────────────────────
    """

    # ── 1. Phenological gating ───────────────────────────────────────────
    # Update 2026-12: insects with a calibrated generation model are scored by it (GENERATION_MODEL).
    _gen = pest_params.get('generation_model')
    if GENERATION_MODEL and _gen:
        _res = score_generation(weather_row, _gen)
        if _res is not None:
            return _res

    # Check plant susceptibility window FIRST (higher priority than lethal-T):
    # if the host is not in the susceptible stage, risk is "Out of season"
    # regardless of current temperature — the tissue targeted by the pest/
    # pathogen simply does not exist yet or has already hardened off.
    pheno_lo   = pest_params.get('pheno_lo')
    pheno_hi   = pest_params.get('pheno_hi')
    frac_lo    = pest_params.get('pheno_frac_lo')
    frac_hi    = pest_params.get('pheno_frac_hi')

    # Phenological gating uses pheno_t_base (may differ from the pathogen's
    # t_base).  For example Erwinia amylovora has t_base=18°C (Cougarblight
    # threshold) but pear flowering tracks GDD_base5, so pheno_t_base=5.
    # Default: pheno_t_base == t_base (backward-compatible).
    pheno_t_base = pest_params.get('pheno_t_base', pest_params.get('t_base', PHENOLOGY_T_BASE))
    gdd_col_pest = f'gdd_cum_{int(pheno_t_base)}b'
    ref_col_pest = f'gdd_annual_ref_{int(pheno_t_base)}b'
    gdd_now = float(weather_row.get(gdd_col_pest, weather_row.get('gdd_cum_pheno', 0)))
    gdd_ref = float(weather_row.get(ref_col_pest, weather_row.get('gdd_annual_ref', 0)))

    # Prefer normalised fraction window (works across all climates)
    if frac_lo is not None and frac_hi is not None and gdd_ref and gdd_ref > 0:
        lo_pheno = frac_lo * gdd_ref
        hi_pheno = frac_hi * gdd_ref
    elif pheno_lo is not None and pheno_hi is not None:
        lo_pheno = pheno_lo
        hi_pheno = pheno_hi
    else:
        lo_pheno = hi_pheno = None

    if lo_pheno is not None and hi_pheno is not None:
        # Wide-open window = always in season
        if hi_pheno >= 9000:
            mu_pheno = 1.0
        else:
            mu_pheno = membership_phenology(gdd_now, lo_pheno, hi_pheno, pest_params.get('pheno_margin_gdd'))
        if mu_pheno == 0.0:
            return {
                'score':      0.0,
                'risk_class': 'Out of season',
                'detail':     f'GDD={gdd_now:.0f} outside [{lo_pheno:.0f},{hi_pheno:.0f}]',
            }
    else:
        mu_pheno = 1.0

    # ── 0. Lethal temperature guard — soft ramp (improvement 5) ─────────
    # Instead of a hard binary cutoff at t_lethal_max / t_lethal_min,
    # apply a linear ramp over T_LETHAL_TRANSITION degrees so that organisms
    # near (but not beyond) their lethal threshold are not abruptly zeroed.
    # Full suppression only occurs T_LETHAL_TRANSITION °C past the threshold.
    # (Runs after phenological gating so "Out of season" takes priority.)
    t_raw = float(weather_row['temp_avg'])
    t_lethal_max_p = pest_params.get('t_lethal_max')
    t_lethal_min_p = pest_params.get('t_lethal_min')
    _lethal_factor = 1.0   # will be applied to final score if < 1
    if t_lethal_max_p is not None:
        tmax = float(t_lethal_max_p)
        if t_raw >= tmax + T_LETHAL_TRANSITION:
            return {
                'score':      0.0,
                'risk_class': 'Low',
                'detail':     f'T={t_raw:.1f}°C >> t_lethal_max={tmax}°C — organism suppressed',
            }
        elif t_raw > tmax:
            _lethal_factor = min(_lethal_factor,
                                 (tmax + T_LETHAL_TRANSITION - t_raw) / T_LETHAL_TRANSITION)
    if t_lethal_min_p is not None:
        tmin = float(t_lethal_min_p)
        if t_raw <= tmin - T_LETHAL_TRANSITION:
            return {
                'score':      0.0,
                'risk_class': 'Low',
                'detail':     f'T={t_raw:.1f}°C << t_lethal_min={tmin}°C — organism suppressed',
            }
        elif t_raw < tmin:
            _lethal_factor = min(_lethal_factor,
                                 (t_raw - (tmin - T_LETHAL_TRANSITION)) / T_LETHAL_TRANSITION)

    # ── 2. Weather input selection ────────────────────────────────────────
    is_pathogen = any(kw in pest_key for kw in _PATHOGEN_KEYWORDS)
    # rain_window_days: 1 = daily rainfall, 3 (default) = 3-day cumulative.
    # Pathogens like Plasmopora viticola use the Goidanich rule (>=10 mm/24h)
    # so rain_window_days=1 selects the daily column for a more accurate match.
    rain_window = pest_params.get('rain_window_days', 3)
    if rain_window == 1:
        rain_feature = weather_row['rainfall']
    else:
        rain_feature = weather_row.get('rain_3d', weather_row['rainfall'])

    # Improvement 1: humidity averaging window is configurable per pest.
    # Temperature keeps a fixed 7-day window for pathogens (slower response).
    # humidity_window_days defaults to 3 (more responsive to infection events);
    # set to 7 in pest.json only for slow-response tropical fungi.
    hw = pest_params.get('humidity_window_days', 3)
    if is_pathogen:
        t_eff  = weather_row.get('temp_avg_7d', weather_row['temp_avg'])
        h_eff  = weather_row.get(f'humidity_{hw}d', weather_row['humidity'])
        r_eff  = rain_feature
    else:
        t_eff  = weather_row['temp_avg']
        h_eff  = weather_row['humidity']
        r_eff  = rain_feature

    # ── 3 & 4. Fuzzification + Mamdani aggregation ────────────────────────
    # Improvement 2: ignore_rain_rule bypasses the rainfall membership for
    # pathogens that infect via sustained humidity/dew without requiring rain
    # (e.g. Botrytis, Phomopsis, Monilia, Taphrina, Alternaria).
    _ignore_rain = pest_params.get('ignore_rain_rule', False)
    activated = []
    for rule in rules_crop_pest:
        mu_t = membership_temp(t_eff, rule['temp_lo'], rule['temp_hi'])
        mu_h = membership_humidity(h_eff, rule['hum_lo'], rule['hum_hi'])
        mu_r = 1.0 if _ignore_rain else membership_rainfall(
            r_eff, rule['rain_min'], rule.get('rain_max'))

        mu = min(mu_t, mu_h, mu_r)   # Mamdani AND

        if mu > FUZZY_MIN_MU:
            activated.append((mu, rule['risk_score'], rule['risk']))

    if not activated and not FIX_RESIDUAL_RULE:
        return {'score': 0.0, 'risk_class': 'Low', 'detail': 'no active rules'}

    # ── 4b. Aggregation of the rules with the same consequent (update 2026-12) ──
    # Mamdani inference combines the rules that point to the same output term by UNION (max),
    # not by sum (Mamdani & Assilian 1975).  With the sum, two rules of the same class active
    # together counted twice in the weighted average.  FUZZY_AGGREGATION = "sum" restores it.
    if FUZZY_AGGREGATION == "max" and activated:
        _by_class = {}
        for _m, _s, _name in activated:
            if _s not in _by_class or _m > _by_class[_s][0]:
                _by_class[_s] = (_m, _s, _name)
        activated = list(_by_class.values())

    # ── 5. Weighted defuzzification ───────────────────────────────────────
    total_mu = sum(m for m, _, _ in activated)
    # FIX C1/C2 (update 2026-12): residual rule.  When the written rules cover
    # the day only in part (sum of activations < 1) the remainder is assigned to
    # a "Low" rule.  Before the fix a single rule active at mu = 0.02 returned
    # its full score (e.g. 100), and a day covered by no rule returned 0.
    mu_resid = max(0.0, 1.0 - total_mu) if FIX_RESIDUAL_RULE else 0.0
    score    = ((sum(m * s for m, s, _ in activated) + mu_resid * RESIDUAL_RULE_SCORE)
                / (total_mu + mu_resid))

    # -- 5a. Optional strict Mamdani inference (update 2026-12) -------------------------------
    # FUZZY_DEFUZZ = "centroid": every consequent is a triangular fuzzy set centred on its score
    # (half-width MAMDANI_OUTPUT_HALFWIDTH), clipped at the rule activation (min implication),
    # joined by union (max) and defuzzified with the centre of gravity.  The default "wavg"
    # (weighted average of the scores = singleton consequents) is kept: see
    # README.md, 'How the model works', for the measured comparison.
    if FUZZY_DEFUZZ == "centroid":
        _acts = {}
        for _m, _s, _name in activated:
            _acts[_s] = max(_acts.get(_s, 0.0), _m)
        if mu_resid > 0:
            _acts[RESIDUAL_RULE_SCORE] = max(_acts.get(RESIDUAL_RULE_SCORE, 0.0), mu_resid)
        _agg = np.zeros_like(_MAMDANI_Z)
        for _s, _m in _acts.items():
            _agg = np.maximum(_agg, np.minimum(_m, np.clip(
                1.0 - np.abs(_MAMDANI_Z - _s) / MAMDANI_OUTPUT_HALFWIDTH, 0.0, None)))
        if _agg.sum() > 0:
            score = float((_agg * _MAMDANI_Z).sum() / _agg.sum())

    # ── 5b. VPD soft modifier (pathogens only — improvement 4) ───────────
    # VPD is a more physically robust proxy for fungal infection risk than RH.
    # Near-saturation (VPD < 0.43 kPa) boosts score; dry air penalises.
    # Uses 7-day VPD to smooth out single-day extremes.
    if is_pathogen:
        vpd_7d = float(weather_row.get('vpd_7d', weather_row.get('vpd', 1.0)))
        if vpd_7d < VPD_LOW_THRESHOLD:
            score = min(100.0, score * VPD_BOOST_FACTOR)
        elif vpd_7d > VPD_HIGH_THRESHOLD:
            score = score * VPD_PENALTY_FACTOR

    # ── 5c. Apply lethal-temperature ramp factor (improvement 5) ─────────
    if _lethal_factor < 1.0:
        score *= _lethal_factor

    # ── 6. Leaf-wetness hours gate — Mills-type (improvement 3.1.1) ──────
    # If pest.json specifies minimum wetness hours for a risk level, cap the
    # score when the estimated daily wetness falls short.
    # This wires the previously unused min_wetness_hours_critical/high fields.
    # References: Mills (1944) for Venturia; Willocquet & Clerjeau (1998) for
    # Botrytis; Gottwald & Bertrand (1983) for Taphrina.
    wh = float(weather_row.get('wetness_h', 0))
    min_wh_crit = pest_params.get('min_wetness_hours_critical')
    min_wh_high = pest_params.get('min_wetness_hours_high')

    # min_wetness_hours_critical now gates the High level (highest available).
    # Insufficient wetness for a High-scoring day caps the score to Moderate.
    if (min_wh_crit is not None
            and isinstance(min_wh_crit, (int, float))
            and score >= RISK_THRESHOLD_HIGH
            and wh < float(min_wh_crit)):
        score = min(score, float(RISK_THRESHOLD_HIGH) - 0.1)

    if (min_wh_high is not None
            and isinstance(min_wh_high, (int, float))
            and score >= RISK_THRESHOLD_HIGH
            and wh < float(min_wh_high)):
        score = min(score, float(RISK_THRESHOLD_HIGH) - 0.1)

    # ── 7. Phenological scaling ───────────────────────────────────────────
    score = min(100.0, round(score * mu_pheno, 1))

    # ── 8. Classification ─────────────────────────────────────────────────
    if score >= RISK_THRESHOLD_HIGH:
        risk_class = 'High'
    elif score >= RISK_THRESHOLD_MODERATE:
        risk_class = 'Moderate'
    else:
        risk_class = 'Low'

    best = max(activated, key=lambda x: x[0]) if activated else (0.0, RESIDUAL_RULE_SCORE, 'none')
    _vpd_now = float(weather_row.get('vpd_7d', weather_row.get('vpd', -1)))
    _resid_txt = f' resid={mu_resid:.2f}' if FIX_RESIDUAL_RULE else ''
    return {
        'score':      score,
        'risk_class': risk_class,
        'detail':     (f'best_rule={best[2]} mu={best[0]:.2f}{_resid_txt} '
                       f'mu_pheno={mu_pheno:.2f} wh={wh:.0f}h '
                       f'vpd={_vpd_now:.2f}kPa lf={_lethal_factor:.2f}'),
    }


# ─────────────────────────────────────────────────────────────────────────────
# STEP 5 — MAIN MODEL RUNNER
# ─────────────────────────────────────────────────────────────────────────────

def persistent_alert(risk_classes) -> list:
    """Update 2026-12. True on the days when High was reached on at least PERSISTENT_ALERT_MIN_HIGH of the last PERSISTENT_ALERT_DAYS days
    (the day included): the weather has been favourable almost all the time and the alert no longer tells one day from another (humid
    tropics, insects with overlapping generations). The app should then show a monitoring notice instead of a plain High."""
    h = pd.Series([c == 'High' for c in risk_classes], dtype=float)
    if not PERSISTENT_ALERT_MIN_HIGH or not PERSISTENT_ALERT_DAYS or h.empty:
        return [False] * len(h)
    return (h.rolling(int(PERSISTENT_ALERT_DAYS), min_periods=1).sum() >= PERSISTENT_ALERT_MIN_HIGH).tolist()


def add_persistent_alert(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        df['persistent_alert'] = []
        return df
    df = df.sort_values(['crop', 'pest', 'date'], kind='stable')
    df['persistent_alert'] = df.groupby(['crop', 'pest'], sort=False)['risk_class'].transform(lambda s: persistent_alert(s.tolist())).astype(bool)
    return df.sort_index()


def run_model(
    rules:        list[dict],
    pest_config:  dict,
    weather_df:   pd.DataFrame,
    filter_crop:  str | None = None,
) -> pd.DataFrame:
    """
    Run the fuzzy risk model over all days and all (crop, pest) pairs.

    Parameters
    ──────────
    rules        : list of    rules        : list of rules from load_rules()
    pest_config  : dict from load_pest_config()
    weather_df   : raw weather DataFrame from load_weather()
    filter_crop  : if given, process only that crop

    Returns
    -------
    DataFrame in long format with one row per (date, crop, pest).
    Key columns: date, crop, pest, risk_score, risk_class, detail
    + weather snapshot columns for interpretability.
    """
    # Add derived features
    weather_df = compute_features(weather_df)

    # Index rules by (crop, pest, pest_key)
    cp_index: dict[tuple, list] = defaultdict(list)
    for rule in rules:
        if filter_crop and rule['crop'].lower() != filter_crop.lower():
            continue
        key = (rule['crop'], rule['pest'], rule['pest_key'])
        cp_index[key].append(rule)

    if not cp_index:
        raise ValueError(
            f"No rules found for crop='{filter_crop}'. "
            "Check spelling against the Excel rules file."
        )

    # Default biological parameters for unknown pests
    _default_params = {
        't_base': 10.0,
        'pheno_lo': None, 'pheno_hi': None,
        'pheno_frac_lo': None, 'pheno_frac_hi': None,
    }

    results = []
    for (crop, pest, pest_key), rules_cp in cp_index.items():
        params = pest_config.get((crop, pest_key))
        if params is None:
            params = next(
                (v for (c, k), v in pest_config.items() if k == pest_key),
                _default_params,
            )

        _opt_lo, _opt_hi = params.get('t_optimal_min'), params.get('t_optimal_max')
        _has_opt = _opt_lo is not None and _opt_hi is not None and not params.get('generation_model')
        for _, wrow in weather_df.iterrows():
            res = score_day(wrow, rules_cp, pest_key, params)

            results.append({
                'date':         wrow['date'],
                'crop':         crop,
                'pest':         pest,
                'temp_max':     round(float(wrow['temp_max']), 1),
                'temp_min':     round(float(wrow['temp_min']), 1),
                'temp_avg':     round(float(wrow['temp_avg']), 1),
                'humidity':     round(float(wrow['humidity']), 1),
                'rainfall':     round(float(wrow['rainfall']), 1),
                'temp_7d_avg':  round(float(wrow.get('temp_avg_7d', wrow['temp_avg'])), 1),
                'hum_7d_avg':   round(float(wrow.get('humidity_7d', wrow['humidity'])), 1),
                'rain_3d_sum':  round(float(wrow.get('rain_3d', wrow['rainfall'])), 1),
                'wetness_h':    round(float(wrow.get('wetness_h', 0)), 1),
                'wetness_3d':   round(float(wrow.get('wetness_3d', 0)), 1),
                'gdd_cum_5b':   round(float(wrow.get('gdd_cum_5b', 0)), 0),
                'gdd_cum_pheno':round(float(wrow.get('gdd_cum_pheno', 0)), 0),
                'vpd':          round(float(wrow.get('vpd', 0.0)), 2),
                'risk_score':   res['score'],
                'risk_class':   res['risk_class'],
                'detail':       res['detail'],
                'meteo_imputed': bool(wrow.get('meteo_imputed', False)),
                # Update 2026-12: True when the class is High and the daily mean temperature lies
                # inside the optimum of the entry (t_optimal_min/max). It does not change the score.
                'optimal_conditions': bool(_has_opt and res['risk_class'] == 'High'
                                           and float(_opt_lo) <= float(wrow['temp_avg']) <= float(_opt_hi)),
            })

    return add_persistent_alert(pd.DataFrame(results))
