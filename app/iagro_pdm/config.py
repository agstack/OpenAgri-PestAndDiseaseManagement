"""
GENERAL MODEL CONFIGURATION  v3.0
Agrobit s.r.l.

This file collects all user-editable settings.
DON'T modify the other files directly — all tuning belongs here.
"""

from pathlib import Path

# LOCATION (used by weather_api.py for Open-Meteo calls)
LOCATION_LAT        = 42.5778449   # decimal degrees N
LOCATION_LON        = 14.0714949   # decimal degrees E
WEATHER_DAYS_HISTORY = 30          # days of history to fetch when no date range is specified

# FILE PATHS
RULES_EXCEL      = Path("db_crops_PDM_v3.xlsx")   # update 2026-12: + Kiwi, Pomegranate
PEST_CONFIG_JSON = Path("pest.json")
WEATHER_EXCEL    = Path("weather_data.xlsx")
OUTPUT_DIR       = Path("output")

# WEATHER DATA FORMAT
WEATHER_COLUMNS = {
    "date":     "date",
    "temp_max": "temp_max",
    "temp_min": "temp_min",
    "humidity": "humidity",
    "rainfall": "rainfall",
}
# Date format: "%Y-%m-%d" | "%d-%m-%Y" | "%d/%m/%Y" -- auto-detected if set to "auto"
DATE_FORMAT = "auto"

# HEMISPHERE & SEASONAL SETTINGS
# Month when GDD accumulation resets (1=Jan for NH, 7=Jul for SH)
# Tropics: leave at 1 (irrelevant when pheno window is [0, 9999])
GDD_RESET_MONTH = 1

# PHENOLOGICAL WINDOW VARIABILITY
# Fraction of the window used as soft transition zone at each edge.
# Covers year-to-year variation: +-50-100 GDD5 (~+-7-14 days) documented by
# Linkosalo et al. (2008) Int. J. Biometeorol. 52:341-347 and
# Menzel et al. (2006) Global Change Biol. 12:1969-1976.
# 0.12 covers approx. +-1.5 SD of interannual phenological variation.
PHENO_FUZZY_MARGIN_FRAC = 0.12

# FUZZY MODEL PARAMETERS
FUZZY_TRANSITION_FRACTION = 0.15   # edge softness of T/RH membership functions
FUZZY_SPAN_CAP            = 30.0   # max effective span for sentinel-bounded rules (C or %RH)
                                   # prevents T=[-999,5] from generating transition zones of 150C
FUZZY_MIN_MU              = 0.01   # minimum activation to count a rule

# RISK CLASSIFICATION THRESHOLDS (score 0-100)
#  0-29   Low       unfavourable, no action
# 30-64   Moderate  partially favourable, increase monitoring
# 65-100  High      strongly favourable, intervention recommended within 48-72h
RISK_THRESHOLD_HIGH     = 65
RISK_THRESHOLD_MODERATE = 30

# GROWING DEGREE DAYS
# Global phenological proxy T_base (pest-specific t_base are in pest.json)
PHENOLOGY_T_BASE = 5.0

# All distinct t_base values used across pests (derived from pest.json).
# compute_features() pre-computes gdd_cum_{X}b columns for each value so that
# score_day() can look up the phenologically correct GDD for every pest.
PEST_T_BASES = {0.0, 4.0, 5.0, 7.0, 8.0, 9.0, 10.0, 12.0, 13.0, 14.0, 15.0, 18.0}
# Update 2026-12 (Kiwi, Pomegranate): t_base values of the new entries, added as
# required by the population guide (doc 05, par. 5).  NOTE: GDD columns are named
# after int(t_base), so 7.5 / 9.7 / 10.75 / 12.5 / 14.17 map onto the existing
# 7b / 9b / 10b / 12b / 14b columns (no effect); only 11.8 creates a new column (11b).
# Phenological gating of the new entries uses pheno_t_base 5, 10 or 12.
PEST_T_BASES |= {7.5, 9.7, 10.75, 11.8, 12.5, 14.17}

GDD_CHART_BASES = {
    "Fungi (0 C)":      0.0,
    "Pathogens (5 C)":  5.0,
    "Insects (10 C)":   10.0,
}

# LEAF WETNESS ESTIMATION (daily RH -> estimated hours of wetness per day)
# Principle (wetness estimated from relative humidity): Sentelhas et al. (2008)
# Agric. For. Meteorol. 148(3):392-400, who work on HOURLY humidity (hours with
# RH above a threshold; best threshold 83-92% depending on the site; mean
# absolute error 1.2-1.9 h after local calibration). Physical approach compared
# there: Pedro & Gillespie (1982) Agric. Meteorol. 25:283-296.
# The table below maps the DAILY MEAN humidity to hours: it is an assumption of
# the PDM, not a table of the article (values of v2.0, raised in 2025 at RH
# 75-90%; full text checked on 11/12/2026). To be checked against a wetness
# sensor before use in the field.
WETNESS_HOURS_BY_RH = [
    (92, 20),  # RH >= 92%  -> 20 h/day
    (85, 16),  # RH >= 85%  -> 16 h/day  (was 14)
    (75, 10),  # RH >= 75%  -> 10 h/day  (was  8)
    (65,  5),  # RH >= 65%  ->  5 h/day  (was  4)
    ( 0,  0),
]
# Additional hours from rainfall events (additive, capped at 24h)
WETNESS_HOURS_BY_RAIN = [
    (5.0, 6),
    (1.0, 4),
    (0.1, 2),
    (0.0, 0),
]

# VPD MODIFIER (pathogens only)
# VPD (Vapour Pressure Deficit, kPa) is a more physically meaningful proxy for
# fungal infection risk than RH alone.
# < VPD_LOW_THRESHOLD  -> near-saturation -> apply a soft boost to the score
# > VPD_HIGH_THRESHOLD -> dry-air stress  -> apply a soft penalty
# References: Grossiord et al. (2020) New Phytol.; Novick et al. (2024)
VPD_LOW_THRESHOLD  = 0.43   # kPa -- near-saturation threshold (approx. RH 97% at 25C)
VPD_HIGH_THRESHOLD = 1.50   # kPa -- moderate drought stress onset
VPD_BOOST_FACTOR   = 1.15   # score x 1.15 when VPD < VPD_LOW_THRESHOLD
VPD_PENALTY_FACTOR = 0.85   # score x 0.85 when VPD > VPD_HIGH_THRESHOLD

# LETHAL TEMPERATURE -- SOFT TRANSITION
# Instead of a hard binary suppression at t_lethal_max / t_lethal_min,
# apply a linear ramp over T_LETHAL_TRANSITION degrees so that organisms
# near (but not past) their lethal threshold are not abruptly zeroed out.
# E.g. T_LETHAL_TRANSITION=3: at t_lethal_max+1C -> factor=0.67,
#                              at t_lethal_max+2C -> factor=0.33,
#                              at t_lethal_max+3C -> factor=0.0 (full suppression)
T_LETHAL_TRANSITION = 3.0   # C width of the soft-suppression ramp

# STRUCTURAL FIXES -- update 2026-12
# Corrections of certain defects of the engine (see 04_correzioni-difetti-certi.md).
# Each one can be set to False to reproduce the behaviour of PDM v2.0 and to
# measure its effect.  They have NOT been validated against field observations.
FIX_RESIDUAL_RULE      = True   # C1/C2  part of the day not covered by the rules -> residual "Low" rule
RESIDUAL_RULE_SCORE    = 10     #        score of the residual rule (same as a Low rule)
FIX_RAIN_SATURATING    = True   # C3     rainfall membership stays at 1 above the minimum (was 0 above 6x)
FIX_RAIN_PARSER        = True   # C4     "<x mm" = maximum, "a-b mm" = range (were: minimum x, no condition)
RAIN_UPPER_RAMP        = 1.6    #        membership of a "<x mm" rule falls to 0 at 1.6 x
FIX_PHENO_MARGIN_CLAMP = True   # D1     soft margin of a phenological window never starts below GDD 0
FIX_MISSING_DATA       = True   # B2     missing weather values interpolated and flagged (were read as 0)

# FUZZY INFERENCE -- logic review of update 2026-12 (see README.md and BIBLIOGRAPHY.md, section 1)
# Adopted on 09/12/2026 after the measured comparison of the variants:
#   FUZZY_AGGREGATION "max", FUZZY_MIN_TRANSITION_RH 5.0, PHENO_MARGIN_BOUNDARY_FRAC 0.25.
# Tested and NOT adopted: FUZZY_DEFUZZ "centroid" (strict Mamdani), RISK_THRESHOLD_HIGH 75,
#   FUZZY_MIN_TRANSITION_T 2.5, PHENO_MARGIN_MAX_GDD 100.
# Previous behaviour: "sum", 0.0, None.
# The values below reproduce the previous behaviour; the adopted values are set at the end of this block.
FUZZY_AGGREGATION       = "max"   # "max" = Mamdani union of the rules with the same consequent; "sum" = previous behaviour
FUZZY_MIN_TRANSITION_T  = 1.5     # minimum width (C) of the transition of a temperature membership function
FUZZY_MIN_TRANSITION_RH = 5.0     # minimum width (% points) of the transition of a humidity membership function
PHENO_MARGIN_MAX_GDD    = None    # cap (GDD) of the proportional margin of a phenological window; None = no cap
PHENO_MARGIN_BOUNDARY_FRAC = 0.25  # each soft edge <= this fraction of the GDD value of its own limit; None = previous behaviour
PHENO_MARGIN_MIN_GDD    = 50.0    # lower bound of that limit (GDD), used only with PHENO_MARGIN_BOUNDARY_FRAC
FUZZY_DEFUZZ            = "wavg"  # "wavg" = weighted average of the class scores (singleton consequents); "centroid" = strict Mamdani (clipped output sets, max union, centre of gravity)
MAMDANI_OUTPUT_HALFWIDTH = 40.0   # half-width of the triangular output sets, used only with "centroid"

# REPORT SETTINGS
REPORT_TITLE    = "Pest & Disease Risk Report"
REPORT_SUBTITLE = "Agrobit iAgro Platform -- Multi-crop Fuzzy Risk Model v3.0"
REPORT_FILENAME = "pest_risk_report.pdf"

REPORT_SECTIONS = {
    "cover":            True,
    "weather_overview": True,
    "gdd":              True,
    "risk_timeline":    True,
    "seasonal_heatmap": False,
    "distribution":     False,
}

# COLOUR PALETTE
COLORS = {
    "high":       "#B71C1C",   # dark red - High
    "moderate":   "#F9A825",   # amber   - Moderate
    "low":        "#2E7D32",   # green   - Low
    "oos":        "#B0BEC5",   # grey    - Out of season
    "temp":       "#E65100",
    "humidity":   "#1565C0",
    "rainfall":   "#90CAF9",
    "gdd_base0":  "#00695C",
    "gdd_base5":  "#1565C0",
    "gdd_base10": "#E65100",
    "accent":     "#1F6E3E",
}


# INSECT GENERATION MODEL -- update 2026-12 (see README.md, section 'Insect generation model')
# Entries that carry a "generation_model" block in pest.json are scored on the larval emergence of each
# generation instead of the weather rules.  Calibrated on the outputs of the regional models of
# Emilia-Romagna (Bologna plain, 2021-2026): model outputs, not field surveys; not verified elsewhere.
GENERATION_MODEL      = True                      # False = previous behaviour (weather rules only)
GENERATION_THRESHOLDS = [(10.0, 31.1), (7.2, 32.2), (12.0, 99.0), (10.0, 99.0), (10.85, 30.0)]   # lower/upper development thresholds for which degree-days are computed
GENERATION_HIGH       = (0.05, 0.25)              # share of larvae born: start of emergence -> High (narrow band chosen on 10/12/2026; first version 0.05-0.50)
GENERATION_MODERATE   = (0.25, 0.95)              # emergence going on -> Moderate
GENERATION_SCORES     = {"High": 85.0, "Moderate": 50.0, "Low": 10.0, "Out of season": 0.0}
PERSISTENT_ALERT_DAYS = 30     # update 2026-12: window (days) used to flag an alert that no longer discriminates
PERSISTENT_ALERT_MIN_HIGH = 21 # High days in that window from which the column persistent_alert is True (0 or None = off)
GENERATION_MIN_DD_7D  = 7.0    # below this development in 7 days (degree-days) a generation is stalled: Low instead of High/Moderate (technical guard, no literature value)


# DEGREE-DAY METHOD FOR THE PHENOLOGICAL WINDOWS -- update 2026-12
# "mean" = max(0, daily mean - base), the original calculation.  "sine" = single-sine method on daily minimum
# and maximum, the standard of the phenology literature.  With "sine" the windows are read from
# phenology_window_gdd_sine in pest.json (converted at the reference site, see DEVELOPER_GUIDE.md, section 5).
GDD_METHOD = "sine"

