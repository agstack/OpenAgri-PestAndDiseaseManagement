"""
The parts the risk engine's day scoring (score_day) and the risk-model importers are made of, each on its own.

score_day was one function of about 140 lines; it now calls one function per step (lethal temperatures, the
phenological window, the weather the rules are applied to, the rules that fire, the streak and leaf-wetness limits,
the risk class). The importers likewise read, check and save in separate functions. The results are unchanged;
these tests pin down each step's rules.
"""
import io
from unittest.mock import MagicMock

import pandas as pd
import pytest
from fastapi import HTTPException
from sqlalchemy.exc import OperationalError

import api.api_v1.endpoints.threat_model as tm
from utils import fuzzy_risk as fr
from utils.fuzzy_config import PHENOLOGY_T_BASE, STREAK_MIN_FACTOR


def _row(**values):
    base = {"temp_avg": 18.0, "humidity": 85.0, "rainfall": 4.0, "rain_3d": 9.0, "temp_avg_7d": 16.0,
            "humidity_7d": 80.0, "streak_hum60": 4, "streak_hum70": 2, "wetness_h": 10.0,
            "gdd_cum_5b": 600.0, "gdd_annual_ref_5b": 2000.0, "gdd_cum_pheno": 600.0, "gdd_annual_ref": 2000.0}
    base.update(values)
    return pd.Series(base)


# ─── score_day, step by step ─────────────────────────────────────────────────

def test_lethal_temperatures_end_the_day_at_low():
    hot = fr._lethal_temperature(36.2, {"t_lethal_max": 35})
    assert hot == {"score": 0.0, "risk_class": "Low", "detail": "T=36.2°C > t_lethal_max=35°C"}
    cold = fr._lethal_temperature(-3.0, {"t_lethal_min": -2.0})
    assert cold["detail"] == "T=-3.0°C < t_lethal_min=-2.0°C"
    assert fr._lethal_temperature(20.0, {"t_lethal_max": 35, "t_lethal_min": -2}) is None
    assert fr._lethal_temperature(50.0, {}) is None


def test_phenology_window_from_fractions_of_the_annual_total_or_fixed_limits():
    row = _row()
    assert fr._phenology_window(row, {"t_base": 5, "pheno_frac_lo": 0.1, "pheno_frac_hi": 0.5}) == (600.0, 200.0,
                                                                                                    1000.0)
    no_total = _row(gdd_annual_ref_5b=0.0)
    params = {"t_base": 5, "pheno_frac_lo": 0.1, "pheno_frac_hi": 0.5, "pheno_lo": 100, "pheno_hi": 900}
    assert fr._phenology_window(no_total, params) == (600.0, 100, 900)
    assert fr._phenology_window(row, {"t_base": 5}) == (600.0, None, None)


def test_phenology_window_uses_the_pests_base_temperature_or_the_default():
    row = _row(gdd_cum_10b=250.0, gdd_annual_ref_10b=1000.0)
    assert fr._phenology_window(row, {"t_base": 10, "pheno_lo": 1, "pheno_hi": 2})[0] == 250.0
    assert fr._phenology_window(row, {"t_base": None, "pheno_lo": 1, "pheno_hi": 2})[0] == 600.0  # 5 °C columns
    assert PHENOLOGY_T_BASE == 5.0
    # A base without its own columns falls back on the phenology total.
    assert fr._phenology_window(_row(gdd_cum_pheno=444.0), {"t_base": 12, "pheno_lo": 1, "pheno_hi": 2})[0] == 444.0


def test_fungi_react_to_weekly_averages_insects_to_the_day():
    fungus = fr._effective_weather(_row(), "Venturia inaequalis")
    insect = fr._effective_weather(_row(), "Cydia pomonella")
    assert fungus == (16.0, 80.0, 9.0, 2)  # 7-day temperature and humidity, 3-day rain, 70% streak
    assert insect == (18.0, 85.0, 9.0, 4)  # the day's temperature and humidity, 3-day rain, 60% streak


@pytest.mark.parametrize("name", ["Cercospora beticola", "Pseudocercospora cladosporioides", "Erysiphe betae",
                                  "Phytophthora infestans"])
def test_the_shipped_fungi_are_scored_as_fungi(name):
    """VLF's sugar beet leaf spot (Cercospora) was scored like an insect until its genus was listed (14 December 2026)."""
    assert fr._effective_weather(_row(), name) == (16.0, 80.0, 9.0, 2)


def test_only_rules_the_weather_fits_fire():
    rules = fr._definition_to_rules({"fuzzy_rules": [
        {"hum_lo": 70, "hum_hi": 100, "temp_lo": 10, "temp_hi": 24, "rain_min": 1, "risk_level": "high"},
        {"hum_lo": 0, "hum_hi": 30, "temp_lo": 30, "temp_hi": 40, "rain_min": 0, "risk_level": "critical"},
    ]})
    assert fr._activated_rules(rules, 18.0, 85.0, 2.0) == [(1.0, 80, "High")]
    # 4 mm is past the rule's plateau (1 to 3 mm, then down to 6 mm): it fits two thirds.
    assert fr._activated_rules(rules, 18.0, 85.0, 4.0) == [(2 / 3, 80, "High")]


def test_a_short_humid_streak_lowers_the_score():
    assert fr._after_streak(80.0, 3, {"min_streak": 3}) == 80.0
    assert fr._after_streak(90.0, 1, {"min_streak": 3}) == 30.0  # in proportion to the days missing
    assert fr._after_streak(80.0, 0, {"min_streak": None}) == 80.0 * STREAK_MIN_FACTOR  # never below the floor


def test_too_few_wet_hours_keep_the_score_below_critical_or_high():
    params = {"min_wetness_hours_critical": 9, "min_wetness_hours_high": 6}
    assert fr._after_leaf_wetness(95.0, 7.0, params) == 87.9
    assert fr._after_leaf_wetness(95.0, 5.0, params) == 64.9
    assert fr._after_leaf_wetness(95.0, 12.0, params) == 95.0
    assert fr._after_leaf_wetness(95.0, 1.0, {"min_wetness_hours_critical": "9"}) == 95.0  # text isn't a limit


@pytest.mark.parametrize("score, label", [(88, "Critical"), (87.9, "High"), (65, "High"), (64.9, "Moderate"),
                                          (30, "Moderate"), (29.9, "Low"), (0, "Low")])
def test_risk_classes(score, label):
    assert fr._risk_class(score) == label


def test_score_day_out_of_season_and_an_open_window():
    rules = fr._definition_to_rules({"fuzzy_rules": [
        {"hum_lo": 70, "hum_hi": 100, "temp_lo": 10, "temp_hi": 24, "rain_min": 1, "risk_level": "high"}]})
    out = fr.score_day(_row(rain_3d=2.0), rules, "Cydia pomonella", {"pheno_lo": 1500, "pheno_hi": 2500})
    assert out == {"score": 0.0, "risk_class": "Out of season", "detail": "GDD=600 outside [1500,2500]"}
    open_window = fr.score_day(_row(rain_3d=2.0), rules, "Cydia pomonella", {"pheno_lo": 0, "pheno_hi": 9999})
    assert open_window["score"] == 80.0 and open_window["risk_class"] == "High"
    assert open_window["detail"] == "best_rule=High mu=1.00 mu_pheno=1.00 streak=4d wh=10h"


# ─── the Excel importer ──────────────────────────────────────────────────────

def _rows(*rows):
    return pd.DataFrame([list(r) for r in rows], columns=list(tm._FIELDS))


def test_rows_are_grouped_by_crop_and_pest_and_problems_listed_by_row_and_column():
    df = _rows(("Apple", "Venturia inaequalis, Apple scab", "70-100%", "10<=T<=24", "1 mm", "High", "Fact"),
               ("Apple", "Venturia inaequalis", ">85%", "T>12", "", "medium", None),
               ("", "", "lots", "warm", "x", "Extreme", None))
    rules, errors = tm._rules_from_rows(df)
    assert list(rules) == [("Apple", "Venturia inaequalis")]
    assert [r["risk_level"] for r in rules[("Apple", "Venturia inaequalis")]] == ["high", "moderate"]
    assert [(e["row"], e["column"]) for e in errors] == [
        (4, "Crop"), (4, "Pest / Pathogen"), (4, "Humidity (%)"), (4, "Temperature (°C)"), (4, "Risk Level")]


def test_a_rule_the_schema_refuses_is_reported():
    problems = []
    tm._check_rule({"hum_lo": 0, "hum_hi": 100, "risk_level": "extreme"},
                   lambda field, message: problems.append((field, message)))
    assert problems and problems[0][0] == "risk_level"


def test_more_than_the_shown_number_of_problems_says_so():
    with pytest.raises(HTTPException) as error:
        tm._refuse_if_problems([{"row": n, "column": "Crop", "message": "Empty."} for n in range(150)])
    assert "150 problems" in error.value.detail["message"]
    assert "The first 100 are listed." in error.value.detail["message"]
    assert len(error.value.detail["errors"]) == 100
    tm._refuse_if_problems([])  # no problems: nothing happens


# ─── the pest.json importer ──────────────────────────────────────────────────

class _Upload:
    def __init__(self, data: bytes):
        self.file = io.BytesIO(data)


def test_pest_json_may_have_comments_and_must_be_an_object():
    assert tm._read_pest_json(_Upload(b'{"Apple": {} // no pests yet\n}')) == {"Apple": {}}
    for body, message in ((b"{not json", "Cannot parse JSON"), (b"[1, 2]", "one JSON object"),
                          (b"\xff\xfe", "Cannot parse JSON")):
        with pytest.raises(HTTPException) as error:
            tm._read_pest_json(_Upload(body))
        assert error.value.status_code == 422 and message in error.value.detail


def test_entries_that_are_not_objects_are_skipped():
    data = {"Apple": {"Venturia inaequalis": {"t_base": 0}, "note": "text"}, "Pear": "none yet"}
    assert list(tm._pests_in(data)) == [("Venturia inaequalis", {"t_base": 0})]


def test_bio_params_are_renamed_and_missing_ones_left_out():
    params = {"t_base": 5.0, "phenology_window_gdd": [80, 1200], "pheno_fraction": [0.1, 0.5],
              "pheno_fraction_ref_gdd5": 2200, "label": "Green peach aphid"}
    assert tm._bio_params(params) == {"t_base": 5.0, "pheno_lo": 80, "pheno_hi": 1200, "pheno_frac_lo": 0.1,
                                      "pheno_frac_hi": 0.5, "pheno_frac_ref_gdd5": 2200}


def test_a_label_is_only_given_to_a_model_without_one(mocker):
    update = mocker.patch.object(tm.crud.threat_model, "update")
    unlabelled = MagicMock(label=None, definition={"bio_params": {"t_base": 4}, "fuzzy_rules": []})
    tm._merge_bio_params(MagicMock(), unlabelled, {"min_streak": 2}, "Green peach aphid")
    assert update.call_args.kwargs["obj_in"] == {
        "definition": {"bio_params": {"t_base": 4, "min_streak": 2}, "fuzzy_rules": []},
        "label": "Green peach aphid", "common_name": "Green peach aphid"}
    labelled = MagicMock(label="Aphid", definition={"fuzzy_rules": []})
    tm._merge_bio_params(MagicMock(), labelled, {"min_streak": 2}, "Green peach aphid")
    assert update.call_args.kwargs["obj_in"] == {"definition": {"fuzzy_rules": [], "bio_params": {"min_streak": 2}}}


def test_json_import_counts_matches_and_stops_at_a_database_error(mocker):
    models = [MagicMock(label=None, scientific_name="Venturia inaequalis", definition={}),
              MagicMock(label="Codling moth", scientific_name="Cydia pomonella", definition={})]
    mocker.patch.object(tm.crud.threat_model, "get_multi", return_value=models)
    update = mocker.patch.object(tm.crud.threat_model, "update")
    body = b'{"Apple": {"Venturia inaequalis": {"t_base": 0}, "Unknown pest": {"t_base": 1}}}'
    assert tm.import_from_json(file=_Upload(body), db=MagicMock()) == {"updated_threat_models": 1}

    update.side_effect = OperationalError("UPDATE", {}, Exception("database went away"))
    with pytest.raises(HTTPException) as error:
        tm.import_from_json(file=_Upload(body), db=MagicMock())
    assert error.value.status_code == 500
    assert "0 risk models were updated before it" in error.value.detail
