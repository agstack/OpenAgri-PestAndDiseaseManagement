"""Rule conditions are compared through a fixed operator table, never with eval()."""
from __future__ import annotations

import ast
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, List

import pandas as pd
import pytest

from utils.rule_ops import OPERATORS, condition_true, rule_mask


@dataclass
class FakeUnit:
    name: str


@dataclass
class FakeOperator:
    symbol: str


@dataclass
class FakeCondition:
    unit: FakeUnit
    operator: FakeOperator
    value: float


@dataclass
class FakeRule:
    probability_value: str
    conditions: List[FakeCondition] = field(default_factory=list)


@dataclass
class FakePestModel:
    name: str
    rules: List[FakeRule]


def _cond(unit: str, symbol: str, value: Any) -> FakeCondition:
    return FakeCondition(FakeUnit(unit), FakeOperator(symbol), value)


def test_operators_are_the_six_seeded_symbols():
    assert set(OPERATORS) == {">", ">=", "<", "<=", "==", "!="}


def test_condition_true_compares_one_reading():
    assert condition_true(22.0, ">", 20.0) is True
    assert condition_true(18.0, ">", 20.0) is False
    assert condition_true(20.0, ">=", 20.0) is True
    assert condition_true(20.0, "!=", 20.0) is False


def test_unknown_operator_is_refused_not_run():
    with pytest.raises(KeyError):
        condition_true(1, "or __import__('os') or", 2)


def test_rule_mask_gives_the_old_eval_result():
    # The old code ran eval("lambda x: (x['atmospheric_temperature'] > 20.0) & (x['atmospheric_relative_humidity'] >= 80.0)")
    df = pd.DataFrame({
        "atmospheric_temperature": [10.0, 25.0, 30.0, 21.0],
        "atmospheric_relative_humidity": [50.0, 85.0, 95.0, 79.9],
    })
    conds = [_cond("atmospheric_temperature", ">", 20.0), _cond("atmospheric_relative_humidity", ">=", 80.0)]
    expected = (df["atmospheric_temperature"] > 20.0) & (df["atmospheric_relative_humidity"] >= 80.0)
    assert list(rule_mask(df, conds)) == list(expected) == [False, True, True, False]


def test_rule_mask_unknown_operator_is_refused():
    df = pd.DataFrame({"atmospheric_temperature": [1.0]})
    with pytest.raises(KeyError):
        rule_mask(df, [_cond("atmospheric_temperature", "~", 0.0)])


@pytest.mark.parametrize("path", ["app/utils/risk_index.py", "app/utils/wdutils.py", "app/utils/rule_ops.py"])
def test_rule_engine_has_no_eval_or_exec(path):
    tree = ast.parse(Path(path).read_text())
    called = {node.func.id for node in ast.walk(tree)
              if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)}
    assert not called & {"eval", "exec", "compile"}


PARCEL = {"@id": "urn:farmcalendar:Parcel:test"}


def _hourly(values: list[dict]) -> dict:
    return {"data": [{"timestamp": f"2026-06-01T{h:02d}:00", "values": v} for h, v in enumerate(values)]}


def _levels(doc: Any) -> list[str]:
    """Every hasSimpleResult in the JSON-LD document, in order."""
    found: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            if "hasSimpleResult" in node:
                found.append(node["hasSimpleResult"])
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(doc)
    return found


def test_hourly_risk_uses_the_conditions_and_skips_rules_without_any():
    from utils.risk_index import calculate_risk_index_probability_wd

    model = FakePestModel("Powdery mildew", [
        FakeRule("high", [_cond("atmospheric_temperature", ">", 20.0),
                          _cond("atmospheric_relative_humidity", ">=", 80.0)]),
        FakeRule("moderate", []),  # no conditions: must not fire every hour
    ])
    weather = _hourly([
        {"temperature_2m": 25.0, "relative_humidity_2m": 85.0},
        {"temperature_2m": 15.0, "relative_humidity_2m": 90.0},
    ])
    doc = calculate_risk_index_probability_wd(PARCEL, [model], weather, 40.0, 17.0)
    assert _levels(doc) == ["high", "low"]


def test_hourly_risk_never_runs_text_from_the_weather_data():
    from utils.risk_index import calculate_risk_index_probability_wd

    marker: dict = {}
    globals()["_rule_ops_marker"] = marker
    hostile = "__import__('tests.test_rule_ops', fromlist=['x'])._rule_ops_marker.update(ran=True) or 99"
    model = FakePestModel("Powdery mildew", [FakeRule("high", [_cond("atmospheric_temperature", ">", 20.0)])])
    with pytest.raises(TypeError):
        calculate_risk_index_probability_wd(PARCEL, [model], _hourly([{"temperature_2m": hostile}]), 40.0, 17.0)
    assert marker == {}


def test_forecast_risk_spells_every_level_like_the_rules():
    # Hours no rule applies to were labelled "Low" while rules give "low", "moderate" or "high", so a client
    # filtering on "low" missed them.
    from types import SimpleNamespace

    from utils.risk_index import calculate_forecast_risk_index

    model = FakePestModel("Powdery mildew", [
        FakeRule("high", [_cond("atmospheric_temperature", ">", 20.0)]),
        FakeRule("low", [_cond("atmospheric_temperature", "<", 5.0)]),
    ])
    weather = pd.DataFrame({
        "date": pd.to_datetime(["2026-06-01 00:00", "2026-06-01 01:00", "2026-06-01 02:00"]),
        "temperature_2m": [25.0, 12.0, 3.0],
    })
    parcel = SimpleNamespace(id="test", latitude=40.0, longitude=17.0)

    doc = calculate_forecast_risk_index(parcel, [model], weather)

    assert _levels(doc) == ["high", "low", "low"]


def test_hourly_forecast_spells_every_level_like_the_rules():
    from utils.wdutils import calculate_risk_index_forecast_wd

    model = FakePestModel("Powdery mildew", [FakeRule("high", [_cond("atmospheric_temperature", ">", 20.0)])])
    weather = pd.DataFrame({
        "timestamp": ["2026-06-01T00:00", "2026-06-01T01:00"],
        "ambient_temperature": [25.0, 12.0],
    })
    parcel = {"@id": "urn:farmcalendar:Parcel:test", "location": {"lat": 40.0, "long": 17.0}}

    result = calculate_risk_index_forecast_wd(weather, parcel, [model], formatting="JSON")

    assert [o["risk"] for o in result["models"][0]["observations"]] == ["high", "low"]
