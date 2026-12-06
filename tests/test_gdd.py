import datetime
from types import SimpleNamespace

import pytest

from schemas.disease import GDDIntervalDB
from utils.gdd import NO_DESCRIPTOR, calculate_base, daily_degree_days, stage_descriptor


def test_daily_degree_days_uses_the_average_of_highest_and_lowest():
    # (24 + 12) / 2 = 18, minus a base of 10
    assert daily_degree_days({"temperature_2m_max": 24, "temperature_2m_min": 12}, 10) == pytest.approx(8)


def test_daily_degree_days_never_below_zero():
    assert daily_degree_days({"temperature_2m_max": 12, "temperature_2m_min": 2}, 10) == 0


def test_daily_degree_days_zero_degrees_is_a_temperature():
    assert daily_degree_days({"temperature_2m_max": 0.0, "temperature_2m_min": -4.0}, -5) == pytest.approx(3)


@pytest.mark.parametrize("values", [
    {"temperature_2m_max": 20},
    {"temperature_2m_min": 5},
    {"temperature_2m_max": None, "temperature_2m_min": 5},
])
def test_daily_degree_days_missing_temperature(values):
    assert daily_degree_days(values, 10) is None


POINTS = [
    GDDIntervalDB(id=1, start=0, end=100, descriptor="egg"),
    GDDIntervalDB(id=2, start=100, end=250, descriptor="larva"),
]


@pytest.mark.parametrize("accumulated, expected", [
    (0, "egg"), (99.5, "egg"), (100, "larva"), (249.9, "larva"), (250, NO_DESCRIPTOR),
])
def test_stage_descriptor(accumulated, expected):
    assert stage_descriptor(POINTS, accumulated) == expected


def _pest(base=10):
    return SimpleNamespace(name="Test moth", eppo_code="TESTMO", base_gdd=base, description=None, gdd_points=POINTS)


def _day(n, t_max, t_min):
    return {"date": datetime.date(2026, 5, 1) + datetime.timedelta(days=n),
            "values": {"temperature_2m_max": t_max, "temperature_2m_min": t_min}}


def test_calculate_base_accumulates_daily_averages():
    weather = {"data": [_day(0, 30, 20), _day(1, 30, 20), _day(2, 14, 4)]}   # 15, 15, 0
    values = calculate_base([_pest()], weather).models[0].gdd_values
    assert [v.gdd_value for v in values] == [15, 15, 0]
    assert [v.accumulated_gdd for v in values] == [15, 30, 30]
    assert values[-1].descriptor == "egg"


def test_calculate_base_stops_at_the_first_day_without_temperatures():
    weather = {"data": [_day(0, 30, 20), _day(1, None, None), _day(2, 30, 20)]}
    values = calculate_base([_pest()], weather).models[0].gdd_values
    assert len(values) == 1
