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


def test_calculate_gdd_tool_uses_each_days_highest_and_lowest_reading(monkeypatch):
    """The tool endpoint counts degree days like the model endpoint: (highest + lowest) / 2 minus the base."""
    import pandas as pd
    from utils import gdd as gdd_module

    columns = ["id", "date", "time", "atmospheric_temperature", "parcel_id"] + [
        c for c in ("atmospheric_temperature_daily_min", "atmospheric_temperature_daily_max",
                    "atmospheric_temperature_daily_average", "atmospheric_relative_humidity", "atmospheric_pressure",
                    "precipitation", "average_wind_speed", "wind_direction", "wind_gust", "leaf_relative_humidity",
                    "leaf_temperature", "leaf_wetness", "soil_temperature_10cm", "soil_temperature_20cm",
                    "soil_temperature_30cm", "soil_temperature_40cm", "soil_temperature_50cm", "soil_temperature_60cm",
                    "solar_irradiance_copernicus")]
    rows = []
    # 1 May: readings 20, 30, 20 -> highest 30, lowest 20 -> (30 + 20) / 2 - 10 = 15 (the hourly mean would give 13.3)
    # 2 May: readings 4, 14 -> 9 - 10 < 0 -> 0
    for i, (day, hour, temp) in enumerate([(1, 6, 20), (1, 12, 30), (1, 18, 20), (2, 6, 4), (2, 12, 14)]):
        rows.append([i, datetime.date(2026, 5, day), datetime.time(hour), temp, 1] + [None] * (len(columns) - 5))
    frame = pd.DataFrame(rows, columns=columns)
    frame["date"] = pd.to_datetime(frame["date"])

    monkeypatch.setattr(gdd_module.crud.data, "get_data_query_by_parcel_id_and_date_interval",
                        lambda **kwargs: SimpleNamespace(statement=None))
    monkeypatch.setattr(gdd_module.pd, "read_sql", lambda **kwargs: frame)
    db = SimpleNamespace(connection=lambda: None, close=lambda: None)

    response = gdd_module.calculate_gdd(db, SimpleNamespace(id=1), [_pest()],
                                        datetime.date(2026, 5, 1), datetime.date(2026, 5, 2))
    members = response["@graph"][0][0]["hasMember"]   # one single-item list per model
    assert [m["phenomenonTime"] for m in members] == ["2026-05-01", "2026-05-02"]
    assert [m["hasResult"]["hasValue"] for m in members] == ["15", "15"]
    assert members[-1]["descriptor"] == "egg"
