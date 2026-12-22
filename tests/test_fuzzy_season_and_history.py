"""
The phenological gate ("Out of season") of the Farm Calendar risk endpoints counts
the warmth since 1 January, and /fc/historical/ scores a past period from observed
weather without storing anything.

Every OpenMeteo and Farm Calendar call is replaced by a fake; nothing goes over the network.
"""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

import utils.fuzzy_risk as engine
from api import deps
from app.api.api_v1.endpoints import fuzzy_risk as endpoint
from core.config import settings
from utils.fuzzy_risk import _observed_daily_df, calculate_fuzzy_risk

DAY = datetime.timedelta(days=1)
TODAY = datetime.date.today()
YESTERDAY = TODAY - DAY
LAT, LON = 38.31, 23.73
FC_PARCEL = {"location": {"lat": LAT, "long": LON}}
# Each result row also names the model that gave it (its model_uuid and version).
ROW_KEYS = {"date", "scientific_name", "common_name", "risk_score", "risk_class", "detail", "model_uuid",
            "model_version"}


# ─── synthetic weather ───────────────────────────────────────────────────────
# A Mediterranean-like year: daily mean 2 °C in mid-January, 22 °C in mid-July.
# With a base of 5 °C, 15 July is about half-way through the year's degree days.

def _mean_temp(day_of_year) -> np.ndarray:
    return 12.0 + 10.0 * np.sin(2 * np.pi * (np.asarray(day_of_year) - 105) / 365)


def _daily(start, end) -> pd.DataFrame:
    days = pd.date_range(pd.Timestamp(start), pd.Timestamp(end), freq="D")
    mean = _mean_temp(days.dayofyear)
    return pd.DataFrame({
        "date":     days,
        "temp_max": mean + 5.0,
        "temp_min": mean - 5.0,
        "humidity": 85.0,
        "rainfall": 3.0,
    })


def _hourly(start, end) -> pd.DataFrame:
    """Hourly rows as the data.py fetchers return them (UTC, DB column names)."""
    hours = pd.date_range(pd.Timestamp(start), pd.Timestamp(end) + pd.Timedelta(hours=23), freq="h", tz="UTC")
    mean = _mean_temp(hours.dayofyear)
    return pd.DataFrame({
        "date":                          hours,
        "atmospheric_temperature":       mean + 5.0 * np.cos(2 * np.pi * (hours.hour - 15) / 24),
        "atmospheric_relative_humidity": 85.0,
        "precipitation":                 0.125,
    })


@dataclass
class FakeThreatModel:
    scientific_name: str
    common_name: str
    definition: dict


# Active between 30 % and 60 % of the year's degree days: mid-season only
MID_SEASON = FakeThreatModel(
    scientific_name="Testus midseasonii",
    common_name="Mid-season test pest",
    definition={
        "bio_params": {"t_base": 5.0, "pheno_frac_lo": 0.30, "pheno_frac_hi": 0.60},
        "fuzzy_rules": [{
            "hum_lo": 60.0, "hum_hi": 100.0, "temp_lo": 5.0, "temp_hi": 35.0,
            "rain_min": 0.0, "risk_level": "high",
        }],
    },
)


class FakeOpenMeteo:
    """Stands in for the data.py fetchers and records what was asked."""

    def __init__(self):
        self.archive_calls = []
        self.forecast_calls = []
        self.archive_error = None

    def archive(self, latitude, longitude, start_date, end_date, **kwargs):
        self.archive_calls.append((latitude, longitude, start_date, end_date, kwargs))
        if self.archive_error:
            raise self.archive_error
        return _hourly(start_date, end_date)

    def forecast(self, latitude, longitude, start_date, end_date, **kwargs):
        self.forecast_calls.append((latitude, longitude, start_date, end_date, kwargs))
        return _hourly(start_date, end_date)


def _assert_every_day(dates, first, last):
    got = pd.to_datetime(pd.Series(dates)).dt.date.tolist()
    expected = [first + i * DAY for i in range((last - first).days + 1)]
    assert got == expected


# ─── fixtures ────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def _empty_season_cache():
    engine._observed_daily_df_cached.cache_clear()
    yield
    engine._observed_daily_df_cached.cache_clear()


@pytest.fixture
def openmeteo(monkeypatch) -> FakeOpenMeteo:
    fake = FakeOpenMeteo()
    monkeypatch.setattr(engine, "fetch_archive_hourly_for_range", fake.archive)
    monkeypatch.setattr(engine, "fetch_forecast_hourly_for_range", fake.forecast)
    return fake


@pytest.fixture
def forecast_start(monkeypatch):
    """Day the fake forecast starts on (default today), for /fc/forecast/."""
    state = {"start": TODAY}

    def fake_forecast_days(latitude, longitude, days_ahead):
        return _daily(state["start"], state["start"] + (days_ahead - 1) * DAY)

    monkeypatch.setattr(endpoint, "_openmeteo_to_daily_df", fake_forecast_days)
    return state


@pytest.fixture
def db() -> MagicMock:
    return MagicMock(spec=Session)


@pytest.fixture
def client(monkeypatch, db, openmeteo, forecast_start) -> TestClient:
    def must_not_store(*args, **kwargs):
        raise AssertionError("weather was stored")

    monkeypatch.setattr(endpoint, "fetch_parcel_by_id", lambda access_token, parcel_id: FC_PARCEL)
    monkeypatch.setattr(endpoint, "_resolve_threat_models", lambda db, ids: [MID_SEASON])
    monkeypatch.setattr(endpoint, "_dedupe_and_store_hourly", must_not_store)
    monkeypatch.setattr(endpoint, "crud", MagicMock())

    app = FastAPI()
    app.include_router(endpoint.router)
    app.dependency_overrides[deps.get_db] = lambda: db
    app.dependency_overrides[deps.get_jwt] = lambda: "token"
    app.dependency_overrides[deps.is_using_gatekeeper] = lambda: None
    with TestClient(app) as c:
        yield c


def _historical_body(from_date, to_date) -> dict:
    return {"parcel_id": "550e8400-e29b-41d4-a716-446655440000",
            "from_date": str(from_date), "to_date": str(to_date)}


FORECAST_BODY = {"parcel_id": "550e8400-e29b-41d4-a716-446655440000", "days_ahead": 7}


# ─── the engine ──────────────────────────────────────────────────────────────

class TestSeasonGate:

    def test_forecast_days_alone_put_a_mid_season_threat_out_of_season(self):
        # The earlier behaviour: degree days counted from the first forecast day,
        # against an annual total extrapolated from those days.
        results = calculate_fuzzy_risk(_daily("2026-07-15", "2026-07-21"), [MID_SEASON])
        assert set(results["risk_class"]) == {"Out of season"}

    def test_year_to_date_keeps_a_mid_season_threat_in_season(self):
        weather = _daily("2025-01-01", "2026-07-21")
        results = calculate_fuzzy_risk(weather, [MID_SEASON], score_from=datetime.date(2026, 7, 15))
        _assert_every_day(results["date"], datetime.date(2026, 7, 15), datetime.date(2026, 7, 21))
        assert "Out of season" not in set(results["risk_class"])
        assert set(results["risk_class"]) == {"High"}

    def test_early_winter_is_still_out_of_season(self):
        weather = _daily("2025-01-01", "2026-12-07")
        results = calculate_fuzzy_risk(weather, [MID_SEASON], score_from=datetime.date(2026, 12, 1))
        assert set(results["risk_class"]) == {"Out of season"}

    def test_without_score_from_every_day_is_scored(self):
        weather = _daily("2026-07-01", "2026-07-10")
        assert len(calculate_fuzzy_risk(weather, [MID_SEASON])) == 10


class TestObservedSeason:

    def test_from_1_january_of_last_year_with_no_day_missing(self, openmeteo):
        observed = _observed_daily_df(LAT, LON, TODAY, YESTERDAY)

        season_before = datetime.date(TODAY.year - 1, 1, 1)
        archive_end = TODAY - 7 * DAY
        assert [c[2:4] for c in openmeteo.archive_calls] == [(season_before, archive_end)]
        # The days the archive does not hold yet come from the forecast API's past days
        assert [c[2:4] for c in openmeteo.forecast_calls] == [(archive_end + DAY, YESTERDAY)]
        _assert_every_day(observed["date"], season_before, YESTERDAY)

    def test_archive_request_asks_only_what_the_engine_reads_and_is_not_kept_on_disk(self, openmeteo):
        _observed_daily_df(LAT, LON, TODAY, YESTERDAY)
        kwargs = openmeteo.archive_calls[0][4]
        assert kwargs["disk_cache"] is False
        assert kwargs["hourly_fields"] == ["temperature_2m", "relative_humidity_2m", "precipitation"]

    def test_a_period_long_past_needs_the_archive_only(self, openmeteo):
        observed = _observed_daily_df(LAT, LON, datetime.date(2024, 6, 1), datetime.date(2024, 6, 30))
        assert [c[2:4] for c in openmeteo.archive_calls] == [(datetime.date(2023, 1, 1), datetime.date(2024, 6, 30))]
        assert openmeteo.forecast_calls == []
        _assert_every_day(observed["date"], datetime.date(2023, 1, 1), datetime.date(2024, 6, 30))

    def test_kept_in_memory_per_location_and_day(self, openmeteo):
        _observed_daily_df(LAT, LON, TODAY, YESTERDAY)
        again = _observed_daily_df(LAT, LON, TODAY, YESTERDAY)
        assert len(openmeteo.archive_calls) == 1
        again.loc[:, "temp_max"] = -99.0  # a caller changing its copy does not touch the cache
        assert (_observed_daily_df(LAT, LON, TODAY, YESTERDAY)["temp_max"] > -99.0).all()

        _observed_daily_df(LAT + 1.0, LON, TODAY, YESTERDAY)
        assert len(openmeteo.archive_calls) == 2

    def test_season_follows_gdd_reset_month(self, openmeteo, monkeypatch):
        monkeypatch.setattr(settings, "GDD_RESET_MONTH", 7)
        _observed_daily_df(LAT, LON, datetime.date(2024, 3, 10), datetime.date(2024, 3, 9))
        assert openmeteo.archive_calls[0][2] == datetime.date(2022, 7, 1)


# ─── /fc/forecast/ ───────────────────────────────────────────────────────────

class TestForecastFc:

    def test_mid_season_forecast_is_not_out_of_season(self, client, openmeteo, forecast_start):
        forecast_start["start"] = datetime.date(2026, 7, 15)
        r = client.post("/fc/forecast/?format=json", json=FORECAST_BODY)
        assert r.status_code == 200, r.text
        rows = r.json()
        assert [row["date"] for row in rows] == [f"2026-07-{d}" for d in range(15, 22)]
        assert all(set(row) == ROW_KEYS for row in rows)
        assert {row["risk_class"] for row in rows} == {"High"}
        # Observed weather from 1 January of the year before, up to the day before the forecast
        assert [c[2:4] for c in openmeteo.archive_calls] == [(datetime.date(2025, 1, 1), datetime.date(2026, 7, 14))]

    def test_every_day_since_1_january_reaches_the_engine_but_only_forecast_days_return(
        self, client, openmeteo, monkeypatch,
    ):
        seen = {}

        def spy(weather_df, threat_models, score_from=None):
            seen["weather"], seen["score_from"] = weather_df, score_from
            return calculate_fuzzy_risk(weather_df, threat_models, score_from=score_from)

        monkeypatch.setattr(endpoint, "calculate_fuzzy_risk", spy)
        r = client.post("/fc/forecast/?format=json", json=FORECAST_BODY)
        assert r.status_code == 200, r.text

        last_day = TODAY + 6 * DAY
        _assert_every_day(seen["weather"]["date"], datetime.date(TODAY.year - 1, 1, 1), last_day)
        assert seen["score_from"] == TODAY
        _assert_every_day([row["date"] for row in r.json()], TODAY, last_day)

    def test_asking_again_the_same_day_does_not_fetch_the_season_again(self, client, openmeteo):
        client.post("/fc/forecast/?format=json", json=FORECAST_BODY)
        client.post("/fc/forecast/?format=json", json={**FORECAST_BODY, "days_ahead": 3})
        assert len(openmeteo.archive_calls) == 1
        assert len(openmeteo.forecast_calls) == 1

    def test_no_forecast_without_the_seasons_weather(self, client, openmeteo):
        # Without the archive the gate would count degree days from the first forecast day and call every
        # threat "Out of season": a wrong answer that looks like a real one. The answer says what happened
        # instead, as /fc/historical/ does.
        openmeteo.archive_error = RuntimeError("archive unavailable")
        r = client.post("/fc/forecast/?format=json", json=FORECAST_BODY)
        assert r.status_code == 502, r.text
        assert "archive" in r.json()["detail"].lower()


# ─── /fc/historical/ ─────────────────────────────────────────────────────────

class TestHistoricalFcValidation:

    @pytest.fixture(autouse=True)
    def _no_lookups(self, client, monkeypatch):
        def must_not_look_up(*args, **kwargs):
            raise AssertionError("dates should have been refused first")

        monkeypatch.setattr(endpoint, "fetch_parcel_by_id", must_not_look_up)

    @pytest.mark.parametrize("to_date", [TODAY, TODAY + 3 * DAY])
    def test_to_date_must_be_in_the_past(self, client, to_date):
        r = client.post("/fc/historical/", json=_historical_body(YESTERDAY - 10 * DAY, to_date))
        assert r.status_code == 400
        assert "to_date" in r.json()["detail"]
        assert str(YESTERDAY) in r.json()["detail"]

    def test_from_date_after_to_date(self, client):
        r = client.post("/fc/historical/", json=_historical_body(YESTERDAY, YESTERDAY - DAY))
        assert r.status_code == 400
        assert "from_date" in r.json()["detail"]

    def test_period_longer_than_92_days(self, client):
        r = client.post("/fc/historical/", json=_historical_body(YESTERDAY - 92 * DAY, YESTERDAY))
        assert r.status_code == 400
        assert "92" in r.json()["detail"] and "93" in r.json()["detail"]

    def test_missing_dates(self, client):
        r = client.post("/fc/historical/", json={"parcel_id": "550e8400-e29b-41d4-a716-446655440000"})
        assert r.status_code == 422


class TestHistoricalFc:

    def test_past_period_has_the_forecast_shape_and_stores_nothing(self, client, openmeteo, db):
        r = client.post("/fc/historical/?format=json",
                        json=_historical_body(datetime.date(2026, 7, 1), datetime.date(2026, 7, 14)))
        assert r.status_code == 200, r.text
        rows = r.json()
        _assert_every_day([row["date"] for row in rows], datetime.date(2026, 7, 1), datetime.date(2026, 7, 14))
        assert all(set(row) == ROW_KEYS for row in rows)
        assert {row["risk_class"] for row in rows} == {"High"}
        assert [c[2:4] for c in openmeteo.archive_calls] == [(datetime.date(2025, 1, 1), datetime.date(2026, 7, 14))]
        assert db.mock_calls == []
        assert endpoint.crud.mock_calls == []

    def test_same_rows_as_the_forecast(self, client, forecast_start):
        forecast_start["start"] = datetime.date(2026, 7, 8)
        forecast = client.post("/fc/forecast/?format=json", json=FORECAST_BODY).json()
        historical = client.post("/fc/historical/?format=json",
                                 json=_historical_body(datetime.date(2026, 7, 8), datetime.date(2026, 7, 14))).json()
        assert [set(row) for row in historical] == [set(row) for row in forecast]
        assert [(row["date"], row["risk_class"]) for row in historical] == \
               [(row["date"], row["risk_class"]) for row in forecast]

    def test_92_days_up_to_yesterday(self, client, openmeteo):
        from_date = YESTERDAY - 91 * DAY
        r = client.post("/fc/historical/?format=json", json=_historical_body(from_date, YESTERDAY))
        assert r.status_code == 200, r.text
        _assert_every_day([row["date"] for row in r.json()], from_date, YESTERDAY)
        # The last days, not yet in the archive, come from the forecast API's past days
        assert [c[2:4] for c in openmeteo.forecast_calls] == [(TODAY - 6 * DAY, YESTERDAY)]

    def test_json_ld_by_default(self, client):
        r = client.post("/fc/historical/", json=_historical_body(datetime.date(2026, 7, 1), datetime.date(2026, 7, 14)))
        assert r.status_code == 200, r.text
        body = r.json()
        assert "@context" in body
        assert len(body["@graph"]) == 1
        assert len(body["@graph"][0]["hasMember"]) == 14

    def test_archive_error(self, client, openmeteo):
        openmeteo.archive_error = RuntimeError("archive unavailable")
        r = client.post("/fc/historical/", json=_historical_body(datetime.date(2026, 7, 1), datetime.date(2026, 7, 14)))
        assert r.status_code == 502
        assert "archive" in r.json()["detail"]

    def test_fc_parcel_not_found(self, client, monkeypatch):
        monkeypatch.setattr(endpoint, "fetch_parcel_by_id", lambda access_token, parcel_id: None)
        r = client.post("/fc/historical/", json=_historical_body(datetime.date(2026, 7, 1), datetime.date(2026, 7, 14)))
        assert r.status_code == 404
        assert "Parcel" in r.json()["detail"]

    def test_no_threat_models(self, client, monkeypatch):
        monkeypatch.setattr(endpoint, "_resolve_threat_models", lambda db, ids: [])
        r = client.post("/fc/historical/", json=_historical_body(datetime.date(2026, 7, 1), datetime.date(2026, 7, 14)))
        assert r.status_code == 404
        assert "threat" in r.json()["detail"].lower()

    def test_gatekeeper_required(self, db, openmeteo, monkeypatch):
        monkeypatch.setattr(settings, "USING_GATEKEEPER", False)
        app = FastAPI()
        app.include_router(endpoint.router)
        app.dependency_overrides[deps.get_db] = lambda: db
        app.dependency_overrides[deps.get_jwt] = lambda: "token"
        with TestClient(app) as c:
            r = c.post("/fc/historical/", json=_historical_body(datetime.date(2026, 7, 1), datetime.date(2026, 7, 14)))
        assert r.status_code == 400
        assert openmeteo.archive_calls == []
