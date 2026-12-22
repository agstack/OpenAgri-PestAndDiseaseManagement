"""Fuzzy risk calculation endpoints.

Replaces the rule-engine risk functions in data.py / tool.py.
"""

from __future__ import annotations

import datetime
import logging
import uuid
from types import SimpleNamespace
from typing import List, Literal, Optional

import pandas as pd
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

import crud
from api import deps
from schemas.fuzzy_risk import (
    FuzzyRiskCalculateRequest,
    FuzzyRiskFetchRequest,
    FuzzyRiskForecastFcRequest,
    FuzzyRiskForecastRequest,
)
from utils.data import (
    _dedupe_and_store_hourly,
    fetch_archive_hourly_for_range,
    fetch_forecast_hourly_for_range,
)
from utils.fcutils import fetch_parcel_by_id, fetch_parcel_lat_lon
from utils.fuzzy_risk import (
    _format_results,
    _hourly_df_to_daily,
    _observed_daily_df,
    _openmeteo_to_daily_df,
    _resolve_threat_models,
    _weather_rows_to_daily_df,
    calculate_fuzzy_risk,
)

router = APIRouter()
logger = logging.getLogger(__name__)

# Longest period /fc/historical/ scores in one request (days, both ends included)
FC_HISTORICAL_MAX_DAYS = 92


class FuzzyRiskHistoricalFcRequest(BaseModel):
    """A Farm Calendar parcel, the risk models (all when left out) and a past period to score."""
    parcel_id:         str               # UUID string from Farm Calendar
    threat_model_ids:  Optional[List[uuid.UUID]] = None
    from_date:         datetime.date     # first day of the period
    to_date:           datetime.date     # last day of the period, yesterday at the latest


@router.post("/calculate/", dependencies=[Depends(deps.get_jwt)])
def calculate_risk(
    req: FuzzyRiskCalculateRequest,
    db: deps.DbSession,
    response_format: Literal["json", "json-ld"] = Query(default="json-ld", alias="format"),
):
    """Historical fuzzy risk from stored weather data."""
    parcel = crud.parcel.get(db=db, id=req.parcel_id)
    if not parcel:
        raise HTTPException(status_code=404, detail="Parcel not found")

    rows = crud.data.get_data_query_by_parcel_id_and_date_interval(
        db=db, parcel_id=req.parcel_id,
        date_from=req.from_date, date_to=req.to_date,
    ).all()
    daily_df = _weather_rows_to_daily_df(rows)
    if daily_df.empty:
        raise HTTPException(status_code=404, detail="No weather data for this parcel and date range")

    threat_models = _resolve_threat_models(db, req.threat_model_ids)
    if not threat_models:
        raise HTTPException(status_code=404, detail="No threat models found")

    results = calculate_fuzzy_risk(daily_df, threat_models)
    return _format_results(results, parcel, response_format)


@router.post("/forecast/", dependencies=[Depends(deps.get_jwt)])
def forecast_risk(
    req: FuzzyRiskForecastRequest,
    db: deps.DbSession,
    response_format: Literal["json", "json-ld"] = Query(default="json-ld", alias="format"),
):
    """Forecast fuzzy risk via OpenMeteo."""
    parcel = crud.parcel.get(db=db, id=req.parcel_id)
    if not parcel:
        raise HTTPException(status_code=404, detail="Parcel not found")

    days = req.days_ahead or 7
    daily_df = _openmeteo_to_daily_df(parcel.latitude, parcel.longitude, days)
    if daily_df.empty:
        raise HTTPException(status_code=502, detail="No forecast data returned from OpenMeteo")

    threat_models = _resolve_threat_models(db, req.threat_model_ids)
    if not threat_models:
        raise HTTPException(status_code=404, detail="No threat models found")

    results = calculate_fuzzy_risk(daily_df, threat_models)
    return _format_results(results, parcel, response_format)


@router.post("/historical/", dependencies=[Depends(deps.get_jwt)])
def historical_fetch_and_calculate(
    req: FuzzyRiskFetchRequest,
    db: deps.DbSession,
    response_format: Literal["json", "json-ld"] = Query(default="json-ld", alias="format"),
):
    """Fetch historical weather from the OpenMeteo archive API for a date range,
    store new rows (dedupe on parcel+date+time), and calculate fuzzy risk."""
    if req.from_date > req.to_date:
        raise HTTPException(status_code=422, detail="from_date must be <= to_date")

    parcel = crud.parcel.get(db=db, id=req.parcel_id)
    if not parcel:
        raise HTTPException(status_code=404, detail="Parcel not found")

    threat_models = _resolve_threat_models(db, req.threat_model_ids)
    if not threat_models:
        raise HTTPException(status_code=404, detail="No threat models found")

    try:
        hourly_df = fetch_archive_hourly_for_range(
            parcel.latitude, parcel.longitude, req.from_date, req.to_date,
        )
    except Exception as e:  # Open-Meteo's client raises its own errors as well as the requests ones
        logger.warning("Open-Meteo archive for parcel %s failed: %s", req.parcel_id, e)
        raise HTTPException(status_code=502, detail=f"OpenMeteo archive error: {e}") from e

    if hourly_df.empty:
        raise HTTPException(status_code=502, detail="No data returned from OpenMeteo archive")

    _dedupe_and_store_hourly(db, hourly_df, req.parcel_id, req.from_date, req.to_date)

    daily_df = _hourly_df_to_daily(hourly_df)
    results  = calculate_fuzzy_risk(daily_df, threat_models)
    return _format_results(results, parcel, response_format)


@router.post("/fc/forecast/", dependencies=[Depends(deps.is_using_gatekeeper)])
def forecast_risk_fc(
    req: FuzzyRiskForecastFcRequest,
    access_token: deps.AccessToken,
    db: deps.DbSession,
    response_format: Literal["json", "json-ld"] = Query(default="json-ld", alias="format"),
):
    """Forecast fuzzy risk via OpenMeteo for a Farm Calendar parcel (UUID-based).

    The phenological gate ("Out of season") counts the degree days since the start
    of the season (1 January by default): the observed weather up to the day before
    the first forecast day comes first, and the previous season's total is the
    annual reference. Only the forecast days are scored and returned.
    """
    parcel_fc = fetch_parcel_by_id(access_token=access_token, parcel_id=req.parcel_id)
    if not parcel_fc:
        raise HTTPException(status_code=404, detail="FC Parcel not found")

    lat, lon = fetch_parcel_lat_lon(parcel_fc)

    days = req.days_ahead or 7
    daily_df = _openmeteo_to_daily_df(lat, lon, days)
    if daily_df.empty:
        raise HTTPException(status_code=502, detail="No forecast data returned from OpenMeteo")

    threat_models = _resolve_threat_models(db, req.threat_model_ids)
    if not threat_models:
        raise HTTPException(status_code=404, detail="No threat models found")

    first_day = pd.Timestamp(daily_df["date"].min()).date()
    try:
        observed_df = _observed_daily_df(lat, lon, first_day, first_day - datetime.timedelta(days=1))
    except Exception as e:  # Open-Meteo's client raises its own errors as well as the requests ones
        # Without the season's weather the gate would count degree days from the first forecast day and call
        # every threat "Out of season", a wrong answer that looks like a real one. Say what happened instead.
        logger.warning("No observed weather for the season gate at (%s, %s): %s", lat, lon, e)
        raise HTTPException(status_code=502, detail=f"OpenMeteo archive error: {e}") from e
    weather_df = pd.concat([observed_df, daily_df], ignore_index=True) if not observed_df.empty else daily_df

    results = calculate_fuzzy_risk(weather_df, threat_models, score_from=first_day)
    parcel_proxy = SimpleNamespace(latitude=lat, longitude=lon)
    return _format_results(results, parcel_proxy, response_format)


@router.post("/fc/historical/", dependencies=[Depends(deps.is_using_gatekeeper)])
def historical_risk_fc(
    req: FuzzyRiskHistoricalFcRequest,
    access_token: deps.AccessToken,
    db: deps.DbSession,
    response_format: Literal["json", "json-ld"] = Query(default="json-ld", alias="format"),
):
    """Fuzzy risk for a past period from observed weather (OpenMeteo archive) for a Farm Calendar parcel (UUID-based).

    Same inputs as /fc/forecast/ with from_date and to_date (to_date yesterday at the
    latest, at most FC_HISTORICAL_MAX_DAYS days) in place of days_ahead, and the same
    response. The phenological gate counts the degree days since the start of the
    season, as /fc/forecast/ does. Nothing is stored, so read-only accounts may use it.
    """
    yesterday = datetime.date.today() - datetime.timedelta(days=1)
    if req.to_date > yesterday:
        raise HTTPException(
            status_code=400,
            detail=f"to_date must be in the past, {yesterday} at the latest; "
                   f"use /fc/forecast/ for today and the days ahead",
        )
    if req.from_date > req.to_date:
        raise HTTPException(status_code=400, detail="from_date must be on or before to_date")
    period_days = (req.to_date - req.from_date).days + 1
    if period_days > FC_HISTORICAL_MAX_DAYS:
        raise HTTPException(
            status_code=400,
            detail=f"The period may be at most {FC_HISTORICAL_MAX_DAYS} days long; "
                   f"from_date to to_date is {period_days} days",
        )

    parcel_fc = fetch_parcel_by_id(access_token=access_token, parcel_id=req.parcel_id)
    if not parcel_fc:
        raise HTTPException(status_code=404, detail="FC Parcel not found")

    lat, lon = fetch_parcel_lat_lon(parcel_fc)

    threat_models = _resolve_threat_models(db, req.threat_model_ids)
    if not threat_models:
        raise HTTPException(status_code=404, detail="No threat models found")

    try:
        weather_df = _observed_daily_df(lat, lon, req.from_date, req.to_date)
    except Exception as e:  # Open-Meteo's client raises its own errors as well as the requests ones
        logger.warning("Open-Meteo archive for (%s, %s) failed: %s", lat, lon, e)
        raise HTTPException(status_code=502, detail=f"OpenMeteo archive error: {e}") from e

    if not (weather_df["date"] >= pd.Timestamp(req.from_date)).any():
        raise HTTPException(status_code=502, detail="No data returned from OpenMeteo archive")

    results = calculate_fuzzy_risk(weather_df, threat_models, score_from=req.from_date)
    parcel_proxy = SimpleNamespace(latitude=lat, longitude=lon)
    return _format_results(results, parcel_proxy, response_format)


@router.post("/forecast-fetch/", dependencies=[Depends(deps.get_jwt)])
def forecast_fetch_and_calculate(
    req: FuzzyRiskFetchRequest,
    db: deps.DbSession,
    response_format: Literal["json", "json-ld"] = Query(default="json-ld", alias="format"),
):
    """Fetch weather from the OpenMeteo forecast API for a date range,
    store new rows (dedupe on parcel+date+time), and calculate fuzzy risk."""
    if req.from_date > req.to_date:
        raise HTTPException(status_code=422, detail="from_date must be <= to_date")

    parcel = crud.parcel.get(db=db, id=req.parcel_id)
    if not parcel:
        raise HTTPException(status_code=404, detail="Parcel not found")

    threat_models = _resolve_threat_models(db, req.threat_model_ids)
    if not threat_models:
        raise HTTPException(status_code=404, detail="No threat models found")

    try:
        hourly_df = fetch_forecast_hourly_for_range(
            parcel.latitude, parcel.longitude, req.from_date, req.to_date,
        )
    except Exception as e:  # Open-Meteo's client raises its own errors as well as the requests ones
        logger.warning("Open-Meteo forecast for parcel %s failed: %s", req.parcel_id, e)
        raise HTTPException(status_code=502, detail=f"OpenMeteo forecast error: {e}") from e

    if hourly_df.empty:
        raise HTTPException(status_code=502, detail="No data returned from OpenMeteo forecast")

    _dedupe_and_store_hourly(db, hourly_df, req.parcel_id, req.from_date, req.to_date)

    daily_df = _hourly_df_to_daily(hourly_df)
    results  = calculate_fuzzy_risk(daily_df, threat_models)
    return _format_results(results, parcel, response_format)
