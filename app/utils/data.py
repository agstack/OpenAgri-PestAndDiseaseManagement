"""Weather from Open-Meteo for the service's parcels: fetching, converting to tables, and storing without duplicates."""

import datetime
from datetime import timedelta

import openmeteo_requests
import pandas as pd
import requests_cache
from retry_requests import retry
from sqlalchemy.orm import Session

import crud
from core.config import OPEN_METEO_TIMEOUT_SECONDS
from models import Data, Parcel
from schemas import NewCreateData


class _TimedCachedSession(requests_cache.CachedSession):
    """The on-disk request cache, with a time limit on every call that goes out."""

    def request(self, *args, **kwargs):
        """Sends the request with the Open-Meteo time limit unless the caller gives another."""
        kwargs.setdefault("timeout", OPEN_METEO_TIMEOUT_SECONDS)
        return super().request(*args, **kwargs)


def open_meteo_client(expire_after: int, retries: int = 5) -> openmeteo_requests.Client:
    """An Open-Meteo client that caches answers in .cache for expire_after seconds (-1: for good), asks again
    up to `retries` times after a failure, and gives up on a call after OPEN_METEO_TIMEOUT_SECONDS."""
    session = _TimedCachedSession(".cache", expire_after=expire_after)
    return openmeteo_requests.Client(session=retry(session, retries=retries, backoff_factor=0.2))


def fetch_historical_data_for_parcel(db: Session, parcel: Parcel):

    """Stores the parcel's hourly weather of the past year (up to two days ago) from the Open-Meteo archive."""
    # Set up the Open-Meteo API client with cache and retry on error
    openmeteo = open_meteo_client(expire_after=-1)

    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": "{}".format(parcel.latitude),
        "longitude": "{}".format(parcel.longitude),
        "start_date": "{}".format((datetime.datetime.now() - timedelta(days=365)).date().strftime("%Y-%m-%d")),
        "end_date": "{}".format((datetime.datetime.now() - timedelta(days=2)).date().strftime("%Y-%m-%d")),
        "hourly": ["temperature_2m", "relative_humidity_2m", "precipitation", "surface_pressure", "wind_speed_10m",
                   "soil_temperature_0_to_7cm", "soil_temperature_7_to_28cm", "soil_temperature_28_to_100cm",
                   "soil_temperature_100_to_255cm"],
        "timezone": "auto",
        "elevation": "NaN"
        }
    responses = openmeteo.weather_api(url, params=params)

    # Process hourly data. The order of variables needs to be the same as requested.
    hourly = responses[0].Hourly()
    hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()
    hourly_relative_humidity_2m = hourly.Variables(1).ValuesAsNumpy()
    hourly_precipitation = hourly.Variables(2).ValuesAsNumpy()
    hourly_surface_pressure = hourly.Variables(3).ValuesAsNumpy()
    hourly_wind_speed_10m = hourly.Variables(4).ValuesAsNumpy()
    hourly_soil_temperature_0_to_7cm = hourly.Variables(5).ValuesAsNumpy()
    hourly_soil_temperature_7_to_28cm = hourly.Variables(6).ValuesAsNumpy()
    hourly_soil_temperature_28_to_100cm = hourly.Variables(7).ValuesAsNumpy()
    hourly_soil_temperature_100_to_255cm = hourly.Variables(8).ValuesAsNumpy()

    hourly_data = {"date": pd.date_range(
        start=pd.to_datetime(hourly.Time(), unit="s", utc=True),
        end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=True),
        freq=pd.Timedelta(seconds=hourly.Interval()),
        inclusive="left"
    )}

    hourly_data["temperature_2m"] = hourly_temperature_2m
    hourly_data["relative_humidity_2m"] = hourly_relative_humidity_2m
    hourly_data["precipitation"] = hourly_precipitation
    hourly_data["surface_pressure"] = hourly_surface_pressure
    hourly_data["wind_speed_10m"] = hourly_wind_speed_10m
    hourly_data["soil_temperature_0_to_7cm"] = hourly_soil_temperature_0_to_7cm
    hourly_data["soil_temperature_7_to_28cm"] = hourly_soil_temperature_7_to_28cm
    hourly_data["soil_temperature_28_to_100cm"] = hourly_soil_temperature_28_to_100cm
    hourly_data["soil_temperature_100_to_255cm"] = hourly_soil_temperature_100_to_255cm

    hourly_dataframe = pd.DataFrame(data=hourly_data)

    hourly_dataframe["date"] = hourly_dataframe["date"].astype(str)

    crud.data.batch_insert(
        db=db,
        list_of_data=[
            NewCreateData(
                date=x[1].split(" ")[0],
                time=x[1].split(" ")[1],
                atmospheric_temperature=x[2],
                atmospheric_relative_humidity=x[3],
                precipitation=x[4],
                atmospheric_pressure=x[5],
                average_wind_speed=x[6],
                soil_temperature_10cm=x[7],
                soil_temperature_20cm=x[8],
                soil_temperature_30cm=x[9],
                soil_temperature_40cm=x[10]
            ) for x in hourly_dataframe.itertuples()
        ],
        parcel_id=parcel.id
    )

    openmeteo.session.close()
    return


# Param values like past_days and forecast_days should be checked before calling this function
# Besides fetching the forecast data, this function also converts it into a pandas dataframe
def fetch_forecast_data_for_parcel(
    latitude: float,
    longitude: float,
    hourly_fields: list,
    past_days: int,
    forecast_days: int,
):
    """Open-Meteo's hourly forecast (with past days) of the given variables as a table, one column per variable."""
    openmeteo = open_meteo_client(expire_after=3600)

    url = "https://api.open-meteo.com/v1/forecast"

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": hourly_fields,
        "past_days": past_days,
        "forecast_days": forecast_days,
    }

    responses = openmeteo.weather_api(url, params=params)
    response = responses[0]
    hourly = response.Hourly()

    data_dict = {}
    field_count = 0
    for field in hourly_fields:
        data_dict[field] = hourly.Variables(field_count).ValuesAsNumpy()
        field_count += 1

    hourly_data = {
        "date": pd.date_range(
            start=pd.to_datetime(hourly.Time(), unit="s", utc=True),
            end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=True),
            freq=pd.Timedelta(seconds=hourly.Interval()),
            inclusive="left",
        )
    }

    for k, v in data_dict.items():
        hourly_data[k] = v

    hourly_dataframe = pd.DataFrame(data=hourly_data)

    return hourly_dataframe


# OpenMeteo variable name → DB Data column name
_OPENMETEO_TO_DB_COLUMNS = {
    "temperature_2m":                "atmospheric_temperature",
    "relative_humidity_2m":          "atmospheric_relative_humidity",
    "precipitation":                 "precipitation",
    "surface_pressure":              "atmospheric_pressure",
    "wind_speed_10m":                "average_wind_speed",
    "soil_temperature_0_to_7cm":     "soil_temperature_10cm",
    "soil_temperature_7_to_28cm":    "soil_temperature_20cm",
    "soil_temperature_28_to_100cm":  "soil_temperature_30cm",
    "soil_temperature_100_to_255cm": "soil_temperature_40cm",
}

_FULL_HOURLY_FIELDS = list(_OPENMETEO_TO_DB_COLUMNS.keys())


def _openmeteo_response_to_dataframe(hourly, fields: list) -> pd.DataFrame:
    """Convert an OpenMeteo hourly response object to a DataFrame with DB column names."""
    data = {
        "date": pd.date_range(
            start=pd.to_datetime(hourly.Time(),    unit="s", utc=True),
            end=pd.to_datetime(hourly.TimeEnd(),   unit="s", utc=True),
            freq=pd.Timedelta(seconds=hourly.Interval()),
            inclusive="left",
        )
    }
    for i, field in enumerate(fields):
        db_col = _OPENMETEO_TO_DB_COLUMNS.get(field, field)
        data[db_col] = hourly.Variables(i).ValuesAsNumpy()
    return pd.DataFrame(data=data)


def fetch_archive_hourly_for_range(
    latitude: float,
    longitude: float,
    start_date: datetime.date,
    end_date: datetime.date,
    hourly_fields: list | None = None,
    disk_cache: bool = True,
) -> pd.DataFrame:
    """Fetch hourly data from the OpenMeteo archive API for an arbitrary date range.

    Columns are renamed to match the DB Data model (atmospheric_temperature, etc.).
    hourly_fields: OpenMeteo variables to request (default: every one the Data model stores).
    disk_cache:    keep the response in the on-disk request cache, which never expires.
                   Turn it off for ranges that move with the date, as each day would
                   otherwise add another entry to the cache file.
    """
    fields        = hourly_fields or _FULL_HOURLY_FIELDS
    if disk_cache:
        openmeteo = open_meteo_client(expire_after=-1)
    else:
        # retry_requests' own session, which gives up on a call after 5 seconds
        openmeteo = openmeteo_requests.Client(session=retry(None, retries=5, backoff_factor=0.2))

    try:
        responses = openmeteo.weather_api(
            "https://archive-api.open-meteo.com/v1/archive",
            params={
                "latitude":   latitude,
                "longitude":  longitude,
                "start_date": start_date.strftime("%Y-%m-%d"),
                "end_date":   end_date.strftime("%Y-%m-%d"),
                "hourly":     fields,
                "timezone":   "auto",
            },
        )
    finally:
        openmeteo.session.close()

    return _openmeteo_response_to_dataframe(responses[0].Hourly(), fields)


def fetch_forecast_hourly_for_range(
    latitude: float,
    longitude: float,
    start_date: datetime.date,
    end_date: datetime.date,
    hourly_fields: list | None = None,
) -> pd.DataFrame:
    """Fetch hourly data from the OpenMeteo forecast API for the given date range.

    past_days and forecast_days are derived from the range vs today.
    Returned DataFrame is filtered to [start_date, end_date] and uses DB column names.
    hourly_fields: OpenMeteo variables to request (default: every one the Data model stores).
    """
    today        = datetime.datetime.now().date()
    past_days    = max(0, (today - start_date).days)
    forecast_days = max(1, (end_date - today).days + 1)  # forecast_days is 1-based and required
    fields       = hourly_fields or _FULL_HOURLY_FIELDS

    openmeteo = open_meteo_client(expire_after=3600)

    try:
        responses = openmeteo.weather_api(
            "https://api.open-meteo.com/v1/forecast",
            params={
                "latitude":      latitude,
                "longitude":     longitude,
                "hourly":        fields,
                "past_days":     past_days,
                "forecast_days": forecast_days,
                "timezone":      "auto",
            },
        )
    finally:
        openmeteo.session.close()

    df = _openmeteo_response_to_dataframe(responses[0].Hourly(), fields)
    # Clip to requested range
    mask = (df["date"].dt.date >= start_date) & (df["date"].dt.date <= end_date)
    return df[mask].reset_index(drop=True)


def _dedupe_and_store_hourly(
    db: Session,
    hourly_df: pd.DataFrame,
    parcel_id: int,
    from_date: datetime.date,
    to_date:   datetime.date,
) -> int:
    """Insert hourly rows for the parcel, skipping any that already exist for the same (date, time).

    Returns the count of rows inserted.
    """
    if hourly_df.empty:
        return 0

    existing = db.query(Data.date, Data.time).filter(
        Data.parcel_id == parcel_id,
        Data.date.between(from_date, to_date),
    ).all()
    existing_keys = {(row.date, row.time) for row in existing}

    records: list[NewCreateData] = []
    for row in hourly_df.itertuples(index=False):
        ts = row.date
        if hasattr(ts, "to_pydatetime"):
            ts = ts.to_pydatetime()
        d = ts.date()
        t = ts.time().replace(tzinfo=None)
        if (d, t) in existing_keys:
            continue

        def _f(v):
            return None if pd.isna(v) else float(v)

        records.append(NewCreateData(
            date=d,
            time=t,
            atmospheric_temperature       = _f(getattr(row, "atmospheric_temperature",       float("nan"))),
            atmospheric_relative_humidity = _f(getattr(row, "atmospheric_relative_humidity", float("nan"))),
            atmospheric_pressure          = _f(getattr(row, "atmospheric_pressure",          float("nan"))),
            precipitation                 = _f(getattr(row, "precipitation",                 float("nan"))),
            average_wind_speed            = _f(getattr(row, "average_wind_speed",            float("nan"))),
            soil_temperature_10cm         = _f(getattr(row, "soil_temperature_10cm",         float("nan"))),
            soil_temperature_20cm         = _f(getattr(row, "soil_temperature_20cm",         float("nan"))),
            soil_temperature_30cm         = _f(getattr(row, "soil_temperature_30cm",         float("nan"))),
            soil_temperature_40cm         = _f(getattr(row, "soil_temperature_40cm",         float("nan"))),
        ))

    if not records:
        return 0
    crud.data.batch_insert(db=db, list_of_data=records, parcel_id=parcel_id)
    return len(records)
