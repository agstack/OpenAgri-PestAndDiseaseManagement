"""The nightly job that stores the last day's weather from Open-Meteo for the service's own parcels."""

import logging
from datetime import timedelta, datetime

import pandas as pd

import crud
import db.session
from models import Parcel
from schemas import NewCreateData
from utils.data import open_meteo_client

logger = logging.getLogger(__name__)


def get_open_meteo_data():
    """Fetches the last day of hourly weather for every parcel and stores what isn't stored yet.

    Runs at 00:05 (see main.py); a failure is logged and the next run tries again.
    """
    # DB Session
    session = db.session.SessionLocal()

    parcels = session.query(Parcel).all()

    if len(parcels) == 0:
        session.close()
        return

    # Set up the Open-Meteo API client with cache and retry on error
    # Set to 240, in an attempt to solve issue of service failing to fetch data after having worked for ~3 weeks.
    # This: https://github.com/open-meteo/open-meteo/issues/1042 issue was found and examined.
    openmeteo = open_meteo_client(expire_after=240)
    stored = 0

    try:
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": [x.latitude for x in parcels],
            "longitude": [x.longitude for x in parcels],
            "hourly": ["temperature_2m", "relative_humidity_2m", "precipitation", "rain", "surface_pressure",
                       "wind_speed_10m", "soil_temperature_0cm", "soil_temperature_6cm", "soil_temperature_18cm",
                       "soil_temperature_54cm"],
            "past_days": 1
        }
        responses = openmeteo.weather_api(url, params=params)

        for parcel, parcel_db in zip(responses, parcels):
            # Process hourly data. The order of variables needs to be the same as requested.
            hourly = parcel.Hourly()
            hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()
            hourly_relative_humidity_2m = hourly.Variables(1).ValuesAsNumpy()
            hourly_precipitation = hourly.Variables(2).ValuesAsNumpy()
            hourly_rain = hourly.Variables(3).ValuesAsNumpy()
            hourly_surface_pressure = hourly.Variables(4).ValuesAsNumpy()
            hourly_wind_speed_10m = hourly.Variables(5).ValuesAsNumpy()
            hourly_soil_temperature_0cm = hourly.Variables(6).ValuesAsNumpy()
            hourly_soil_temperature_6cm = hourly.Variables(7).ValuesAsNumpy()
            hourly_soil_temperature_18cm = hourly.Variables(8).ValuesAsNumpy()
            hourly_soil_temperature_54cm = hourly.Variables(9).ValuesAsNumpy()

            hourly_data = {
                "date": pd.date_range(
                    start=pd.to_datetime(hourly.Time(), unit="s", utc=False),
                    end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=False),
                    freq=pd.Timedelta(seconds=hourly.Interval()),
                    inclusive="left"
                )
            }

            hourly_data["temperature_2m"] = hourly_temperature_2m
            hourly_data["relative_humidity_2m"] = hourly_relative_humidity_2m
            hourly_data["precipitation"] = hourly_precipitation
            hourly_data["rain"] = hourly_rain
            hourly_data["surface_pressure"] = hourly_surface_pressure
            hourly_data["wind_speed_10m"] = hourly_wind_speed_10m
            hourly_data["soil_temperature_0cm"] = hourly_soil_temperature_0cm
            hourly_data["soil_temperature_6cm"] = hourly_soil_temperature_6cm
            hourly_data["soil_temperature_18cm"] = hourly_soil_temperature_18cm
            hourly_data["soil_temperature_54cm"] = hourly_soil_temperature_54cm

            hourly_dataframe = pd.DataFrame(data=hourly_data)

            hourly_dataframe = hourly_dataframe[(hourly_dataframe["date"] < datetime.today()) & (
                    hourly_dataframe["date"] >= (datetime.today() - timedelta(days=1)))]

            # The api has provided 0 weather datapoints, for some reason, for this parcel, continue as usual for the
            # rest
            if hourly_dataframe.shape[0] == 0:
                continue

            # check whether data already present (to dodge duplicates)
            if crud.data.get_data_by_parcel_id_and_date(db=session, parcel_id=parcel_db.id,
                                                        date=hourly_dataframe.iloc[0]["date"].date(),
                                                        time=hourly_dataframe.iloc[0]["date"].time()):
                continue

            crud.data.batch_insert(
                db=session,
                list_of_data=[
                    NewCreateData(
                        date=x[1].date(),
                        time=x[1].time(),
                        atmospheric_temperature=x[2],
                        atmospheric_relative_humidity=x[3],
                        atmospheric_pressure=x[6],
                        precipitation=x[4],
                        average_wind_speed=x[7],
                        soil_temperature_10cm=x[8],
                        soil_temperature_20cm=x[9],
                        soil_temperature_30cm=x[10],
                        soil_temperature_40cm=x[11]
                    ) for x in hourly_dataframe.itertuples()
                ],
                parcel_id=parcel_db.id
            )
            stored += 1
    except Exception:
        # The job runs unattended: record why it failed (Open-Meteo unreachable, an unexpected answer, the
        # database) and try again at the next run.
        logger.exception("The nightly weather fetch from Open-Meteo failed after %d of %d parcels", stored,
                         len(parcels))
    else:
        logger.info("Nightly weather fetch from Open-Meteo: new data stored for %d of %d parcels.", stored,
                    len(parcels))
    finally:
        openmeteo.session.close()
        session.close()
