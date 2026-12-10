"""Weather from the Weather service (through GateKeeper, or directly in an offline installation), and
the risk index computed from it.
"""

import datetime
import uuid
from typing import Optional

import pandas
from fastapi import HTTPException

import utils

from core import settings
from enum import Enum
from utils.gatekeeper_client import GatekeeperClient
from utils.weather_service_client import WeatherServiceClient
from utils.rule_ops import NO_RULE_LEVEL, rule_mask

import pandas as pd


class TimeUnit(Enum):
    """Whether weather history is asked for per hour or per day."""
    HOURLY = "hourly"
    DAILY = "daily"

openmeteo_friendly_variables = {
    "atmospheric_temperature": "temperature_2m",
    "atmospheric_relative_humidity" : "relative_humidity_2m",
    "precipitation": "precipitation",
    "atmospheric_pressure": "surface_pressure",
    "average_wind_speed": "wind_speed_10m",
    "soil_temperature_10cm": "soil_temperature_0_to_7cm",
    "soil_temperature_20cm": "soil_temperature_7_to_28cm",
    "soil_temperature_30cm": "soil_temperature_28_to_100cm",
    "soil_temperature_40cm": "soil_temperature_100_to_255cm"
}

openweathermap_friendly_variables = {
    "timestamp": "timestamp",
    "ambient_humidity": "atmospheric_relative_humidity",
    "ambient_temperature": "atmospheric_temperature",
    "wind_speed": "average_wind_speed",
    "precipitation": "precipitation"
}

def fetch_weather_data(
        latitude: float,
        longitude: float,
        start_date: datetime.date,
        end_date: datetime.date,
        variables: list,
        access_token: str,
        radius_km: int = 10,
        how_often: TimeUnit = TimeUnit.DAILY
) -> dict:
    """Past weather of the Weather service through GateKeeper for a location and period."""
    client = GatekeeperClient(str(settings.GATEKEEPER_BASE_URL))
    return client.get_weather_history(
        access_token=access_token,
        lat=latitude,
        lon=longitude,
        start_date=start_date,
        end_date=end_date,
        variables=variables,
        radius_km=radius_km,
        how_often=how_often.value,
    )


def fetch_weather_service_forecast_weather_data(
    latitude: float,
    longitude: float,
    access_token: Optional[str] = None,
):
    """The Weather service's 5-day forecast through GateKeeper, as a table with one column per variable."""
    client = GatekeeperClient(str(settings.GATEKEEPER_BASE_URL))
    raw = client.get_weather_forecast(access_token=access_token, lat=latitude, lon=longitude)
    return convert_weather_service_forecast_weather_data_to_dataframe(raw)


def fetch_weather_service_history_weather_data_offline(
    latitude: float,
    longitude: float,
    start_date,
    end_date,
    variables: list,
):
    """Past hourly weather straight from the Weather service (offline installation), as a table; 500 when
    WEATHER_SERVICE_BASE_URL isn't set.
    """
    if settings.WEATHER_SERVICE_BASE_URL is None:
        raise HTTPException(
            status_code=500,
            detail="WEATHER_SERVICE_BASE_URL is not configured for offline deployment."
        )
    client = WeatherServiceClient(str(settings.WEATHER_SERVICE_BASE_URL))
    raw = client.get_hourly_history(
        lat=latitude,
        lon=longitude,
        start_date=start_date,
        end_date=end_date,
        variables=variables,
    )
    return convert_weather_service_history_weather_data_to_dataframe(raw)


def convert_weather_service_history_weather_data_to_dataframe(response_json: dict):
    """The Weather service's history answer as a table with the service's variable names; 400 when it has no data."""
    openmeteo_to_openagri = {v: k for k, v in openmeteo_friendly_variables.items()}
    rows = []
    for obs in response_json.get("data", []):
        row = {"timestamp": obs["timestamp"]}
        for var, val in obs.get("values", {}).items():
            openagri_name = openmeteo_to_openagri.get(var)
            if openagri_name:
                row[openagri_name] = val
        rows.append(row)

    df = pd.DataFrame(rows)
    if df.empty or "timestamp" not in df.columns:
        raise HTTPException(
            status_code=400,
            detail="Weather service returned no history data"
        )
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    return df


def convert_weather_service_forecast_weather_data_to_dataframe(json_data: list):
    """The Weather service's forecast answer as a table, one column per measurement; 400 when it has no data."""
    df = pd.json_normalize(json_data)
    if df.empty or "timestamp" not in df.columns:
        raise HTTPException(
            status_code=400,
            detail="Weather service returned no forecast data"
        )
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df_pivoted = df.pivot(index="timestamp", columns="measurement_type", values="value")
    df_pivoted.columns.name = None
    df_pivoted.reset_index(inplace=True)
    return df_pivoted


def calculate_risk_index_forecast_wd(
    df: pandas.DataFrame,
    parcel,
    pest_models: list,
    formatting: str = "JSON-LD",
):
    """Risk per time step for each pest model from a Weather service table, as JSON-LD or plain JSON."""
    reverse_dict = {v: k for k, v in openweathermap_friendly_variables.items()}
    df.rename(columns=reverse_dict, inplace=True)

    owm_valid = df.columns.intersection(openweathermap_friendly_variables.keys())
    df_owm = df[owm_valid].rename(columns=openweathermap_friendly_variables)

    owm_covered_openagri = set(openweathermap_friendly_variables.values())
    extra_openagri = set(openmeteo_friendly_variables.keys()) - owm_covered_openagri
    extra_cols = df.columns.intersection(extra_openagri)
    df = pd.concat([df_owm, df[extra_cols]], axis=1)

    for pm in pest_models:
        risks_for_current_pm = [NO_RULE_LEVEL] * df.shape[0]

        for rule in pm.rules:
            # A rule without conditions can't say when it applies (it used to crash this calculation).
            if not rule.conditions:
                continue
            mask = rule_mask(df, rule.conditions)

            risks_for_current_pm = [
                rule.probability_value if x else y
                for x, y in zip(mask, risks_for_current_pm)
            ]

        df["{}".format(pm.name)] = risks_for_current_pm

    if formatting == "JSON":
        models = []
        for pm in pest_models:
            observations = [
                {
                    "timestamp": "{}".format(str(date).replace(" ", "T")),
                    "risk": "{}".format(risk),
                }
                for date, risk in zip(df["timestamp"], df["{}".format(pm.name)])
            ]
            models.append(
                {
                    "name": pm.name,
                    "location": {
                        "lat": parcel["location"]["lat"],
                        "lon": parcel["location"]["long"],
                    },
                    "observations": observations,
                }
            )
        return {
            "result_time": datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
            "models": models,
        }

    context = utils.context

    graph = []

    for pm in pest_models:

        calculated_risks = []
        for date, risk in zip(df["timestamp"], df["{}".format(pm.name)]):
            calculated_risks.append(
                {
                    "@id": "urn:openagri:pestInfectationRisk:obs2:{}".format(
                        uuid.uuid4()
                    ),
                    "@type": ["Observation", "PestInfestationRisk"],
                    "phenomenonTime": "{}".format(str(date).replace(" ", "T")),
                    "hasSimpleResult": "{}".format(risk),
                }
            )

        graph_element = {
            "@id": "urn:openagri:pestInfectationRisk:{}".format(uuid.uuid4()),
            "@type": ["ObservationCollection"],
            "description": "{} pest infectation risk forecast in x ".format(pm.name),
            "observedProperty": {
                "@id": "urn:openagri:pestInfectationRisk:op:{}".format(uuid.uuid4()),
                "@type": ["ObservableProperty", "PestInfection"],
                "name": "UNCINE pest infection",
                "hasAgriPest": {
                    "@id": "urn:openagri:pest:UNCINE",
                    "@type": "AgriPest",
                    "name": "UNCINE",
                    "description": "Uncinula necator (syn. Erysiphe necator) is a fungus that causes powdery mildew "
                                   "of grape. It is a common pathogen of Vitis species, including the wine grape, "
                                   "Vitis vinifera",
                    "eppoConcept": "https://gd.eppo.int/taxon/UNCINE",
                },
            },
            "madeBySensor": {
                "@id": "urn:openagri:pestInfectationRisk:model:{}".format(uuid.uuid4()),
                "@type": ["Sensor", "AIPestDetectionModel"],
                "name": "AI pest detaction model xyz",
            },
            "hasFeatureOfInterest": {
                "@id": "urn:openagri:pestInfectationRisk:foi:{}".format(uuid.uuid4()),
                "@type": ["FeatureOfInterest", "Point"],
                "long": "{}".format(parcel["location"]["long"]),
                "lat": "{}".format(parcel["location"]["lat"]),
            },
            "basedOnWeatherDataset": {
                "@id": "urn:openagri:weatherDataset:{}".format(parcel["@id"]),
                "@type": "WeatherDataset",
                "name": "parcel_name_tba",
            },
            "resultTime": "{}".format(
                datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
            ),
            "hasMember": calculated_risks,
        }

        graph.append(graph_element)

    doc = {"@context": context, "@graph": graph}

    return doc
