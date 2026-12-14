"""Growing degree days: per day, accumulated over a period, and the pest's development stage reached."""

import datetime
from typing import List, Optional

import pandas as pd
from sqlalchemy.orm import Session

import crud
from models import Parcel, Disease
from schemas import GDDResponseChunk, GDDResponse, DiseaseModel
from schemas.provenance import provenance_of

from uuid import uuid4

from utils import context
from .custom_logger import get_logger

logger = get_logger(api_path_name=__name__)


NO_DESCRIPTOR = "No defined descriptor for this amount of gdd"


def daily_degree_days(values: dict, base: float) -> Optional[float]:
    """
    One day's growing degree days, by the simple average method (scripts/gdd.md): the average of the
    day's highest and lowest temperature, minus the base temperature, and never below zero.
    None when either temperature is missing (0 °C is a temperature, not a missing value).
    """
    t_max = values.get("temperature_2m_max")
    t_min = values.get("temperature_2m_min")
    if t_max is None or t_min is None:
        return None
    return max(0.0, (float(t_max) + float(t_min)) / 2 - base)


def stage_descriptor(gdd_points, accumulated_gdd: float) -> str:
    """The stage whose interval [start, end) holds the accumulated degree days (the last one, if several do)."""
    descriptor = NO_DESCRIPTOR
    for interval in gdd_points:
        if interval.start <= accumulated_gdd < interval.end:
            descriptor = interval.descriptor
    return descriptor

def calculate_gdd(db: Session, parcel: Parcel, disease_models: List[Disease],
                  start: datetime.date, end: datetime.date):
    """Degree days per day for each pest over a period, from the weather stored for the parcel, as JSON-LD.

    None when there is no temperature to count.
    """
    # SQL query for the data
    data_db = crud.data.get_data_query_by_parcel_id_and_date_interval(db=db, parcel_id=parcel.id,
                                                                      date_from=start, date_to=end)

    df = pd.read_sql(sql=data_db.statement, con=db.connection(), parse_dates={"date": "%Y-%m-%d"})

    # Release the DB connection now — everything below is pure pandas/Python
    # work on already-fetched data plus already eager-loaded disease_model
    # attributes (gdd_points). Holding the connection through that work keeps
    # it checked out from the pool for the entire GIL-bound computation below,
    # which is what actually exhausts the pool under concurrent load (proven
    # live: the pool fills almost instantly on the cheap query above, then
    # stays pinned at max for tens of seconds while requests wait their GIL
    # turn to run this computation — not because the query itself is slow).
    db.close()

    df['datetime'] = pd.to_datetime(df['date'].astype(str) + ' ' + df['time'].astype(str))

    # swap cols
    cols = df.columns.tolist()
    cols = cols[-1:] + cols[:-1]
    df = df[cols]

    df = df.drop(["date", "time", "id"], axis=1)
    df = df.drop(["atmospheric_temperature_daily_min", "atmospheric_temperature_daily_max",
                  "atmospheric_temperature_daily_average",
                  "atmospheric_relative_humidity", "atmospheric_pressure", "precipitation", "average_wind_speed",
                  "wind_direction",
                  "wind_gust", "leaf_relative_humidity", "leaf_temperature", "leaf_wetness", "soil_temperature_10cm",
                  "soil_temperature_20cm",
                  "soil_temperature_30cm", "soil_temperature_40cm", "soil_temperature_50cm", "soil_temperature_60cm",
                  "solar_irradiance_copernicus",
                  "parcel_id"], axis=1)

    # Each day's highest and lowest reading, so this tool counts degree days the same way as the
    # model endpoint (daily_degree_days): the average of the two, minus the base, never below zero.
    try:
        daily = df.resample("1D", on="datetime")["atmospheric_temperature"].agg(["max", "min"])
    except (AttributeError, KeyError) as ae:
        logger.warning(ae)
        return None

    graph = []

    for disease_model in disease_models:

        gdd_values = []
        acc_value = 0.0

        for row in daily.itertuples():
            date = row.Index.date()
            if pd.isna(row.max) or pd.isna(row.min):
                continue    # a day without readings adds nothing

            gdd_to_add = daily_degree_days(
                {"temperature_2m_max": row.max, "temperature_2m_min": row.min}, disease_model.base_gdd
            )
            acc_value += gdd_to_add

            gdd_values.append(
                GDDResponseChunk(
                    date=date,
                    gdd_value=round(gdd_to_add),
                    accumulated_gdd=round(acc_value),
                    descriptor=stage_descriptor(disease_model.gdd_points, acc_value)
                )
            )

        has_member_list = []

        for gdv in gdd_values:
            some_uuid = uuid4()
            has_member_list.append(
                {
                    "@id": "urn:openagri:accumulatedGDD1:obs5:{}".format(some_uuid),
                    "@type": "Observation",
                    "phenomenonTime": "{}".format(str(gdv.date)),
                    "hasResult": {
                        "@id": "urn:openagri:accumulatedGGD1:obs4:result:{}".format(some_uuid),
                        "@type": "QuantityValue",
                        "hasValue": "{}".format(gdv.accumulated_gdd),
                        "unit": "http://qudt.org/vocab/unit/DEG_C"
                    },
                    "descriptor": "{}".format(gdv.descriptor)
                }
            )

        some_uuid = uuid4()

        graph.append(
            [
                {
                    "@id": "urn:openagri:growingDegreeDaysForPestCalculation:{}".format(some_uuid),
                    "@type": "ObservationCollection",
                    "description": "The growing degree days calculation for a specific pest during a year, which is "
                                   "the cumulative daily average temperature above the pest's base temperature.",
                    "observedProperty": {
                        "@id": "urn:openagri:growingDegreeDays:op:{}".format(some_uuid),
                        "@type": ["ObservableProperty", "Temperature"],
                    },
                    "hasFeatureOfInterest": {
                        "@id": "urn:openagri:agriPest:foi:{}".format(some_uuid),
                        "@type": ["FeatureOfInterest", "AgriPest"],
                        "name": "{}".format(disease_model.name),
                        "description": "{}".format(disease_model.description),
                        "eppoConcept": "{}".format(disease_model.eppo_code),
                        "hasBaseGrowingDegree": "{}".format(disease_model.base_gdd)
                    },
                    "hasMember": has_member_list
                }
            ]
        )

    final_response = {
        "@context": context,
        "@graph": graph
    }

    return final_response


def calculate_gdd_wd(
        disease_models: List[Disease],
        weather_data: dict
):
    """Degree days per day for each pest from the Weather service's daily data, as JSON-LD.

    A day without both temperatures ends the series.
    """
    graph = []

    for disease_model in disease_models:
        gdd_values = []
        accumulated_gdd = 0

        for day in weather_data["data"]:

            date = day["date"]
            gdd_to_add = daily_degree_days(day["values"], disease_model.base_gdd)
            if gdd_to_add is None:
                break

            accumulated_gdd += gdd_to_add
            descriptor = stage_descriptor(disease_model.gdd_points, accumulated_gdd)

            gdd_values.append(
                GDDResponseChunk(
                    date=date,
                    gdd_value=round(gdd_to_add),
                    accumulated_gdd=round(accumulated_gdd),
                    descriptor=descriptor
                )
            )

        has_member_list = []

        for gdv in gdd_values:
            some_uuid = uuid4()
            has_member_list.append(
                {
                    "@id": "urn:openagri:accumulatedGDD1:obs5:{}".format(some_uuid),
                    "@type": "Observation",
                    "phenomenonTime": "{}".format(str(gdv.date)),
                    "hasResult": {
                        "@id": "urn:openagri:accumulatedGGD1:obs4:result:{}".format(some_uuid),
                        "@type": "QuantityValue",
                        "hasValue": "{}".format(gdv.accumulated_gdd),
                        "unit": "http://qudt.org/vocab/unit/DEG_C"
                    },
                    "descriptor": "{}".format(gdv.descriptor)
                }
            )

        some_uuid = uuid4()

        graph.append(
            [
                {
                    "@id": "urn:openagri:growingDegreeDaysForPestCalculation:{}".format(some_uuid),
                    "@type": "ObservationCollection",
                    "description": "The growing degree days calculation for a specific pest during a year, which is "
                                   "the cumulative daily average temperature above the pest's base temperature.",
                    "observedProperty": {
                        "@id": "urn:openagri:growingDegreeDays:op:{}".format(some_uuid),
                        "@type": ["ObservableProperty", "Temperature"],
                    },
                    "hasFeatureOfInterest": {
                        "@id": "urn:openagri:agriPest:foi:{}".format(some_uuid),
                        "@type": ["FeatureOfInterest", "AgriPest"],
                        "name": "{}".format(disease_model.name),
                        "description": "{}".format(disease_model.description),
                        "eppoConcept": "{}".format(disease_model.eppo_code),
                        "hasBaseGrowingDegree": "{}".format(disease_model.base_gdd)
                    },
                    "hasMember": has_member_list
                }
            ]
        )

    final_response = {
        "@context": context,
        "@graph": graph,
        "@models": disease_models
    }

    return final_response

def calculate_base(
        disease_models: List[Disease],
        weather_data: dict
):
    """The same as calculate_gdd_wd, as plain JSON (GDDResponse)."""
    response_value = []

    for disease_model in disease_models:
        gdd_values = []
        accumulated_gdd = 0

        for day in weather_data["data"]:

            date = day["date"]
            gdd_to_add = daily_degree_days(day["values"], disease_model.base_gdd)
            if gdd_to_add is None:
                break

            accumulated_gdd += gdd_to_add
            descriptor = stage_descriptor(disease_model.gdd_points, accumulated_gdd)

            gdd_values.append(
                GDDResponseChunk(
                    date=date,
                    gdd_value=round(gdd_to_add),
                    accumulated_gdd=round(accumulated_gdd),
                    descriptor=descriptor
                )
            )

        response_value.append(
            DiseaseModel(
                **provenance_of(disease_model),
                name=disease_model.name,
                eppo_code=disease_model.eppo_code,
                base_gdd=disease_model.base_gdd,
                description=disease_model.description,
                gdd_points=disease_model.gdd_points,
                gdd_values=gdd_values
            )
        )

    return GDDResponse(models=response_value)
