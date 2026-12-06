"""
Where PDM looks up the weather for a Farm Calendar parcel.

Farm Calendar boundaries are WKT, longitude first. A parcel near Athens is stored as
"POLYGON ((23.72833467 38.30924716, ...))" with latitude 38.31 and longitude 23.73.
"""
import datetime
import uuid
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from api import deps
from app.api.api_v1.endpoints.model import router as model_router
from utils.fcutils import fetch_parcel_lat_lon

ATHENS_WKT = (
    "POLYGON ((23.72833467 38.30924716, 23.73033467 38.30924716, 23.73033467 38.31124716, "
    "23.72833467 38.31124716, 23.72833467 38.30924716))"
)


def fc_parcel(lat=None, long=None, wkt=ATHENS_WKT):
    """A parcel as Farm Calendar returns it (only the fields PDM reads)."""
    return {
        "hasGeometry": {"@type": "Geometry", "asWKT": wkt},
        "location": {"@type": "Point", "lat": lat, "long": long},
    }


class TestFetchParcelLatLon:

    def test_centroid_of_boundary_is_returned_as_latitude_then_longitude(self):
        lat, lon = fetch_parcel_lat_lon(fc_parcel())
        assert lat == pytest.approx(38.31024716)
        assert lon == pytest.approx(23.72933467)

    def test_stored_location_is_used_when_present(self):
        assert fetch_parcel_lat_lon(fc_parcel(lat=38.31, long=23.73)) == (38.31, 23.73)


class TestWeatherIsLookedUpAtTheParcel:

    @pytest.fixture
    def client(self) -> TestClient:
        app = FastAPI()
        app.include_router(model_router)
        app.dependency_overrides[deps.get_db] = lambda: MagicMock(spec=Session)
        app.dependency_overrides[deps.get_jwt] = lambda: "token"
        app.dependency_overrides[deps.is_using_gatekeeper] = lambda: None
        with TestClient(app) as c:
            yield c

    def test_gdd_for_parcel_without_stored_location(self, client, mocker):
        module = "app.api.api_v1.endpoints.model"
        mocker.patch(f"{module}.fetch_parcel_by_id", return_value=fc_parcel())
        weather = mocker.patch(f"{module}.fetch_weather_data", return_value={"data": []})
        mocker.patch(f"{module}.crud")
        mocker.patch(f"{module}.calculate_base", return_value={})

        yesterday = datetime.date.today() - datetime.timedelta(days=1)
        r = client.get(f"/{uuid.uuid4()}/gdd/", params={
            "parcel_id": "p1", "from_date": str(yesterday - datetime.timedelta(days=7)),
            "to_date": str(yesterday), "formatting": "JSON",
        })

        assert r.status_code == 200, r.text
        kwargs = weather.call_args.kwargs
        assert kwargs["latitude"] == pytest.approx(38.31, abs=0.01)
        assert kwargs["longitude"] == pytest.approx(23.73, abs=0.01)
