"""Two repairs of the 22 December audit: the crop and risk-model lists return the whole catalogue, with the
same limit the calculation reads it with, and a unit without an Open-Meteo name no longer makes the
risk-index routes fail with a server error."""
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from api import deps
from app.api.api_v1.endpoints import model as model_endpoint
from app.api.api_v1.endpoints.crop import router as crop_router
from app.api.api_v1.endpoints.threat_model import router as threat_model_router
from crud import CATALOGUE_LIMIT


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(crop_router, prefix="/crop")
    app.include_router(threat_model_router, prefix="/threat-model")
    app.dependency_overrides[deps.get_db] = lambda: MagicMock(spec=Session)
    app.dependency_overrides[deps.get_jwt] = lambda: "token"
    with TestClient(app) as c:
        yield c


def test_the_lists_ask_for_the_whole_catalogue(client, mocker):
    crops = mocker.patch("app.api.api_v1.endpoints.crop.crud")
    crops.crop.get_multi.return_value = []
    crops.CATALOGUE_LIMIT = CATALOGUE_LIMIT
    assert client.get("/crop/").status_code == 200
    assert crops.crop.get_multi.call_args.kwargs["limit"] == CATALOGUE_LIMIT
    models = mocker.patch("app.api.api_v1.endpoints.threat_model.crud")
    models.threat_model.get_multi.return_value = []
    models.CATALOGUE_LIMIT = CATALOGUE_LIMIT
    assert client.get("/threat-model/").status_code == 200
    assert models.threat_model.get_multi.call_args.kwargs["limit"] == CATALOGUE_LIMIT
    assert CATALOGUE_LIMIT >= 10_000


def test_a_unit_without_an_open_meteo_name_is_left_out_and_none_at_all_is_a_400():
    fields = model_endpoint._hourly_fields(["atmospheric_temperature", "leaf_wetness_duration_hours", "atmospheric_temperature"])
    assert fields == [model_endpoint.openmeteo_friendly_variables["atmospheric_temperature"]]
    with pytest.raises(HTTPException) as refused:
        model_endpoint._hourly_fields(["leaf_wetness_duration_hours"])
    assert refused.value.status_code == 400
