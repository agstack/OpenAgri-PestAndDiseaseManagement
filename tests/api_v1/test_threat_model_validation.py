"""
Risk models (threat models): names can't be empty, bio parameters follow the dashboard's rules
(no negative hours, streaks, fractions or degree-days; a streak is whole; lethal min <= optimal min <=
optimal max <= lethal max; low <= high), required fields can't be set to null, the crop can be changed,
and a database error is an HTTP error with nothing saved.

Runs against an in-memory SQLite database (JSONB stored as JSON) so the tests can check what was stored.
"""
import json
import uuid
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from api import deps
from app.api.api_v1.endpoints.threat_model import router as tm_router
from db.base_class import Base
from models.crop import Crop
from models.threat_model import ThreatModel

RULE = {"hum_lo": 70.0, "hum_hi": 100.0, "temp_lo": 5.0, "temp_hi": 25.0, "rain_min": 1.0, "risk_level": "high"}
BIO = {"t_base": 5.0, "t_lethal_min": -5.0, "t_optimal_min": 10.0, "t_optimal_max": 24.0, "t_lethal_max": 35.0,
       "min_streak": 2, "pheno_lo": 100.0, "pheno_hi": 900.0, "pheno_frac_lo": 0.1, "pheno_frac_hi": 0.9,
       "pheno_frac_ref_gdd5": 1200.0, "min_wetness_hours_critical": 12.0, "min_wetness_hours_high": 6.0}


@compiles(JSONB, "sqlite")
def _jsonb_as_sqlite_json(type_, compiler, **kw):
    return "JSON"


@pytest.fixture
def make_session():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine, tables=[Crop.__table__, ThreatModel.__table__])
    yield sessionmaker(bind=engine, autocommit=False, autoflush=False)
    engine.dispose()


@pytest.fixture
def db(make_session) -> Session:
    session = make_session()
    yield session
    session.close()


@pytest.fixture
def crops(db) -> tuple[str, str]:
    apple, pear = Crop(id=uuid.uuid4(), name="Apple"), Crop(id=uuid.uuid4(), name="Pear")
    db.add_all([apple, pear])
    db.commit()
    return str(apple.id), str(pear.id)


@pytest.fixture
def client(db) -> TestClient:
    app = FastAPI()
    app.include_router(tm_router)
    app.dependency_overrides[deps.get_db] = lambda: db
    app.dependency_overrides[deps.get_jwt] = lambda: "token"
    with TestClient(app) as c:
        yield c


def model(crop_id, bio=None, **changes):
    body = {
        "scientific_name": "Venturia inaequalis",
        "common_name": "Apple scab",
        "label": None,
        "note": None,
        "definition": {"bio_params": dict(BIO) if bio is None else bio, "fuzzy_rules": [RULE]},
        "crop_id": crop_id,
        "author": "Test author",
        "citation": "Test citation",
    }
    body.update(changes)
    return body


def stored(make_session) -> list[ThreatModel]:
    with make_session() as s:
        return s.query(ThreatModel).all()


def add_model(client, crop_id) -> str:
    r = client.post("/", json=model(crop_id))
    assert r.status_code == 200, r.text
    return r.json()["id"]


def errors(response) -> str:
    detail = response.json()["detail"]
    return detail if isinstance(detail, str) else " ".join(e["msg"] for e in detail)


# --- adding -------------------------------------------------------------------------------------------

class TestCreate:

    def test_a_good_model_is_saved_trimmed(self, client, make_session, crops):
        r = client.post("/", json=model(crops[0], scientific_name="  Venturia inaequalis ", common_name=" Apple scab",
                                        label="   ", note=" Wet springs "))
        assert r.status_code == 200, r.text
        [saved] = stored(make_session)
        assert (saved.scientific_name, saved.common_name, saved.label, saved.note) == \
               ("Venturia inaequalis", "Apple scab", None, "Wet springs")

    @pytest.mark.parametrize("change", [
        {"scientific_name": ""}, {"scientific_name": "   "}, {"common_name": " "}, {"common_name": "x" * 51},
        {"scientific_name": None},
    ])
    def test_names_must_be_filled_in(self, client, make_session, crops, change):
        assert client.post("/", json=model(crops[0], **change)).status_code == 422
        assert stored(make_session) == []

    @pytest.mark.parametrize("change, message", [
        ({"min_streak": -1}, "greater than or equal to 0"),
        ({"min_streak": 2.5}, "valid integer"),
        ({"pheno_lo": -1, "pheno_hi": None}, "greater than or equal to 0"),
        ({"pheno_frac_ref_gdd5": -0.5}, "greater than or equal to 0"),
        ({"min_wetness_hours_high": -2}, "greater than or equal to 0"),
        ({"t_optimal_min": -6}, "t_optimal_min (-6.0) can't be lower than t_lethal_min (-5.0)"),
        ({"t_optimal_max": 9}, "t_optimal_max (9.0) can't be lower than t_optimal_min (10.0)"),
        ({"t_lethal_max": 20}, "t_lethal_max (20.0) can't be lower than t_optimal_max (24.0)"),
        ({"pheno_hi": 50}, "pheno_hi (50.0) can't be lower than pheno_lo (100.0)"),
        ({"pheno_frac_hi": 0.05}, "pheno_frac_hi (0.05) can't be lower than pheno_frac_lo (0.1)"),
    ])
    def test_bio_params_outside_the_rules_are_refused(self, client, make_session, crops, change, message):
        r = client.post("/", json=model(crops[0], bio={**BIO, **change}))
        assert r.status_code == 422
        assert message in errors(r)
        assert stored(make_session) == []

    def test_lethal_range_is_checked_without_the_optimal_range(self, client, crops):
        r = client.post("/", json=model(crops[0], bio={"t_lethal_min": 30, "t_lethal_max": 5}))
        assert r.status_code == 422
        assert "t_lethal_max (5.0) can't be lower than t_lethal_min (30.0)" in errors(r)

    @pytest.mark.parametrize("bio", [
        {},
        {"t_base": -3, "t_lethal_min": -10, "t_lethal_max": -2},  # temperatures may be below zero
        {"t_lethal_min": 5, "t_optimal_min": 5, "t_optimal_max": 5, "t_lethal_max": 5},  # equal is fine
        {"pheno_hi": 10},  # only one of a pair
        {"min_streak": 3.0},
    ])
    def test_bio_params_within_the_rules_are_accepted(self, client, crops, bio):
        assert client.post("/", json=model(crops[0], bio=bio)).status_code == 200

    @pytest.mark.parametrize("value", ["NaN", "Infinity"])
    def test_a_bio_param_that_is_not_a_number_is_refused(self, client, make_session, crops, value):
        body = json.dumps(model(crops[0])).replace('"t_lethal_max": 35.0', '"t_lethal_max": ' + value)
        r = client.post("/", content=body, headers={"Content-Type": "application/json"})
        assert r.status_code == 422  # not a 500 from failing to repeat the NaN in the answer
        assert "finite number" in errors(r)
        assert stored(make_session) == []

    def test_database_error_is_an_http_error(self, client, db, make_session, crops):
        with patch.object(db, "commit", side_effect=OperationalError("INSERT", {}, Exception("down"))):
            r = client.post("/", json=model(crops[0]))
        assert r.status_code == 500  # used to be a 500 from returning None, without a message
        assert "nothing was saved" in r.json()["detail"]
        assert stored(make_session) == []

    def test_value_refused_by_the_database_is_422(self, client, db, crops):
        with patch.object(db, "commit", side_effect=IntegrityError("INSERT", {}, Exception("bad"))):
            r = client.post("/", json=model(crops[0]))
        assert r.status_code == 422
        assert "nothing was saved" in r.json()["detail"]


# --- changing -----------------------------------------------------------------------------------------

class TestUpdate:

    @pytest.mark.parametrize("change", [
        {"scientific_name": None}, {"common_name": None}, {"definition": None}, {"crop_id": None},
    ])
    def test_required_fields_cant_be_set_to_null(self, client, make_session, crops, change):
        tm_id = add_model(client, crops[0])
        r = client.patch(f"/{tm_id}/", json={"note": "Changed", **change})
        assert r.status_code == 422, r.text  # null used to reach the NOT NULL column: a 500
        assert "can be left out but not set to null" in errors(r)
        [saved] = stored(make_session)
        assert (saved.scientific_name, saved.note) == ("Venturia inaequalis", None)

    @pytest.mark.parametrize("change", [
        {"scientific_name": "  "},
        {"common_name": ""},
        {"definition": {"bio_params": {**BIO, "t_optimal_max": 50}, "fuzzy_rules": [RULE]}},
        {"definition": {"bio_params": {**BIO, "min_streak": -1}, "fuzzy_rules": [RULE]}},
    ])
    def test_bad_changes_are_refused(self, client, make_session, crops, change):
        tm_id = add_model(client, crops[0])
        assert client.patch(f"/{tm_id}/", json=change).status_code == 422
        [saved] = stored(make_session)
        assert (saved.scientific_name, saved.common_name, saved.definition["bio_params"]["t_optimal_max"]) == \
               ("Venturia inaequalis", "Apple scab", 24.0)

    def test_label_and_note_can_be_cleared(self, client, make_session, crops):
        tm_id = client.post("/", json=model(crops[0], label="Scab", note="Wet springs")).json()["id"]
        r = client.patch(f"/{tm_id}/", json={"label": None, "note": "  "})
        assert r.status_code == 200, r.text
        [saved] = stored(make_session)
        assert (saved.label, saved.note) == (None, None)

    def test_the_whole_form_as_the_dashboard_sends_it_is_saved(self, client, make_session, crops):
        tm_id = add_model(client, crops[0])
        r = client.patch(f"/{tm_id}/", json={**model(crops[0], common_name=" Scab "), "crop_id": crops[0]})
        assert r.status_code == 200, r.text
        assert r.json()["common_name"] == "Scab"

    def test_the_crop_can_be_changed(self, client, make_session, crops):
        tm_id = add_model(client, crops[0])
        r = client.patch(f"/{tm_id}/", json={"crop_id": crops[1]})
        assert r.status_code == 200, r.text
        assert r.json()["crop_id"] == crops[1]
        [saved] = stored(make_session)
        assert str(saved.crop_id) == crops[1]

    def test_an_unknown_crop_is_404_and_changes_nothing(self, client, make_session, crops):
        tm_id = add_model(client, crops[0])
        r = client.patch(f"/{tm_id}/", json={"crop_id": str(uuid.uuid4()), "common_name": "Changed"})
        assert r.status_code == 404
        assert r.json()["detail"] == "Crop not found"
        [saved] = stored(make_session)
        assert (str(saved.crop_id), saved.common_name) == (crops[0], "Apple scab")

    def test_database_error_is_an_http_error_and_changes_nothing(self, client, db, make_session, crops):
        tm_id = add_model(client, crops[0])
        with patch.object(db, "commit", side_effect=OperationalError("UPDATE", {}, Exception("down"))):
            r = client.patch(f"/{tm_id}/", json={"common_name": "Changed"})
        assert r.status_code == 500
        assert "nothing was saved" in r.json()["detail"]
        [saved] = stored(make_session)
        assert saved.common_name == "Apple scab"


class TestDelete:

    def test_database_error_is_an_http_error_and_keeps_the_model(self, client, db, make_session, crops):
        tm_id = add_model(client, crops[0])
        with patch.object(db, "commit", side_effect=OperationalError("DELETE", {}, Exception("down"))):
            r = client.delete(f"/{tm_id}/")
        assert r.status_code == 500
        assert "nothing was deleted" in r.json()["detail"]
        assert len(stored(make_session)) == 1

    def test_a_model_is_deleted(self, client, make_session, crops):
        tm_id = add_model(client, crops[0])
        assert client.delete(f"/{tm_id}/").status_code == 200
        assert stored(make_session) == []


class TestImportJson:

    def test_database_error_is_an_http_error(self, client, db, make_session, crops):
        add_model(client, crops[0])
        bio = json.dumps({"Apple": {"Venturia inaequalis": {"t_base": 6.0}}}).encode()
        with patch.object(db, "commit", side_effect=OperationalError("UPDATE", {}, Exception("down"))):
            r = client.post("/import-json/", files={"file": ("pest.json", bio)})
        assert r.status_code == 500  # used to be reported as updated although nothing was saved
        assert r.json()["detail"].startswith("A database error occurred while merging; 0 risk models were updated before it.")
        [saved] = stored(make_session)
        assert saved.definition["bio_params"]["t_base"] == 5.0
