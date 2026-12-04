"""
Pests (diseases) and their GDD points: limits on the values, and all-or-nothing saves.

Runs against an in-memory SQLite database so the tests can check what was really stored.
SQLite doesn't overflow at 2,147,483,647 like the Postgres Integer column does, so a failing
GDD insert is simulated with a NOT NULL violation instead.
"""
import uuid
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import crud
from api import deps
from app.api.api_v1.endpoints.disease import router as disease_router
from db.base_class import Base
from models import Disease, GDDInterval
from schemas import CreateDisease, GDDIntervalInput


@pytest.fixture
def make_session():
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine, tables=[Disease.__table__, GDDInterval.__table__])
    yield sessionmaker(bind=engine, autocommit=False, autoflush=False)
    engine.dispose()


@pytest.fixture
def db(make_session) -> Session:
    session = make_session()
    yield session
    session.close()


@pytest.fixture
def client(db) -> TestClient:
    app = FastAPI()
    app.include_router(disease_router)
    app.dependency_overrides[deps.get_db] = lambda: db
    app.dependency_overrides[deps.get_jwt] = lambda: "token"
    with TestClient(app) as c:
        yield c


def stored(make_session):
    """(pests, GDD points) as a fresh session sees them, i.e. what was committed."""
    with make_session() as s:
        return s.query(Disease).count(), s.query(GDDInterval).count()


def pest(**changes):
    body = {
        "name": "Codling moth",
        "eppo_code": "CARPPO",
        "base_gdd": 10,
        "description": "Cydia pomonella",
        "gdd_points": [
            {"start": 0, "end": 250, "descriptor": "First flight"},
            {"start": 250, "end": 500, "descriptor": "Egg laying"},
        ],
    }
    body.update(changes)
    return body


def add_pest(client) -> str:
    r = client.post("/", json=pest())
    assert r.status_code == 200, r.text
    return r.json()["id"]


class TestCreate:

    def test_valid_pest_is_saved_with_its_points(self, client, make_session):
        r = client.post("/", json=pest())
        assert r.status_code == 200, r.text
        assert [p["end"] for p in r.json()["gdd_points"]] == [250, 500]
        assert stored(make_session) == (1, 2)

    def test_extra_fields_from_the_dashboard_are_ignored(self, client, make_session):
        body = pest(id="", gdd_points=[{"id": 0, "start": 0, "end": 100_000, "descriptor": "All"}])
        assert client.post("/", json=body).status_code == 200
        assert stored(make_session) == (1, 1)

    @pytest.mark.parametrize("point", [
        {"start": 0, "end": 2_147_483_648, "descriptor": "Overflows a Postgres Integer"},
        {"start": 0, "end": 100_001, "descriptor": "Above the limit"},
        {"start": 100_001, "end": 100_002, "descriptor": "Start above the limit"},
        {"start": -1, "end": 10, "descriptor": "Negative"},
        {"start": 10, "end": 10, "descriptor": "Empty interval"},
        {"start": 20, "end": 10, "descriptor": "Backwards"},
    ])
    def test_bad_gdd_points_are_refused_and_nothing_is_saved(self, client, make_session, point):
        r = client.post("/", json=pest(gdd_points=[point]))
        assert r.status_code == 422, r.text
        assert stored(make_session) == (0, 0)

    @pytest.mark.parametrize("base_gdd", [-11, 41])
    def test_base_temperature_outside_minus_10_to_40_is_refused(self, client, make_session, base_gdd):
        assert client.post("/", json=pest(base_gdd=base_gdd)).status_code == 422
        assert stored(make_session) == (0, 0)

    @pytest.mark.parametrize("base_gdd", [-10, 40])
    def test_base_temperature_limits_are_allowed(self, client, base_gdd):
        assert client.post("/", json=pest(base_gdd=base_gdd)).status_code == 200

    def test_failing_gdd_insert_leaves_no_pest_behind(self, db, make_session):
        broken_point = GDDIntervalInput.model_construct(start=0, end=10, descriptor=None)
        with pytest.raises(IntegrityError):
            crud.disease.create_with_gdd_points(
                db=db,
                disease_schema=CreateDisease(name="X", eppo_code="XXXXX", base_gdd=5, description=None),
                gdd_points=[broken_point],
            )
        assert stored(make_session) == (0, 0)

    def test_database_error_is_an_http_error_not_a_half_save(self, client, db, make_session):
        with patch.object(db, "commit", side_effect=OperationalError("INSERT", {}, Exception("down"))):
            r = client.post("/", json=pest())
        assert r.status_code == 500
        assert "nothing was saved" in r.json()["detail"]
        assert stored(make_session) == (0, 0)

    def test_value_refused_by_the_database_is_422(self, client, db, make_session):
        with patch.object(db, "commit", side_effect=IntegrityError("INSERT", {}, Exception("bad"))):
            r = client.post("/", json=pest())
        assert r.status_code == 422
        assert stored(make_session) == (0, 0)


class TestUpdate:

    def test_valid_update_replaces_the_points(self, client, make_session):
        pest_id = add_pest(client)
        r = client.patch(f"/{pest_id}/", json={"name": "Moth", "gdd_points": [
            {"start": 0, "end": 900, "descriptor": "Season"},
        ]})
        assert r.status_code == 204, r.text
        with make_session() as s:
            saved = s.get(Disease, uuid.UUID(pest_id))
            assert saved.name == "Moth"
            assert [(p.start, p.end) for p in saved.gdd_points] == [(0, 900)]

    @pytest.mark.parametrize("change", [
        {"gdd_points": [{"start": 0, "end": 3_000_000_000, "descriptor": "Too big"}]},
        {"gdd_points": [{"start": 50, "end": 40, "descriptor": "Backwards"}]},
        {"gdd_points": [{"start": 50, "end": 50, "descriptor": "Empty"}]},
        {"gdd_points": []},
        {"gdd_points": None},
        {"name": None},
        {"base_gdd": 45},
    ])
    def test_bad_update_is_refused_and_changes_nothing(self, client, make_session, change):
        pest_id = add_pest(client)
        r = client.patch(f"/{pest_id}/", json={"name": "Changed", **change})
        assert r.status_code == 422, r.text
        with make_session() as s:
            saved = s.get(Disease, uuid.UUID(pest_id))
            assert saved.name == "Codling moth"
            assert [(p.start, p.end) for p in saved.gdd_points] == [(0, 250), (250, 500)]

    def test_failed_commit_is_not_reported_as_saved(self, client, db, make_session):
        pest_id = add_pest(client)
        with patch.object(db, "commit", side_effect=OperationalError("UPDATE", {}, Exception("down"))):
            r = client.patch(f"/{pest_id}/", json={"name": "Changed"})
        assert r.status_code == 500  # used to be 204 ("Pest saved.") although nothing was saved
        with make_session() as s:
            assert s.get(Disease, uuid.UUID(pest_id)).name == "Codling moth"

    def test_failing_point_insert_keeps_the_old_pest_and_points(self, client, db, make_session):
        pest_id = add_pest(client)
        disease = crud.disease.get(db=db, id=uuid.UUID(pest_id))
        with pytest.raises(IntegrityError):
            crud.disease.update_with_gdd_points_overwrite(db=db, db_obj=disease, obj_in={
                "name": "Changed",
                "gdd_points": [{"start": 0, "end": 10, "descriptor": None}],
            })
        with make_session() as s:
            saved = s.get(Disease, uuid.UUID(pest_id))
            assert saved.name == "Codling moth"
            assert [(p.start, p.end) for p in saved.gdd_points] == [(0, 250), (250, 500)]
