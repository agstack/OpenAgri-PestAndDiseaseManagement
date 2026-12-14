"""
Where a model comes from: every kind of model is added with an author and a citation, keeps a model_uuid that names it
on every installation, and has a validation status from a fixed list; risk results name the model that gave them.

The fuzzy risk models and the degree-day pests run against an in-memory SQLite database (JSONB stored as JSON), so the
tests can check what was stored.
"""
import importlib.util
import io
import uuid
from pathlib import Path

import openpyxl
import pandas as pd
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from api import deps
from app.api.api_v1.endpoints.disease import router as disease_router
from app.api.api_v1.endpoints.threat_model import router as tm_router
from db.base_class import Base
from models import Crop, Disease, GDDInterval, ThreatModel
from models.provenance import MODEL_NAMESPACE, stable_model_uuid
from utils.fuzzy_risk import _results_to_jsonld, calculate_fuzzy_risk

ROOT = Path(__file__).resolve().parents[2]
SOURCE = {"author": "Agrobit srl", "citation": "iAgro PDM 3.0, https://agrobit.ag/en/"}
RULE = {"hum_lo": 70.0, "hum_hi": 100.0, "temp_lo": 5.0, "temp_hi": 25.0, "rain_min": 0.0, "risk_level": "high"}


@compiles(JSONB, "sqlite")
def _jsonb_as_sqlite_json(type_, compiler, **kw):
    return "JSON"


@pytest.fixture
def db() -> Session:
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine, tables=[Crop.__table__, ThreatModel.__table__, Disease.__table__,
                                             GDDInterval.__table__])
    session = sessionmaker(bind=engine, autocommit=False, autoflush=False)()
    yield session
    session.close()
    engine.dispose()


@pytest.fixture
def crop_id(db) -> str:
    crop = Crop(id=uuid.uuid4(), name="Olive")
    db.add(crop)
    db.commit()
    return str(crop.id)


def _client(db, router) -> TestClient:
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[deps.get_db] = lambda: db
    app.dependency_overrides[deps.get_jwt] = lambda: "token"
    return TestClient(app)


@pytest.fixture
def tm_client(db):
    with _client(db, tm_router) as c:
        yield c


@pytest.fixture
def gdd_client(db):
    with _client(db, disease_router) as c:
        yield c


def threat_model(crop_id, **changes):
    body = {"scientific_name": "Bactrocera oleae", "common_name": "Olive fly", "crop_id": crop_id,
            "definition": {"bio_params": {}, "fuzzy_rules": [RULE]}, **SOURCE}
    body.update(changes)
    return {k: v for k, v in body.items() if v is not ...}


def gdd_pest(**changes):
    body = {"name": "Olive fruit fly", "eppo_code": "DACUOL", "base_gdd": 9, "description": None,
            "gdd_points": [{"start": 0, "end": 380, "descriptor": "One generation"}], **SOURCE}
    body.update(changes)
    return {k: v for k, v in body.items() if v is not ...}


class TestAddingAModelNeedsItsSource:
    @pytest.mark.parametrize("missing", ["author", "citation"])
    def test_a_risk_model_without_author_or_citation_is_refused(self, tm_client, db, crop_id, missing):
        r = tm_client.post("/", json=threat_model(crop_id, **{missing: ...}))
        assert r.status_code == 422
        assert missing in r.text
        assert db.query(ThreatModel).count() == 0

    @pytest.mark.parametrize("missing", ["author", "citation"])
    def test_a_degree_day_pest_without_author_or_citation_is_refused(self, gdd_client, db, missing):
        r = gdd_client.post("/", json=gdd_pest(**{missing: ...}))
        assert r.status_code == 422
        assert missing in r.text
        assert db.query(Disease).count() == 0

    def test_spaces_alone_dont_count(self, tm_client, crop_id):
        assert tm_client.post("/", json=threat_model(crop_id, author="   ")).status_code == 422

    def test_the_source_is_stored_and_shown(self, tm_client, db, crop_id):
        r = tm_client.post("/", json=threat_model(crop_id, version="3.0", license="Apache-2.0",
                                                  validation_status="literature",
                                                  validation_note="Not field-validated."))
        assert r.status_code == 200, r.text
        body = r.json()
        assert (body["author"], body["citation"], body["version"], body["license"]) == (
            "Agrobit srl", SOURCE["citation"], "3.0", "Apache-2.0")
        assert (body["validation_status"], body["validation_note"]) == ("literature", "Not field-validated.")
        stored = db.query(ThreatModel).one()
        assert str(stored.model_uuid) == body["model_uuid"] and stored.validation_status == "literature"

    def test_the_validation_status_comes_from_a_fixed_list(self, tm_client, crop_id):
        assert tm_client.post("/", json=threat_model(crop_id, validation_status="proven")).status_code == 422
        assert tm_client.post("/", json=threat_model(crop_id)).json()["validation_status"] == "unknown"


class TestModelUuid:
    def test_a_new_model_gets_its_own(self, tm_client, crop_id):
        a = tm_client.post("/", json=threat_model(crop_id)).json()["model_uuid"]
        b = tm_client.post("/", json=threat_model(crop_id, scientific_name="Prays oleae")).json()["model_uuid"]
        assert a != b and uuid.UUID(a) and uuid.UUID(b)

    def test_a_model_keeps_the_one_it_came_with(self, gdd_client):
        own = str(uuid.uuid4())
        assert gdd_client.post("/", json=gdd_pest(model_uuid=own)).json()["model_uuid"] == own

    def test_it_cant_be_changed(self, tm_client, crop_id):
        made = tm_client.post("/", json=threat_model(crop_id)).json()
        r = tm_client.patch(f"/{made['id']}/", json={"model_uuid": str(uuid.uuid4()), "version": "3.1"})
        assert r.status_code == 200
        assert (r.json()["model_uuid"], r.json()["version"]) == (made["model_uuid"], "3.1")

    def test_shipped_models_get_the_same_one_everywhere(self):
        assert stable_model_uuid("threat_model", "Olive", "Bactrocera oleae") == uuid.uuid5(
            MODEL_NAMESPACE, "threat_model:Olive:Bactrocera oleae")
        assert MODEL_NAMESPACE == uuid.uuid5(
            uuid.NAMESPACE_URL, "https://github.com/agstack/OpenAgri-PestAndDiseaseManagement/models")


class TestChangingTheSource:
    def test_status_and_note_can_be_changed(self, tm_client, crop_id, monkeypatch):
        monkeypatch.setattr(deps, "_is_platform_admin", lambda token: True)
        made = tm_client.post("/", json=threat_model(crop_id)).json()
        r = tm_client.patch(f"/{made['id']}/", json={"validation_status": "expert_reviewed",
                                                    "validation_note": "Reviewed by an agronomist, 2027."})
        assert (r.json()["validation_status"], r.json()["validation_note"]) == (
            "expert_reviewed", "Reviewed by an agronomist, 2027.")

    @pytest.mark.parametrize("field", ["author", "citation", "validation_status"])
    def test_author_citation_and_status_cant_be_emptied(self, tm_client, crop_id, field):
        made = tm_client.post("/", json=threat_model(crop_id)).json()
        assert tm_client.patch(f"/{made['id']}/", json={field: None}).status_code == 422

    def test_a_degree_day_pests_source_can_be_changed(self, gdd_client, db):
        made = gdd_client.post("/", json=gdd_pest()).json()
        assert gdd_client.patch(f"/{made['id']}/", json={"citation": "Another source"}).status_code == 204
        db.expire_all()
        assert db.query(Disease).one().citation == "Another source"


class TestImportingAFile:
    HEADER = ["Crop", "Pest / Pathogen", "Humidity (%)", "Temperature (°C)", "Min. Rainfall (mm)", "Risk Level",
              "Basis"]

    def _upload(self, client, data):
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.append(self.HEADER)
        ws.append(["Apple", "Venturia inaequalis, Apple scab", "70-100%", "10<=T<=24", "1 mm", "High", "Fact"])
        ws.append(["Apple", "Cydia pomonella, Codling moth", "40-80%", "15<=T<=30", "0 mm", "High", "Fact"])
        buf = io.BytesIO()
        wb.save(buf)
        return client.post("/import-excel/", files={"file": ("models.xlsx", buf.getvalue())}, data=data)

    def test_without_author_and_citation_nothing_is_imported(self, tm_client, db):
        r = self._upload(tm_client, {})
        assert r.status_code == 422
        assert db.query(ThreatModel).count() == 0

    def test_every_model_gets_the_source_and_its_own_uuid(self, tm_client, db):
        r = self._upload(tm_client, {**SOURCE, "version": "1.0", "validation_status": "literature"})
        assert r.status_code == 200, r.text
        models = db.query(ThreatModel).all()
        assert len(models) == 2 and len({m.model_uuid for m in models}) == 2
        assert {(m.author, m.version, m.validation_status) for m in models} == {("Agrobit srl", "1.0", "literature")}

    def test_a_wrong_status_is_refused(self, tm_client, db):
        assert self._upload(tm_client, {**SOURCE, "validation_status": "proven"}).status_code == 422


class TestResultsNameTheirModel:
    def test_each_result_row_has_the_model_uuid_and_version(self):
        from types import SimpleNamespace
        weather = pd.DataFrame({"date": pd.date_range("2026-07-01", periods=3), "temp_max": [26.0] * 3,
                                "temp_min": [14.0] * 3, "humidity": [85.0] * 3, "rainfall": [0.0] * 3})
        uid = uuid.uuid4()
        tm = SimpleNamespace(scientific_name="Bactrocera oleae", common_name="Olive fly", model_uuid=uid,
                             version="2.0", definition={"bio_params": {}, "fuzzy_rules": [RULE]})
        rows = calculate_fuzzy_risk(weather, [tm])
        assert set(rows["model_uuid"]) == {str(uid)} and set(rows["model_version"]) == {"2.0"}

        parcel = SimpleNamespace(latitude=40.0, longitude=17.0)
        node = _results_to_jsonld(rows, parcel)["@graph"][0]["madeBySensor"]
        assert node["@id"] == f"urn:openagri:pdm:model:{uid}" and node["version"] == "2.0"


def _migration(name="add_model_provenance"):
    path = next((ROOT / "alembic" / "versions").glob(f"*_{name}.py"))
    spec = importlib.util.spec_from_file_location(f"migration_{name}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestTheMigration:
    def test_it_names_shipped_models_as_the_service_does(self):
        migration = _migration()
        assert migration._NAMESPACE == MODEL_NAMESPACE
        assert migration._stable_uuid("threat_model", "Olive", "Bactrocera oleae") == stable_model_uuid(
            "threat_model", "Olive", "Bactrocera oleae")

    def test_its_list_of_shipped_models_is_the_seeds(self):
        """The 58 models the seed migration takes from data/db_crops_PDM.xlsx, each with a source."""
        df = pd.read_excel(ROOT / "data" / "db_crops_PDM.xlsx")
        shipped = {(str(c).strip(), str(p).strip().split(",")[0].strip()[:50])
                   for c, p in zip(df.iloc[:, 0], df.iloc[:, 1]) if not pd.isna(c)}
        migration = _migration()
        listed = {(c, s) for table in (migration._AGROBIT_V2, migration._VLF) for c, ss in table.items() for s in ss}
        assert listed == shipped and len(listed) == 58
        assert set(migration._VLF) == {"Potato", "Sugar Beets"}


class TestTheLiteratureCheck:
    """Migration f6a7b8c9d0e1: VLF's models and the example pests after the literature check of 14 December 2026."""

    @pytest.fixture
    def check(self):
        return _migration("correct_sources_after_literature_check")

    def test_it_changes_vlfs_models_as_the_provenance_migration_left_them(self, check):
        before = _migration()
        assert set(check._VLF_AFTER) == {(c, s) for c, ss in before._VLF.items() for s in ss}
        assert check._VLF_AUTHOR == before._VLF_SOURCE["author"]
        assert check._VLF_BEFORE == {k: before._VLF_SOURCE[k] for k in ("citation", "validation_status",
                                                                         "validation_note")}
        assert check._NAMESPACE == MODEL_NAMESPACE
        assert check._stable_uuid("threat_model", "Potato", "Phytophthora infestans") == uuid.UUID(
            "2a17a1ef-f7c5-54f8-a385-866ae899fbaf")  # as listed in MODELS.md

    def test_only_late_blight_agrees_with_the_literature(self, check):
        statuses = {name: fields["validation_status"] for (_, name), fields in check._VLF_AFTER.items()}
        assert statuses == {"Phytophthora infestans": "literature", "Leptinotarsa decemlineata": "unknown",
                            "Cercospora beticola": "unknown", "Erysiphe betae": "unknown"}

    def test_every_text_fits_its_column_and_every_status_is_allowed(self, check):
        rows = [*check._VLF_AFTER.values(), *check._EXAMPLES_BEFORE.values(), *check._EXAMPLES_AFTER.values()]
        for fields in rows:
            assert 0 < len(fields["citation"]) <= 500 and 0 < len(fields["validation_note"]) <= 500
            assert fields["validation_status"] in ("unknown", "literature")
        assert len(check._SET_BY) <= 150

    def test_the_example_pests_stages_follow_on_from_zero(self, check):
        assert check._EXAMPLES_BEFORE.keys() == check._EXAMPLES_AFTER.keys() and len(check._EXAMPLES_AFTER) == 5
        for pests, status in ((check._EXAMPLES_BEFORE, "unknown"), (check._EXAMPLES_AFTER, "literature")):
            for fields in pests.values():
                assert fields["validation_status"] == status
                ends = [0] + [end for _, end, _ in fields["stages"]]
                assert [start for start, _, _ in fields["stages"]] == ends[:-1]
                assert all(start < end and text.strip() for start, end, text in fields["stages"])

    def test_the_grapevine_moths_stages_are_the_touzeau_models(self, check):
        stages = check._EXAMPLES_AFTER[("POLYBO", "European grapevine moth")]["stages"]
        assert [end for _, end, _ in stages][:7] == [125, 200, 370, 500, 565, 820, 950]


class TestWhoMaySetTheValidation:
    """Reviewed by an expert or checked in the field: a platform admin, with a note; who and when are recorded."""

    @pytest.fixture
    def signed_in(self, db):
        """A client whose token says who is signed in, and a switch for whether GateKeeper calls them a platform admin."""
        import jwt
        admin = {"value": False}
        token = jwt.encode({"username": "fmis_admin", "user_id": 7}, "test-key", algorithm="HS256")
        app = FastAPI()
        app.include_router(tm_router)
        app.dependency_overrides[deps.get_db] = lambda: db
        app.dependency_overrides[deps.get_jwt] = lambda: token
        original = deps._is_platform_admin
        deps._is_platform_admin = lambda t: admin["value"]
        with TestClient(app) as c:
            yield c, admin
        deps._is_platform_admin = original

    def test_anyone_can_add_a_model_from_the_literature_and_it_is_recorded(self, signed_in, db, crop_id):
        c, _ = signed_in
        r = c.post("/", json=threat_model(crop_id, validation_status="literature"))
        assert r.status_code == 200, r.text
        assert r.json()["validation_set_by"] == "fmis_admin" and r.json()["validation_set_at"]

    @pytest.mark.parametrize("status", ["expert_reviewed", "field_validated"])
    def test_the_higher_levels_need_a_platform_admin(self, signed_in, db, crop_id, status):
        c, admin = signed_in
        body = threat_model(crop_id, validation_status=status, validation_note="Trap counts, Messinia, 2027.")
        r = c.post("/", json=body)
        assert r.status_code == 403 and "platform admins" in r.json()["detail"]
        assert db.query(ThreatModel).count() == 0
        admin["value"] = True
        r = c.post("/", json=body)
        assert r.status_code == 200 and r.json()["validation_set_by"] == "fmis_admin"

    @pytest.mark.parametrize("status", ["expert_reviewed", "field_validated"])
    def test_the_higher_levels_need_a_note(self, signed_in, crop_id, status):
        c, admin = signed_in
        admin["value"] = True
        r = c.post("/", json=threat_model(crop_id, validation_status=status))
        assert r.status_code == 422 and "validation_note" in r.text

    def test_raising_a_status_later_needs_an_admin_too(self, signed_in, crop_id):
        c, admin = signed_in
        made = c.post("/", json=threat_model(crop_id)).json()
        change = {"validation_status": "field_validated", "validation_note": "Trap counts, Messinia, 2027."}
        assert c.patch(f"/{made['id']}/", json=change).status_code == 403
        admin["value"] = True
        assert c.patch(f"/{made['id']}/", json=change).json()["validation_status"] == "field_validated"

    def test_a_verified_status_keeps_needing_its_note(self, signed_in, crop_id):
        c, admin = signed_in
        admin["value"] = True
        made = c.post("/", json=threat_model(crop_id, validation_status="expert_reviewed",
                                             validation_note="Reviewed by an agronomist.")).json()
        assert c.patch(f"/{made['id']}/", json={"validation_note": ""}).status_code == 422

    def test_other_changes_dont_touch_who_set_it(self, signed_in, crop_id):
        c, admin = signed_in
        made = c.post("/", json=threat_model(crop_id, validation_status="literature")).json()
        admin["value"] = False
        r = c.patch(f"/{made['id']}/", json={"label": "A label"})
        assert r.status_code == 200 and r.json()["validation_set_at"] == made["validation_set_at"]

    def test_an_imported_file_goes_no_higher_than_the_literature(self, signed_in, db):
        c, admin = signed_in
        admin["value"] = True
        r = TestImportingAFile()._upload(c, {**SOURCE, "validation_status": "expert_reviewed",
                                             "validation_note": "Reviewed."})
        assert r.status_code == 422 and "at most 'literature'" in r.text
        assert db.query(ThreatModel).count() == 0

    def test_gatekeeper_says_who_is_a_platform_admin(self, monkeypatch):
        from core.config import settings
        from utils.gatekeeper_client import GatekeeperClient
        monkeypatch.setattr(settings, "USING_GATEKEEPER", True)
        monkeypatch.setattr(settings, "DISABLE_AUTH", False)
        for answer, expected in (({"username": "a", "is_platform_admin": True}, True),
                                 ({"username": "b", "is_platform_admin": False}, False), (None, False)):
            monkeypatch.setattr(GatekeeperClient, "me", lambda self, token, a=answer: a)
            assert deps._is_platform_admin("t") is expected
