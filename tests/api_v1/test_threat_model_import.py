"""
Risk-model (threat model) import from Excel: every row is checked first; any problem gives a 422
listing the rows and nothing is saved, otherwise everything is saved in one transaction.

Runs against an in-memory SQLite database (JSONB stored as JSON) so the tests can check what was stored.
"""
import io
from pathlib import Path
from unittest.mock import patch

import openpyxl
import pandas as pd
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from api import deps
from app.api.api_v1.endpoints.threat_model import router as tm_router
from db.base_class import Base
from models.crop import Crop
from models.threat_model import ThreatModel

BUNDLED_FILE = Path(__file__).resolve().parents[2] / "data" / "db_crops_PDM.xlsx"
HEADER = ["Crop", "Pest / Pathogen", "Humidity (%)", "Temperature (°C)",
          "Min. Rainfall (mm)", "Risk Level", "Basis"]
GOOD_ROW = ["Apple", "Venturia inaequalis, Apple scab", "70-100%", "10<=T<=24", "1 mm", "High", "Fact"]


@compiles(JSONB, "sqlite")
def _jsonb_as_sqlite_json(type_, compiler, **kw):
    return "JSON"


@pytest.fixture
def make_session():
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine, tables=[Crop.__table__, ThreatModel.__table__])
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
    app.include_router(tm_router)
    app.dependency_overrides[deps.get_db] = lambda: db
    app.dependency_overrides[deps.get_jwt] = lambda: "token"
    with TestClient(app) as c:
        yield c


def workbook(*rows, header=HEADER) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(header)
    for row in rows:
        ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def upload(client, content: bytes):
    return client.post("/import-excel/", files={"file": ("models.xlsx", content)},
                       data={"author": "Test author", "citation": "Test citation"})


def stored(make_session):
    """(crops, threat models) as a fresh session sees them, i.e. what was committed."""
    with make_session() as s:
        return s.query(Crop).count(), s.query(ThreatModel).count()


def row(**changes):
    columns = dict(zip(["crop", "pest", "humidity", "temp", "rainfall", "risk", "type"], GOOD_ROW))
    columns.update(changes)
    return list(columns.values())


class TestImportSucceeds:

    def test_bundled_file_imports_completely_and_only_once(self, client, make_session):
        df = pd.read_excel(BUNDLED_FILE)
        crops = df.iloc[:, 0].str.strip().nunique()
        pairs = {(c.strip(), p.split(",")[0].strip()) for c, p in zip(df.iloc[:, 0], df.iloc[:, 1])}

        r = upload(client, BUNDLED_FILE.read_bytes())
        assert r.status_code == 200, r.text
        assert r.json() == {"created_crops": crops, "created_threat_models": len(pairs)}
        assert stored(make_session) == (crops, len(pairs))

        again = upload(client, BUNDLED_FILE.read_bytes())
        assert again.json() == {"created_crops": 0, "created_threat_models": 0}

    def test_rules_are_grouped_per_crop_and_pest(self, client, make_session):
        r = upload(client, workbook(
            row(), row(humidity="<70%", risk="Low"), row(crop="Pear", pest="Erwinia amylovora, Fire blight"),
        ))
        assert r.json() == {"created_crops": 2, "created_threat_models": 2}
        with make_session() as s:
            scab = s.query(ThreatModel).filter_by(scientific_name="Venturia inaequalis").one()
            rules = scab.definition["fuzzy_rules"]
            assert [(x["hum_lo"], x["hum_hi"], x["risk_level"]) for x in rules] == [
                (70.0, 100.0, "high"), (0.0, 70.0, "low"),
            ]
            assert (rules[0]["temp_lo"], rules[0]["temp_hi"], rules[0]["rain_min"]) == (10.0, 24.0, 1.0)

    def test_medium_is_imported_as_moderate(self, client, make_session):
        assert upload(client, workbook(row(risk="Medium"))).status_code == 200
        with make_session() as s:
            assert s.query(ThreatModel).one().definition["fuzzy_rules"][0]["risk_level"] == "moderate"

    def test_empty_or_whatever_conditions_mean_any_value(self, client, make_session):
        r = upload(client, workbook(row(humidity=None, temp="whatever", rainfall=None, type=None)))
        assert r.status_code == 200, r.text
        with make_session() as s:
            rule = s.query(ThreatModel).one().definition["fuzzy_rules"][0]
        assert (rule["hum_lo"], rule["hum_hi"], rule["temp_lo"], rule["temp_hi"], rule["rain_min"]) == \
            (0.0, 100.0, -999.0, 999.0, 0.0)
        assert rule["type"] is None

    def test_empty_rows_and_stray_empty_columns_are_ignored(self, client):
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.append(HEADER)
        ws.append(row())
        ws.append([None] * 7)
        ws.append(row(crop="Pear"))
        ws["K20"].font = openpyxl.styles.Font(bold=True)  # formatting far to the right
        buf = io.BytesIO()
        wb.save(buf)
        assert upload(client, buf.getvalue()).json() == {"created_crops": 2, "created_threat_models": 2}


class TestImportRefused:

    def test_wrong_number_of_columns(self, client, make_session):
        r = upload(client, workbook(GOOD_ROW[:6], header=HEADER[:6]))
        assert r.status_code == 422
        assert "needs 7 columns" in r.json()["detail"]["message"]
        assert "has 6" in r.json()["detail"]["message"]
        assert stored(make_session) == (0, 0)

    def test_not_an_excel_file(self, client):
        r = upload(client, b"crop,pest\nApple,scab\n")
        assert r.status_code == 422
        assert "can't be read as an Excel" in r.json()["detail"]["message"]

    def test_file_without_rows(self, client):
        r = upload(client, workbook())
        assert r.status_code == 422
        assert r.json()["detail"]["message"] == "The file has no rows to import."

    def test_every_bad_row_is_listed_and_nothing_is_saved(self, client, make_session):
        r = upload(client, workbook(
            row(),                                   # row 2: fine (would create a crop)
            row(humidity=">abc"),                    # row 3
            row(temp="warm"),                        # row 4
            row(risk="severe"),                      # row 5
            row(humidity="80-50%"),                  # row 6
            row(humidity="120%"),                    # row 7
            row(crop="C" * 101),                     # row 8
            row(pest=None),                          # row 9
            row(temp="30<=T<=20"),                   # row 10
            row(crop=None),                          # row 11: content but no crop
            row(risk=None),                          # row 12
            row(humidity="inf"),                     # row 13
        ))
        assert r.status_code == 422, r.text
        detail = r.json()["detail"]
        found = {(e["row"], e["column"]) for e in detail["errors"]}
        assert found == {
            (3, "Humidity (%)"), (4, "Temperature (°C)"), (5, "Risk Level"), (6, "Humidity (%)"),
            (7, "Humidity (%)"), (8, "Crop"), (9, "Pest / Pathogen"), (10, "Temperature (°C)"),
            (11, "Crop"), (12, "Risk Level"), (13, "Humidity (%)"),
        }
        assert detail["message"].startswith("Nothing was imported: the file has 11 problems.")
        by_row = {e["row"]: e["message"] for e in detail["errors"]}
        assert by_row[3] == "Can't read '>abc'. Use for example 50-80%, >80%, <60%, 75% or whatever."
        assert "'severe' isn't a risk level" in by_row[5]
        assert "at most 100 characters" in by_row[8]
        assert stored(make_session) == (0, 0)

    def test_long_error_lists_are_cut_short(self, client):
        r = upload(client, workbook(*[row(risk="?")] * 120))
        detail = r.json()["detail"]
        assert len(detail["errors"]) == 100
        assert "120 problems" in detail["message"] and "first 100" in detail["message"]

    def test_database_error_saves_nothing(self, client, db, make_session):
        with patch.object(db, "commit", side_effect=OperationalError("INSERT", {}, Exception("down"))):
            r = upload(client, workbook(row(), row(crop="Pear")))
        assert r.status_code == 500
        assert "nothing was imported" in r.json()["detail"]
        assert stored(make_session) == (0, 0)


def test_json_that_is_not_an_object_of_crops_is_refused(client):
    # A list used to end the request with an internal error (500).
    r = client.post("/import-json/", files={"file": ("pest.json", b"[1, 2]")})
    assert r.status_code == 422
    assert "one JSON object" in r.json()["detail"]
