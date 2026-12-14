"""
Agrobit's iAgro PDM 3.0 in the service: the package stays exactly as published, its own checks pass, loading it leaves
the service untouched, its models are calculated by its engine and shown with its rules, their rules can't be edited
here, and the migration's list of entries is the package's.
"""
import hashlib
import importlib.util
import json
import subprocess
import sys
import uuid
import warnings
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from api import deps
from app.api.api_v1.endpoints.threat_model import router as tm_router
from db.base_class import Base
from models import Crop, ThreatModel
from schemas.threat_model import ThreatModelDB
from utils import iagro_pdm
from utils.fuzzy_risk import calculate_fuzzy_risk

ROOT = Path(__file__).resolve().parents[1]
# The package's files as Agrobit published them (SHA-256); a new version replaces the folder and this list together.
PUBLISHED = {
    "BIBLIOGRAPHY.md": "7212c923079e3a797cb73e4c0320fc3d0008327e92e8137deba8b0df0d46c8a9",
    "config.py": "1bbffb962d465d9f7acba2968a555f0ada6ffbb1afacac01e4116eda7722f92b",
    "db_crops_PDM_v3.xlsx": "7afef2294acb92e69d3216575406b25374aa5264df62792b29ececed110698d7",
    "DEVELOPER_GUIDE.md": "914d2273669063d33348d37a960cf94a026347cf96d30d4c655ef0e20a961ebe",
    "LICENSE": "9ee256795363e447a55923fb9e6f33e32e29ca63c6605d42eb9b599078422c41",
    "pest.json": "dfc8b80f0c0779b013d2a28b66ce48326db051ed638428003faa921993ae8460",
    "README.md": "f8fd59266aa8e6472790e5d8bad5bbb8593eafde57bb2931506cce743b27ebc9",
    "requirements.txt": "5497e96500d3ed281b718cf5eadbcde823701cc9aaa9777bf15cab7fedee8015",
    "risk_model.py": "4b732b575754658d05e752cf2db76872dd2b70de57fd98a741190fc4c2222da6",
    "test_model_v4.py": "c0b1db4a6a9d0f6e760f791d459d410d9627d898fdfd9673fc57cdff53ca2085",
    "weather_data.xlsx": "ce8c005b180ff2b88cefe47698a9084d91735d12bcb920381dfa0c0817e9c362",
}
OWN_RULE = {"hum_lo": 60.0, "hum_hi": 100.0, "temp_lo": 10.0, "temp_hi": 30.0, "rain_min": 0.0, "risk_level": "high"}


def packaged(crop="Olive", key="Bactrocera oleae", **fields):
    return SimpleNamespace(scientific_name=key, common_name="Olive fly", model_uuid=uuid.uuid4(), version="3.0",
                           definition={"engine": {"name": "iagro-pdm", "version": "3.0", "crop": crop, "pest_key": key}},
                           **fields)


def weather(days=400, start="2026-01-01"):
    dates = pd.date_range(start, periods=days)
    season = [15 + 10 * __import__("math").sin((d.dayofyear - 100) / 365 * 6.283) for d in dates]
    return pd.DataFrame({"date": dates, "temp_max": [t + 6 for t in season], "temp_min": [t - 5 for t in season],
                         "humidity": [70.0] * days, "rainfall": [1.0 if i % 5 == 0 else 0.0 for i in range(days)]})


class TestThePackage:
    def test_its_files_are_as_published(self):
        files = sorted(p.name for p in iagro_pdm.PACKAGE_DIR.iterdir() if p.is_file())
        assert files == sorted(PUBLISHED)
        for name, digest in PUBLISHED.items():
            assert hashlib.sha256((iagro_pdm.PACKAGE_DIR / name).read_bytes()).hexdigest() == digest, name

    def test_agrobits_own_checks_pass(self):
        run = subprocess.run([sys.executable, "-B", "test_model_v4.py"], cwd=iagro_pdm.PACKAGE_DIR,
                             capture_output=True, text=True, timeout=600)
        assert "TOTAL: 117 passed, 0 failed" in run.stdout, run.stdout[-2000:] + run.stderr[-2000:]

    def test_loading_it_leaves_the_service_untouched(self):
        iagro_pdm._package.cache_clear()
        filters, path = warnings.filters[:], sys.path[:]
        marker = object()
        sys.modules["config"] = marker  # something of the service's called config, if there were one
        try:
            iagro_pdm._package()
            assert sys.modules["config"] is marker
        finally:
            sys.modules.pop("config", None)
        assert warnings.filters == filters and sys.path == path

    def test_it_has_71_entries_without_the_stink_bug(self):
        entries = iagro_pdm.entries()
        keys = {(e["crop"], e["pest_key"]) for e in entries}
        assert len(entries) == 71 and len({e["crop"] for e in entries}) == 21
        assert ("Kiwi", "Pseudomonas syringae pv. actinidiae") in keys and ("Hazelnut", "Halyomorpha halys") not in keys


class TestItsResults:
    def test_rows_have_the_services_columns_and_the_packages_extras(self):
        tm = packaged()
        rows = iagro_pdm.calculate_iagro_risk(weather(), [tm])
        assert len(rows) == 400 and set(rows["model_uuid"]) == {str(tm.model_uuid)}
        assert set(rows["risk_class"]) <= {"Low", "Moderate", "High", "Out of season"}
        assert {"persistent_alert", "optimal_conditions", "meteo_imputed"} <= set(rows.columns)
        assert rows["risk_score"].between(0, 100).all()

    def test_days_before_score_from_only_feed_the_totals(self):
        rows = iagro_pdm.calculate_iagro_risk(weather(), [packaged()], score_from=pd.Timestamp("2026-12-01").date())
        # 400 days from 1 January 2026 run to 4 February 2027: 66 of them from 1 December.
        assert pd.to_datetime(rows["date"]).min() == pd.Timestamp("2026-12-01") and len(rows) == 66

    def test_an_entry_the_package_doesnt_have_gives_nothing(self):
        assert iagro_pdm.calculate_iagro_risk(weather(), [packaged(key="Nothing at all")]).empty

    def test_both_engines_together_give_json_safe_rows(self):
        own = SimpleNamespace(scientific_name="Venturia inaequalis", common_name="Apple scab", model_uuid=uuid.uuid4(),
                              version=None, definition={"bio_params": {}, "fuzzy_rules": [OWN_RULE]})
        rows = calculate_fuzzy_risk(weather(60), [own, packaged()])
        assert set(rows["scientific_name"]) == {"Venturia inaequalis", "Bactrocera oleae"}
        ours = rows[rows["scientific_name"] == "Venturia inaequalis"]
        assert ours["persistent_alert"].isna().all() or set(ours["persistent_alert"]) == {None}
        records = rows.assign(date=rows["date"].astype(str)).to_dict(orient="records")
        json.dumps(records, allow_nan=False)  # no NaN in an answer


class TestShowingAndEditing:
    def test_a_package_model_shows_the_packages_rules(self):
        shown = ThreatModelDB(id=uuid.uuid4(), scientific_name="Bactrocera oleae", common_name="Olive fly",
                              definition=packaged().definition, crop_id=uuid.uuid4())
        assert shown.definition["engine"]["name"] == "iagro-pdm"
        assert shown.definition["fuzzy_rules"] and shown.definition["bio_params"]["t_base"] == 10.0
        assert shown.warnings == []

    @pytest.fixture
    def client(self):
        @compiles(JSONB, "sqlite")
        def _jsonb(type_, compiler, **kw):
            return "JSON"
        engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
        Base.metadata.create_all(engine, tables=[Crop.__table__, ThreatModel.__table__])
        db = sessionmaker(bind=engine)()
        crop = Crop(id=uuid.uuid4(), name="Olive")
        model = ThreatModel(id=uuid.uuid4(), scientific_name="Bactrocera oleae", common_name="Olive fly",
                            definition=packaged().definition, crop_id=crop.id, model_uuid=uuid.uuid4(),
                            author="Agrobit srl", citation="iAgro PDM 3.0", version="3.0")
        db.add_all([crop, model])
        db.commit()
        app = FastAPI()
        app.include_router(tm_router)
        app.dependency_overrides[deps.get_db] = lambda: db
        app.dependency_overrides[deps.get_jwt] = lambda: "token"
        with TestClient(app) as c:
            yield c, model.id

    @pytest.mark.parametrize("change", [
        {"definition": {"bio_params": {}, "fuzzy_rules": [OWN_RULE]}},
        {"scientific_name": "Other"},
        {"crop_id": str(uuid.uuid4())},
    ])
    def test_its_rules_names_and_crop_cant_be_changed(self, client, change):
        c, model_id = client
        r = c.patch(f"/{model_id}/", json=change)
        assert r.status_code == 409 and "Agrobit" in r.json()["detail"]

    def test_its_source_and_validation_can(self, client, monkeypatch):
        monkeypatch.setattr(deps, "_is_platform_admin", lambda token: True)
        c, model_id = client
        r = c.patch(f"/{model_id}/", json={"validation_status": "expert_reviewed", "label": "Olive fly (3.0)",
                                           "validation_note": "Reviewed by an agronomist, 2027."})
        assert r.status_code == 200, r.text
        assert r.json()["validation_status"] == "expert_reviewed" and r.json()["definition"]["fuzzy_rules"]


def _migration(name):
    path = next((ROOT / "alembic" / "versions").glob(f"*_{name}.py"))
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestTheMigration:
    def test_its_entries_are_the_packages(self):
        listed = {(c, k): common for c, items in _migration("use_iagro_pdm_3_0")._IAGRO_3_0.items() for k, common in items}
        package = {(e["crop"], e["pest_key"]): e["common_name"] for e in iagro_pdm.entries()}
        assert listed == package

    def test_53_move_to_3_0_18_are_new_and_one_goes(self):
        before = _migration("add_model_provenance")
        v2 = {(c, s) for c, ss in before._AGROBIT_V2.items() for s in ss}
        v3 = {(c, k) for c, items in _migration("use_iagro_pdm_3_0")._IAGRO_3_0.items() for k, _ in items}
        assert len(v2 & v3) == 53 and len(v3 - v2) == 18
        assert v2 - v3 == {("Hazelnut", "Halyomorpha halys")} == set(_migration("use_iagro_pdm_3_0")._REMOVED)
