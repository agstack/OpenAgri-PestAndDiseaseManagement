"""
What the service does when something it depends on fails: GateKeeper, the Weather service, Open-Meteo or the
database. Every outgoing call has a time limit; a service that can't be reached gives 503; start-up and the nightly
job say in the log what went wrong instead of failing silently; a failed save is rolled back and reported.

Nothing leaves the test: the HTTP libraries and the database sessions are replaced by fakes.
"""
import logging
from unittest.mock import MagicMock

import pytest
import requests
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

import init.db_init as db_init
import init.init_gatekeeper as init_gatekeeper
import jobs.background_tasks as background_tasks
import utils.data as data_utils
from api import deps
from core.config import GATEKEEPER_TIMEOUT_SECONDS, OPEN_METEO_TIMEOUT_SECONDS, WEATHER_SERVICE_TIMEOUT_SECONDS
from crud.base import CRUDBase
from utils.gatekeeper_client import GatekeeperClient
from utils.weather_service_client import WeatherServiceClient


def _response(status=200, payload=None):
    r = MagicMock(spec=requests.Response)
    r.status_code = status
    r.ok = status < 400
    r.json.return_value = payload if payload is not None else {}
    return r


# ─── time limits and unreachable services ────────────────────────────────────

def test_gatekeeper_calls_have_a_time_limit(mocker):
    post = mocker.patch("utils.gatekeeper_client.requests.post", return_value=_response(200, {"access": "a"}))
    get = mocker.patch("utils.gatekeeper_client.requests.get", return_value=_response(200, {"@id": "p"}))
    client = GatekeeperClient("http://gk/")
    client.login("user", "secret")
    client.get_parcel("token", "parcel-id")
    assert post.call_args.kwargs["timeout"] == GATEKEEPER_TIMEOUT_SECONDS
    assert get.call_args.kwargs["timeout"] == GATEKEEPER_TIMEOUT_SECONDS


@pytest.mark.parametrize("method", ["post", "get"])
def test_unreachable_gatekeeper_gives_503_and_a_log_line(mocker, caplog, method):
    mocker.patch(f"utils.gatekeeper_client.requests.{method}", side_effect=requests.ConnectTimeout("timed out"))
    client = GatekeeperClient("http://gk/")
    call = (lambda: client.validate_token("t", "access")) if method == "post" else (lambda: client.get_parcel("t", "p"))
    with caplog.at_level(logging.WARNING), pytest.raises(HTTPException) as error:
        call()
    assert error.value.status_code == 503
    assert isinstance(error.value.__cause__, requests.ConnectTimeout)
    assert "Couldn't reach GateKeeper" in caplog.text and "timed out" in caplog.text


@pytest.mark.parametrize("status", [429, 500, 502, 503])
def test_a_gatekeeper_that_cannot_check_a_token_is_an_error_and_never_a_yes(mocker, status):
    # 429 and 5xx used to count as "valid": a busy GateKeeper let every token through.
    mocker.patch("utils.gatekeeper_client.requests.post", return_value=_response(status))
    with pytest.raises(HTTPException) as error:
        GatekeeperClient("http://gk/").validate_token("t", "access")
    assert error.value.status_code == 503
    assert f"HTTP {status}" in error.value.detail


def test_only_gatekeepers_yes_is_a_valid_token(mocker):
    post = mocker.patch("utils.gatekeeper_client.requests.post", return_value=_response(200, {"valid": True}))
    assert GatekeeperClient("http://gk/").validate_token("t", "access") is True
    post.return_value = _response(400, {"error": "Invalid access token"})
    assert GatekeeperClient("http://gk/").validate_token("t", "access") is False


def test_token_check_with_gatekeeper_down_gives_503(mocker):
    mocker.patch.object(deps.settings, "USING_GATEKEEPER", True)
    mocker.patch.object(deps.settings, "DISABLE_AUTH", False)
    mocker.patch("utils.gatekeeper_client.requests.post", side_effect=requests.ConnectionError("refused"))
    with pytest.raises(HTTPException) as error:
        deps.get_jwt(token="some-token", db=MagicMock())
    assert error.value.status_code == 503


def test_weather_service_calls_have_a_time_limit_and_give_503_when_unreachable(mocker):
    post = mocker.patch("utils.weather_service_client.requests.post", return_value=_response(200, {"data": []}))
    client = WeatherServiceClient("http://weather/")
    client.get_daily_history(50.0, 3.0, __import__("datetime").date(2026, 1, 1),
                             __import__("datetime").date(2026, 1, 2), ["temperature_2m_max"])
    assert post.call_args.kwargs["timeout"] == WEATHER_SERVICE_TIMEOUT_SECONDS

    mocker.patch("utils.weather_service_client.requests.get", side_effect=requests.ConnectionError("down"))
    with pytest.raises(HTTPException) as error:
        client.get_hourly_forecast(50.0, 3.0)
    assert error.value.status_code == 503


def test_open_meteo_calls_have_a_time_limit(mocker):
    sent = {}

    def fake_request(self, method, url, *args, **kwargs):
        sent.update(kwargs)
        raise requests.ConnectionError("stop here")

    mocker.patch("requests_cache.CachedSession.request", fake_request)
    client = data_utils.open_meteo_client(expire_after=3600)
    with pytest.raises(requests.ConnectionError):
        client.session.request("GET", "https://api.open-meteo.com/v1/forecast", params={})
    assert sent["timeout"] == OPEN_METEO_TIMEOUT_SECONDS
    client.session.close()


# ─── start-up registration ───────────────────────────────────────────────────

class _FakeGatekeeper:
    """Records the calls; `refuse` endpoints answer 400, `fail_at` stops answering."""

    def __init__(self, login=None, refuse=(), fail_at=None, login_error=None):
        self.login_answer = {"access": "a", "refresh": "r"} if login is None else login
        self.refuse, self.fail_at, self.login_error = refuse, fail_at, login_error
        self.calls = []

    def __call__(self, base_url):
        return self

    def login(self, username, password):
        self.calls.append("login")
        if self.login_error:
            raise HTTPException(status_code=self.login_error, detail="GateKeeper said no")
        return self.login_answer

    def register_service(self, access_token, payload):
        self.calls.append(payload["endpoint"])
        if self.fail_at and payload["endpoint"].endswith(self.fail_at):
            raise HTTPException(status_code=503, detail="can't connect")
        status = 400 if any(payload["endpoint"].endswith(r) for r in self.refuse) else 201
        return _response(status)

    def logout(self, refresh_token):
        self.calls.append("logout")


def test_start_up_logs_how_many_endpoints_were_registered(monkeypatch, caplog):
    gk = _FakeGatekeeper(refuse=("api/v1/operator/",))
    monkeypatch.setattr(init_gatekeeper, "GatekeeperClient", gk)
    with caplog.at_level(logging.INFO):
        init_gatekeeper.register_apis_to_gatekeeper()
    total = len(gk.calls) - 2  # minus the sign-in and the sign-out
    assert gk.calls[0] == "login" and gk.calls[-1] == "logout"
    assert "GateKeeper refused to register api/v1/operator/ (HTTP 400)." in caplog.text
    assert f"Registered {total - 1} of {total} endpoints with GateKeeper" in caplog.text


def test_start_up_logs_a_refused_sign_in_and_registers_nothing(monkeypatch, caplog):
    gk = _FakeGatekeeper(login_error=400)
    monkeypatch.setattr(init_gatekeeper, "GatekeeperClient", gk)
    with caplog.at_level(logging.ERROR):
        init_gatekeeper.register_apis_to_gatekeeper()
    assert gk.calls == ["login"]
    assert "Couldn't sign in to GateKeeper" in caplog.text


def test_start_up_survives_a_sign_in_answer_without_tokens(monkeypatch, caplog):
    gk = _FakeGatekeeper(login={"success": True})
    monkeypatch.setattr(init_gatekeeper, "GatekeeperClient", gk)
    with caplog.at_level(logging.ERROR):
        init_gatekeeper.register_apis_to_gatekeeper()  # used to stop start-up with a KeyError
    assert gk.calls == ["login"]
    assert "has no tokens" in caplog.text


def test_start_up_stops_and_signs_out_when_gatekeeper_stops_answering(monkeypatch, caplog):
    gk = _FakeGatekeeper(fail_at="api/v1/rule/")
    monkeypatch.setattr(init_gatekeeper, "GatekeeperClient", gk)
    with caplog.at_level(logging.ERROR):
        init_gatekeeper.register_apis_to_gatekeeper()
    assert gk.calls[-2].endswith("api/v1/rule/") and gk.calls[-1] == "logout"
    assert "GateKeeper stopped answering while registering api/v1/rule/" in caplog.text


# ─── the nightly weather job ─────────────────────────────────────────────────

def _nightly(mocker, weather_api):
    session = MagicMock()
    session.query.return_value.all.return_value = [MagicMock(id=1, latitude=50.0, longitude=3.0)]
    mocker.patch.object(background_tasks.db.session, "SessionLocal", return_value=session)
    client = MagicMock()
    client.weather_api.side_effect = weather_api
    mocker.patch.object(background_tasks, "open_meteo_client", return_value=client)
    background_tasks.get_open_meteo_data()
    return session, client


def test_nightly_job_logs_a_failure_and_closes_its_sessions(mocker, caplog):
    with caplog.at_level(logging.ERROR):
        session, client = _nightly(mocker, requests.ConnectionError("Open-Meteo is down"))
    assert "The nightly weather fetch from Open-Meteo failed after 0 of 1 parcels" in caplog.text
    assert "Open-Meteo is down" in caplog.text  # the traceback is logged with it
    session.close.assert_called_once()
    client.session.close.assert_called_once()


def test_nightly_job_logs_what_it_stored_and_closes_its_session(mocker, caplog):
    with caplog.at_level(logging.INFO):
        session, client = _nightly(mocker, lambda url, params: [])  # no answers: nothing to store
    assert "new data stored for 0 of 1 parcels" in caplog.text
    session.close.assert_called_once()
    client.session.close.assert_called_once()


# ─── the database ────────────────────────────────────────────────────────────

class _Thing:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


def test_a_failed_save_is_rolled_back_logged_and_reported(caplog):
    db = MagicMock()
    db.commit.side_effect = OperationalError("COMMIT", {}, Exception("database went away"))
    crud = CRUDBase(_Thing)
    with caplog.at_level(logging.ERROR):
        assert crud.create(db=db, obj_in={"name": "x"}) is None
        assert crud.update(db=db, db_obj=_Thing(name="x"), obj_in={"name": "y"}) is None
        assert crud.remove(db=db, id=1) is None
    assert db.rollback.call_count == 3
    assert "Couldn't save a _Thing in the database." in caplog.text
    assert "Couldn't delete a _Thing in the database." in caplog.text


def test_an_endpoint_answers_500_when_the_save_failed(mocker):
    from api.api_v1.endpoints import unit
    app = FastAPI()
    app.include_router(unit.router)
    app.dependency_overrides[deps.get_db] = lambda: MagicMock()
    app.dependency_overrides[deps.get_jwt] = lambda: "token"
    mocker.patch.object(unit.crud.unit, "get_by_name", return_value=None)
    mocker.patch.object(unit.unit, "create", return_value=None)  # what CRUDBase.create gives after a rollback
    r = TestClient(app).post("/", json={"name": "dew_point", "symbol": "celsius"})
    assert r.status_code == 500  # it used to say "Successfully created!"
    assert r.json()["detail"] == "The database couldn't save the unit; nothing was changed. Please try again."


def test_get_db_closes_the_session():
    session = MagicMock()
    original, deps.SessionLocal = deps.SessionLocal, lambda: session
    try:
        dependency = deps.get_db()
        assert next(dependency) is session
        with pytest.raises(StopIteration):
            next(dependency)
    finally:
        deps.SessionLocal = original
    session.close.assert_called_once()


def test_start_up_seeding_adds_the_units_once_and_closes_its_session(mocker):
    session = MagicMock()
    session.query.return_value.filter.return_value.first.return_value = None
    mocker.patch.object(db_init, "SessionLocal", return_value=session)
    db_init.init_db()
    assert session.add.call_count > 20 and session.commit.call_count == 1
    session.close.assert_called_once()

    session = MagicMock()  # already seeded: nothing added
    mocker.patch.object(db_init, "SessionLocal", return_value=session)
    db_init.init_db()
    session.add.assert_not_called()
    session.close.assert_called_once()


def test_start_up_seeding_rolls_back_a_failed_check_and_still_seeds(mocker, caplog):
    session = MagicMock()
    session.query.side_effect = OperationalError("SELECT", {}, Exception("no table yet"))
    mocker.patch.object(db_init, "SessionLocal", return_value=session)
    with caplog.at_level(logging.WARNING):
        db_init.init_db()
    session.rollback.assert_called_once()
    assert session.commit.call_count == 1
    assert "Couldn't check for the standard units" in caplog.text
