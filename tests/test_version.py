"""GET /version: the commit this image was built from, for the GateKeeper's version check."""

from fastapi.testclient import TestClient

import main


def test_version_reports_the_commit_without_a_sign_in(monkeypatch):
    monkeypatch.setenv("OPENAGRI_COMMIT", "0a1b2c3d4e5f")
    response = TestClient(main.app).get("/version")   # outside "with": the start-up work doesn't run
    assert response.status_code == 200
    assert response.json() == {"service": "pdm", "commit": "0a1b2c3d4e5f"}


def test_an_image_built_without_a_commit_says_so(monkeypatch):
    monkeypatch.delenv("OPENAGRI_COMMIT", raising=False)
    assert TestClient(main.app).get("/version").json() == {"service": "pdm", "commit": ""}


def test_version_is_neither_documented_nor_registered_with_the_gatekeeper():
    assert "/version" not in main.app.openapi()["paths"]
    # The GateKeeper registration takes its routes from the API router's routers; /version is on the app itself.
    from api.api_v1.api import api_router
    assert all(getattr(route, "path", None) != "/version" for route in api_router.routes)
