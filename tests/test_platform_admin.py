"""
Deleting or importing the shared crops, risk models and diseases takes a platform admin: every farm on the
installation uses them, and an editor's account could empty the catalogue with one request. Reading them, and
adding or editing, is unchanged. Without GateKeeper the service's own accounts are its operators', so they pass.
"""
import uuid
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from api import deps
from app.api.api_v1.endpoints.crop import router as crop_router
from models.crop import Crop


def test_require_platform_admin_refuses_everyone_else(monkeypatch):
    monkeypatch.setattr(deps, "_is_platform_admin", lambda token: False)
    with pytest.raises(HTTPException) as error:
        deps.require_platform_admin("token")
    assert error.value.status_code == 403
    assert "platform admins" in error.value.detail


def test_require_platform_admin_lets_an_admin_through(monkeypatch):
    monkeypatch.setattr(deps, "_is_platform_admin", lambda token: True)
    assert deps.require_platform_admin("token") == "token"


def test_without_gatekeeper_the_services_own_accounts_pass(monkeypatch):
    monkeypatch.setattr(deps.settings, "USING_GATEKEEPER", False)
    monkeypatch.setattr(deps.settings, "DISABLE_AUTH", False)
    assert deps.require_platform_admin("token") == "token"


@pytest.fixture
def client():
    app = FastAPI()
    app.include_router(crop_router)
    app.dependency_overrides[deps.get_db] = lambda: MagicMock(spec=Session)
    app.dependency_overrides[deps.get_jwt] = lambda: "token"
    with TestClient(app) as c:
        yield c


def _crop():
    obj = MagicMock(spec=Crop)
    obj.id = uuid.uuid4()
    obj.name = "Olive"
    obj.description = None
    return obj


def test_an_editor_cannot_delete_a_crop(client, mocker):
    mocker.patch.object(deps, "_is_platform_admin", return_value=False)
    crud = mocker.patch("app.api.api_v1.endpoints.crop.crud")
    response = client.delete(f"/{uuid.uuid4()}/")
    assert response.status_code == 403
    crud.crop.remove.assert_not_called()


def test_a_platform_admin_can_delete_a_crop(client, mocker):
    mocker.patch.object(deps, "_is_platform_admin", return_value=True)
    crud = mocker.patch("app.api.api_v1.endpoints.crop.crud")
    crop = _crop()
    crud.crop.get.return_value = crop
    crud.crop.remove.return_value = crop
    response = client.delete(f"/{crop.id}/")
    assert response.status_code == 200
    crud.crop.remove.assert_called_once()
