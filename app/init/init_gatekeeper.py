import datetime
import uuid
from typing import Literal, Union, get_args, get_origin

from fastapi import HTTPException
from core import settings

from api.api_v1.endpoints import operator, pest_model, rule, tool, unit, model, disease, fuzzy_risk, crop, threat_model
from utils.gatekeeper_client import GatekeeperClient


def _type_token(annotation) -> str:
    origin = get_origin(annotation)
    if origin is Union:
        args = [a for a in get_args(annotation) if a is not type(None)]
        return _type_token(args[0]) if args else "string"
    if origin is Literal:
        return "string"
    if annotation is int:
        return "int"
    if annotation is float:
        return "float"
    if annotation is str:
        return "string"
    if annotation is datetime.date:
        return "date"
    if annotation is uuid.UUID:
        return "uuid"
    return "string"


def _build_params(route) -> str | None:
    fields = route.dependant.query_params
    if not fields:
        return None
    parts = []
    for f in fields:
        token = _type_token(f.field_info.annotation)
        if f.field_info.is_required():  # FastAPI's own ModelField.required said the same; newer versions dropped it
            parts.append(f"{f.alias}={{{token}}}")
        else:
            parts.append(f"{f.alias}?={{{token}}}")
    return "&".join(parts)


def register_apis_to_gatekeeper():
    client = GatekeeperClient(str(settings.GATEKEEPER_BASE_URL))

    # Login
    try:
        tokens = client.login(
            username=str(settings.GATEKEEPER_USERNAME),
            password=str(settings.GATEKEEPER_PASSWORD),
        )
    except HTTPException:
        return

    access = tokens["access"]
    refresh = tokens["refresh"]

    # Register APIs: every route of these routers, under its prefix. The routes are read from the routers
    # themselves, because FastAPI 0.13x and later no longer copies routes into a router that includes them.
    routers_to_register = (
        ("/operator", operator.router),
        ("/pest-model", pest_model.router),
        ("/rule", rule.router),
        ("/tool", tool.router),
        ("/unit", unit.router),
        ("/model", model.router),
        ("/disease", disease.router),
        ("/fuzzy-risk", fuzzy_risk.router),
        ("/crop", crop.router),
        ("/threat-model", threat_model.router),
    )

    # Group by path: merge methods, keep first non-None params (GET typically precedes POST)
    route_groups: dict[str, dict] = {}
    for prefix, router in routers_to_register:
        for api in router.routes:
            path = prefix + api.path
            if path not in route_groups:
                route_groups[path] = {"methods": [], "params": None}
            route_groups[path]["methods"].extend(list(api.methods))
            if not route_groups[path]["params"]:
                route_groups[path]["params"] = _build_params(api)

    for path, info in route_groups.items():
        try:
            payload = {
                "base_url": "http://{}:{}/".format(settings.SERVICE_NAME, settings.SERVICE_PORT),
                "service_name": settings.SERVICE_NAME,
                "endpoint": "api/v1/" + path.lstrip("/"),
                "methods": info["methods"],
            }
            if info["params"]:
                payload["params"] = info["params"]
            client.register_service(access_token=access, payload=payload)
        except HTTPException:
            try:
                client.logout(refresh)
            except HTTPException:
                return
            return

    # Logout
    try:
        client.logout(refresh)
    except HTTPException:
        return

    return
