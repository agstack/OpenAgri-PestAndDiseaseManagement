"""
Registration of the service's endpoints with GateKeeper at start-up.

GateKeeper's client is replaced by a fake that records every call, so nothing leaves the test. The registration
reads the routes of the endpoint routers and each route's query parameters; FastAPI 0.13x and later no longer copies
routes into a router that includes them and dropped ModelField.required, which broke start-up in another service
once, so both are checked here.
"""
import init.init_gatekeeper as init_gatekeeper
from api.api_v1.endpoints import crop, disease, fuzzy_risk, model, operator, pest_model, rule, threat_model, tool, unit

ROUTERS = (
    ("/operator", operator.router), ("/pest-model", pest_model.router), ("/rule", rule.router), ("/tool", tool.router),
    ("/unit", unit.router), ("/model", model.router), ("/disease", disease.router), ("/fuzzy-risk", fuzzy_risk.router),
    ("/crop", crop.router), ("/threat-model", threat_model.router),
)


def _register(monkeypatch):
    calls = []

    class FakeClient:
        def __init__(self, base_url):
            calls.append(("init", base_url))

        def login(self, username, password):
            calls.append(("login", None))
            return {"access": "access-token", "refresh": "refresh-token"}

        def register_service(self, access_token, payload):
            calls.append(("register", payload))
            return type("Response", (), {"ok": True, "status_code": 201})()

        def logout(self, refresh_token):
            calls.append(("logout", refresh_token))

    monkeypatch.setattr(init_gatekeeper, "GatekeeperClient", FakeClient)
    init_gatekeeper.register_apis_to_gatekeeper()
    return calls


def test_every_route_is_registered_under_its_prefix_with_its_methods(monkeypatch):
    calls = _register(monkeypatch)
    registered = {p["endpoint"]: sorted(p["methods"]) for kind, p in calls if kind == "register"}
    expected = {}
    for prefix, router in ROUTERS:
        for route in router.routes:
            expected.setdefault("api/v1/" + (prefix + route.path).lstrip("/"), []).extend(route.methods)
    assert registered == {endpoint: sorted(methods) for endpoint, methods in expected.items()}


def test_query_parameters_are_described_with_their_types_and_optional_ones_marked(monkeypatch):
    calls = _register(monkeypatch)
    params = {p["endpoint"]: p.get("params") for kind, p in calls if kind == "register"}
    assert params["api/v1/model/{model_ids}/risk-index/forecast/"] == (
        "parcel_id={int}&past_days?={int}&forecast_days?={int}&formatting?={string}"
    )


def test_signs_in_first_and_signs_out_at_the_end(monkeypatch):
    calls = _register(monkeypatch)
    assert calls[1][0] == "login"
    assert calls[-1] == ("logout", "refresh-token")
