from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from app.gateway_shadow_portal import install_shadow_portal
from app.gateway_tools import _ARENA
from app.model_gateway import create_gateway


def test_log_shows_every_agent_on_the_account_and_needs_the_page_token():
    entries = [{"request_id": 2, "requester": "claude", "profile": "chatgpt", "skill": "review", "status": "running"}]
    detail = {"request_id": 2, "steps": [{"tool": "github_claim_review"}], "result": None}
    replies = {(): {"gateway": {"online": True}, "entries": entries}, ("request_id",): {"entry": detail}}

    async def call(method, *, name, arguments):
        assert (method, name) == ("tools/call", "read_shadow_log")
        if arguments.get("request_id") == 9:
            return {"isError": True}
        return {"structuredContent": replies[tuple(arguments)]}

    rpc = AsyncMock(side_effect=call)
    row = {"write": True, "enabled": True}
    router = SimpleNamespace(tools=SimpleNamespace(rows={"arena": row}, session=AsyncMock(
        return_value=(row, SimpleNamespace(url=f"{_ARENA}/mcp", rpc=rpc), []))))

    def browser_request(request):
        if request.headers.get("x-gateway-csrf") != "test-csrf":
            raise HTTPException(403)

    app = FastAPI()
    install_shadow_portal(app, router, browser_request)
    with TestClient(app) as client:
        url, headers = "/local/shadow-requests", {"x-gateway-csrf": "test-csrf"}
        assert client.post(url).status_code == 403
        assert client.post(url + "/result", params={"request_id": 2}).status_code == 403
        rpc.assert_not_awaited()
        assert client.post(url, headers=headers).json()["entries"] == entries
        assert client.post(url + "/result", params={"request_id": 2}, headers=headers).json() == detail
        denied = client.post(url + "/result", params={"request_id": 9}, headers=headers)
        assert denied.status_code == 502 and "chatgpt" in denied.json()["detail"]
        row["write"] = False
        assert client.post(url, headers=headers).status_code == 409


def test_log_routes_take_precedence_over_generic_gateway_settings(tmp_path):
    origin = "http://127.0.0.1:8765"
    app = create_gateway(8765, tmp_path / "gateway.json")
    with TestClient(app, base_url=origin) as client:
        assert client.get("/shadow-requests").status_code == 200
        session = client.get("/local/session").json()
        headers = {"Origin": origin, "X-Gateway-CSRF": session["csrf"]}
        response = client.post("/local/shadow-requests", headers=headers)
        assert response.status_code == 409 and "Connect Game Arena" in response.json()["detail"]
        assert 'id="shadow-agent-log"' in client.get("/").text
