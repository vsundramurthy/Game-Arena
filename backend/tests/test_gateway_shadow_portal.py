from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from app.gateway_shadow_portal import install_shadow_portal
from app.gateway_tools import _ARENA
from app.model_gateway import create_gateway


def test_shadow_portal_uses_the_selected_requester_and_keeps_results_out_of_the_list():
    async def call(method, *, name, arguments):
        assert method == "tools/call" and arguments["environment"] == "local"
        if name == "ping_shadow_gateway":
            return {"structuredContent": {"online": True, "available_slots": 4}}
        if name == "list_my_shadow_requests":
            assert arguments["actor"] == "ryan"
            return {"structuredContent": {"requests": [{"request_id": 2, "pr_number": 532,
                    "status": "completed", "request": "private prompt", "result": "private result"}]}}
        assert name == "get_shadow_result" and arguments["request_id"] == 2
        if arguments["actor"] != "ryan":
            return {"isError": True}
        return {"structuredContent": {"status": "completed", "result": "private result"}}

    rpc = AsyncMock(side_effect=call)
    session = SimpleNamespace(url=f"{_ARENA}/mcp", rpc=rpc)
    router = SimpleNamespace(
        store=SimpleNamespace(profiles=lambda: [{"actor": "ryan"}, {"actor": "sam"}, {"actor": "chatgpt"}]),
        tools=SimpleNamespace(session=AsyncMock(return_value=({"write": True}, session, []))),
    )

    def browser_request(request):
        if request.headers.get("x-gateway-csrf") != "test-csrf":
            raise HTTPException(403)

    app = FastAPI()
    install_shadow_portal(app, router, browser_request)
    with TestClient(app) as client:
        url = "/local/shadow-requests"
        headers = {"x-gateway-csrf": "test-csrf"}
        assert client.post(url).status_code == 403
        assert client.post(url, headers=headers).json()["profiles"] == ["ryan", "sam"]
        assert client.post(url, params={"actor": "unregistered"}, headers=headers).status_code == 404
        rpc.assert_not_awaited()

        queue = client.post(url, params={"actor": "ryan"}, headers=headers).json()
        assert queue["gateway"]["online"] is True
        assert queue["requests"][0]["request_id"] == 2
        assert "request" not in queue["requests"][0] and "result" not in queue["requests"][0]
        result_url = url + "/result"
        request = {"actor": "ryan", "request_id": 2}
        assert client.post(result_url, params=request).status_code == 403
        assert client.post(result_url, params=request, headers=headers).json()["result"] == "private result"
        denied = client.post(result_url, params={**request, "actor": "sam"}, headers=headers)
        assert denied.status_code == 502 and "private result" not in denied.text


def test_shadow_queue_route_takes_precedence_over_generic_gateway_settings(tmp_path):
    origin = "http://127.0.0.1:8765"
    app = create_gateway(8765, tmp_path / "gateway.json")
    with TestClient(app, base_url=origin) as client:
        assert client.get("/shadow-requests").status_code == 200
        session = client.get("/local/session").json()
        headers = {"Origin": origin, "X-Gateway-CSRF": session["csrf"]}
        response = client.post("/local/shadow-requests", headers=headers)
        assert response.status_code == 200 and response.json()["profiles"] == []
