"""Read-only browser view of private shadow requests for local profiles."""
from pathlib import Path
from typing import Annotated

from fastapi import HTTPException, Query, Request
from fastapi.responses import FileResponse

from app.gateway_shadow_worker import ShadowUnavailable, rpc
from app.gateway_tools import _ARENA
from app.shadow_skills import ACTOR, MODEL

WEB = Path(__file__).with_name("shadow_portal_web")
ASSETS = {"shadow-requests.css", "shadow-requests.js"}
Actor = Annotated[str, Query(pattern=r"^[a-z][a-z0-9]*(-[a-z0-9]+)*$", max_length=32)]
RequestId = Annotated[int, Query(ge=1, le=2**53 - 1)]


def install_shadow_portal(app, router, browser_request):
    def profiles():
        return [profile["actor"] for profile in router.store.profiles() if profile["actor"] != ACTOR]

    async def read(actor, name, **arguments):
        if actor not in profiles():
            raise HTTPException(404, "Select an existing requesting agent.")
        row, session, _ = await router.tools.session("arena")
        if session.url != _ARENA + "/mcp" or not row.get("write"):
            raise HTTPException(409, "Connect Game Arena with write access to view private shadow requests.")
        try:
            return await rpc(session, name, actor=actor, environment="local", **arguments)
        except ShadowUnavailable:
            raise HTTPException(502, "Shadow data is unavailable for this agent. Check its Game Arena registration.") from None

    @app.get("/shadow-requests")
    async def shadow_index():
        return FileResponse(WEB / "index.html")

    @app.get("/shadow-requests/assets/{name}")
    async def shadow_asset(name: str):
        if name not in ASSETS:
            raise HTTPException(404)
        return FileResponse(WEB / name)

    @app.post("/local/shadow-requests")
    async def shadow_queue(request: Request, actor: Actor | None = None):
        browser_request(request)
        if actor is None:
            return {"profiles": profiles(), "shadow_actor": ACTOR, "model": MODEL}
        gateway = await read(actor, "ping_shadow_gateway")
        data = await read(actor, "list_my_shadow_requests")
        fields = ("request_id", "pr_number", "skill", "created_at", "status")
        return {"gateway": gateway, "requests": [
            {key: item.get(key) for key in fields} for item in data["requests"]
        ]}

    @app.post("/local/shadow-requests/result")
    async def shadow_result(request: Request, actor: Actor, request_id: RequestId):
        browser_request(request)
        result = await read(actor, "get_shadow_result", request_id=request_id)
        return {key: result.get(key) for key in ("status", "result", "head_sha", "finished_at")}
