"""Read-only browser log of what every shadow agent did on this account."""
from pathlib import Path
from typing import Annotated

from fastapi import HTTPException, Query, Request
from fastapi.responses import FileResponse

from app.gateway_shadow_worker import ShadowUnavailable, rpc
from app.gateway_tools import _ARENA
from app.shadow_skills import ACTOR

WEB = Path(__file__).with_name("shadow_portal_web")
ASSETS = {"shadow-requests.css", "shadow-requests.js"}
RequestId = Annotated[int, Query(ge=1, le=2**53 - 1)]


def install_shadow_portal(app, router, browser_request):
    async def read(**arguments):
        if not router.tools.rows.get("arena", {}).get("enabled"):
            raise HTTPException(409, "Connect Game Arena in the Agent Portal to view the log.")
        row, session, _ = await router.tools.session("arena")
        if session.url != _ARENA + "/mcp" or not row.get("write"):
            raise HTTPException(409, "Reconnect Game Arena with write access to view the log.")
        try:
            return await rpc(session, "read_shadow_log", **arguments)
        except ShadowUnavailable:
            raise HTTPException(502, f"The log is unavailable. Check that {ACTOR} is a registered, "
                                     "enabled local agent.") from None

    @app.get("/shadow-requests")
    async def shadow_index():
        return FileResponse(WEB / "index.html")

    @app.get("/shadow-requests/assets/{name}")
    async def shadow_asset(name: str):
        if name not in ASSETS:
            raise HTTPException(404)
        return FileResponse(WEB / name)

    @app.post("/local/shadow-requests")
    async def shadow_log(request: Request):
        browser_request(request)
        return await read()

    @app.post("/local/shadow-requests/result")
    async def shadow_entry(request: Request, request_id: RequestId):
        browser_request(request)
        return (await read(request_id=request_id))["entry"]
