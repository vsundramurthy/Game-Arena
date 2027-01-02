"""Exercise remote request, outbound SSE, private result and lease recovery."""
import asyncio
import json
import os
import socket
import threading
import time
from types import SimpleNamespace

from fastapi import FastAPI
import httpx
import pytest
import uvicorn

from app import feedback_mcp, gateway_shadow_worker, shadow_requests
from app.db import get_connection
from app.shadow_skills import MODEL, SKILLS
from test_agent_work import ALICE, BOB, LOCAL, register, work_db  # noqa: F401

CALLER = {"actor": "claude", "environment": "cloud"}
ARGS = {**CALLER, "pr_number": 529, "skill": "code-review",
        "request": "Can a rules-only pass hide another failure?", "request_key": "review-529"}
HEAD = "a" * 40


@pytest.fixture
def shadow_db(work_db):
    shadow_requests.init_shadow_requests()
    with get_connection() as conn:
        conn.execute("TRUNCATE shadow_requests RESTART IDENTITY")
    for identity in (ALICE, BOB):
        register(identity, CALLER)
        register(identity, LOCAL)
    yield


def test_private_boundary_dedup_and_fenced_recovery(shadow_db):
    create = shadow_requests.dispatch("request_shadow", ARGS, ALICE)
    assert shadow_requests.dispatch("request_shadow", ARGS, ALICE) == create
    with pytest.raises(shadow_requests.ShadowRequestError, match="fresh request key"):
        shadow_requests.dispatch("request_shadow", {**ARGS, "request": "different"}, ALICE)
    rid = create["request_id"]
    with pytest.raises(shadow_requests.ShadowRequestError, match="not found"):
        shadow_requests.dispatch("get_shadow_result", {**CALLER, "request_id": rid}, BOB)
    assert shadow_requests.dispatch("claim_shadow", {}, BOB)["job"] is None
    first = shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"]
    assert first["request_id"] == rid
    assert shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"] is None
    with get_connection() as conn:
        conn.execute("UPDATE shadow_requests SET lease_expires_at = now() - interval '1 second'")
    second = shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"]
    assert first["session_id"] != second["session_id"]
    args = dict(request_id=rid, outcome="completed", head_sha=HEAD, result="Private findings")
    for wrong_identity, token in ((ALICE, first["lease_token"]), (BOB, second["lease_token"])):
        with pytest.raises(shadow_requests.ShadowRequestError, match="lease expired"):
            shadow_requests.dispatch("finish_shadow", {**args, "lease_token": token}, wrong_identity)
    shadow_requests.dispatch("finish_shadow", {**args, "lease_token": second["lease_token"]}, ALICE)
    assert shadow_requests.dispatch("get_shadow_result", {**CALLER, "request_id": rid}, ALICE)["result"] == args["result"]


@pytest.fixture
def live_mcp(shadow_db, monkeypatch):
    monkeypatch.setenv("SHADOW_DIRECT_DATABASE_URL", os.environ["DATABASE_URL"])
    monkeypatch.setattr(feedback_mcp.mcp_oauth, "configured", lambda: True)
    monkeypatch.setattr(feedback_mcp.mcp_oauth, "public_origin", lambda request: str(request.base_url).rstrip("/"))
    monkeypatch.setattr(feedback_mcp.mcp_oauth, "verify_access_token",
                        lambda token, origin: {"external-claude": ALICE, "gateway-worker": ALICE,
                                               "unrelated": BOB}.get(token))
    server_app = FastAPI()
    server_app.include_router(feedback_mcp.router)
    socket_ = socket.socket()
    socket_.bind(("127.0.0.1", 0))
    address = f"http://127.0.0.1:{socket_.getsockname()[1]}"
    server = uvicorn.Server(uvicorn.Config(server_app, lifespan="off", log_level="warning"))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [socket_]}, daemon=True)
    thread.start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(.02)
    assert server.started
    try:
        yield address
    finally:
        server.should_exit = True
        thread.join(timeout=5)
        socket_.close()
        assert not thread.is_alive()


class ReadOnlyWorkspace:
    async def live_pr(self, number):
        assert number == 529
        return dict(state="open", base="main", head_sha=HEAD, title="Rules checks")

    async def head(self, number):
        return HEAD

    async def _review_read(self, name, args):
        assert name == "github_pr_diff" and args["head_sha"] == HEAD
        return json.dumps({"files": [{"filename": "ci.py", "patch": "+check()"}], "next_offset": None})


def test_external_mcp_sse_worker_round_trip(live_mcp, monkeypatch):
    monkeypatch.setattr(gateway_shadow_worker, "_ARENA", live_mcp)

    async def exercise():
        transport = httpx.AsyncHTTPTransport(local_address="127.0.0.2", trust_env=False)
        async with httpx.AsyncClient(transport=transport) as external, httpx.AsyncClient(trust_env=False) as worker:
            async def call(client, bearer, name, **args):
                response = await client.post(live_mcp + "/mcp", headers={"Authorization": "Bearer " + bearer},
                                             json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                                   "params": {"name": name, "arguments": args}})
                response.raise_for_status()
                return response.json()["result"]

            async def worker_rpc(method, name, arguments):
                assert method == "tools/call"
                return await call(worker, "gateway-worker", name, **arguments)

            async def prepare(model, prompt):
                assert model == MODEL and ARGS["request"] in prompt
                assert SKILLS["code-review"] in prompt and HEAD in prompt

                async def stream():
                    yield 'data: {"choices":[{"delta":{"content":"Private finding"}}]}\n\n'
                    yield "data: [DONE]\n\n"

                return stream()

            session = SimpleNamespace(url=live_mcp + "/mcp", rpc=worker_rpc,
                                      headers={"Authorization": "Bearer gateway-worker"})
            headers = {"Authorization": "Bearer gateway-worker"}
            assert (await external.get(live_mcp + "/mcp/shadow-events")).status_code == 401
            async with worker.stream("GET", live_mcp + "/mcp/shadow-events", headers=headers) as response:
                assert response.status_code == 200
                lines = response.aiter_lines()
                assert await anext(lines) == ": ready"
                created = await call(external, "external-claude", "request_shadow", **ARGS)
                rid = created["structuredContent"]["request_id"]
                async for line in lines:
                    if line == "event: shadow-ready":
                        break
                else:
                    pytest.fail("SSE did not wake the worker")
            # Reconnect before the claim. The durable queued request must still wake the worker.
            assert await gateway_shadow_worker.wait_for_request(session)
            job = (await gateway_shadow_worker.rpc(session, "claim_shadow"))["job"]
            assert job["request_id"] == rid
            await gateway_shadow_worker.complete(session, ReadOnlyWorkspace(), job, prepare)
            result = (await call(external, "external-claude", "get_shadow_result",
                                 **CALLER, request_id=rid))["structuredContent"]
            assert result["status"] == "completed" and result["head_sha"] == HEAD
            assert result["mode"] == "shadow" and result["session_id"] == job["session_id"]
            assert result["result"] == "Private finding"
            assert (await call(external, "unrelated", "get_shadow_result", **CALLER, request_id=rid))["isError"]
    asyncio.run(exercise())
