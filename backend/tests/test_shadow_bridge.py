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
        conn.execute("TRUNCATE shadow_requests, shadow_gateways RESTART IDENTITY")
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


def test_gateway_ping_reports_four_slots_and_offline_expiry(shadow_db):
    def ping(identity=ALICE):
        return shadow_requests.dispatch("ping_shadow_gateway", CALLER, identity)

    assert ping() == {"online": False, "accepting_jobs": False, "active_jobs": 0,
                      "capacity": 4, "available_slots": 0}
    shadow_requests.dispatch("heartbeat_shadow_gateway", {"worker_id": "a" * 32, "online": True}, ALICE)
    assert ping()["available_slots"] == 4
    assert not ping(BOB)["online"]
    for index in range(5):
        shadow_requests.dispatch("request_shadow", {**ARGS, "request_key": f"job-{index}"}, ALICE)
    jobs = [shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"] for _ in range(4)]
    assert len({job["session_id"] for job in jobs}) == 4
    assert ping() == {"online": True, "accepting_jobs": False, "active_jobs": 4,
                      "capacity": 4, "available_slots": 0}
    assert shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"] is None
    first = jobs[0]
    shadow_requests.dispatch("finish_shadow", {
        "request_id": first["request_id"], "lease_token": first["lease_token"],
        "outcome": "completed", "head_sha": HEAD, "result": "Private findings",
    }, ALICE)
    assert ping()["accepting_jobs"] and ping()["available_slots"] == 1
    assert shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"]
    with get_connection() as conn:
        conn.execute("UPDATE shadow_gateways SET expires_at = now() - interval '1 second'")
    assert not ping()["online"] and not ping()["accepting_jobs"]


@pytest.fixture
def live_mcp(shadow_db, monkeypatch):
    monkeypatch.setenv("DATABASE_URL_UNPOOLED", os.environ["DATABASE_URL"])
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


def test_gateway_runs_four_shadows_and_reports_capacity(live_mcp, monkeypatch):
    monkeypatch.setattr(gateway_shadow_worker, "_ARENA", live_mcp)

    async def exercise():
        async with httpx.AsyncClient(trust_env=False) as client:
            async def call(bearer, name, arguments):
                response = await client.post(live_mcp + "/mcp", headers={"Authorization": "Bearer " + bearer},
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                          "params": {"name": name, "arguments": arguments}})
                response.raise_for_status()
                result = response.json()["result"]
                assert not result["isError"], result
                return result

            async def worker_rpc(method, name, arguments):
                return await call("gateway-worker", name, arguments)

            session = SimpleNamespace(url=live_mcp + "/mcp", rpc=worker_rpc,
                                      headers={"Authorization": "Bearer gateway-worker"})
            row = {"expires": time.time() + 600}
            router = SimpleNamespace(tools=SimpleNamespace(rows={"arena": row}))
            release, at_capacity = asyncio.Event(), asyncio.Event()
            active = 0

            async def prepare(model, prompt):
                async def stream():
                    nonlocal active
                    active += 1
                    try:
                        if active == 4:
                            at_capacity.set()
                        await release.wait()
                        yield 'data: {"choices":[{"delta":{"content":"Private finding"}}]}\n\n'
                        yield "data: [DONE]\n\n"
                    finally:
                        active -= 1
                return stream()

            ids = [(await call("external-claude", "request_shadow", {
                **ARGS, "request_key": f"parallel-{index}",
            }))["structuredContent"]["request_id"] for index in range(4)]
            worker = asyncio.create_task(gateway_shadow_worker.serve_session(
                router, row, session, ReadOnlyWorkspace(), prepare, "b" * 32))
            try:
                await asyncio.wait_for(at_capacity.wait(), 5)
                status = (await call("external-claude", "ping_shadow_gateway", CALLER))["structuredContent"]
                assert status["online"] and status["active_jobs"] == 4 and not status["accepting_jobs"]
                release.set()
                async with asyncio.timeout(5):
                    while True:
                        results = [(await call("external-claude", "get_shadow_result", {
                            **CALLER, "request_id": rid,
                        }))["structuredContent"] for rid in ids]
                        if all(row["status"] == "completed" for row in results):
                            break
                        await asyncio.sleep(.05)
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
            assert not (await call("external-claude", "ping_shadow_gateway", CALLER))["structuredContent"]["online"]
    asyncio.run(exercise())
