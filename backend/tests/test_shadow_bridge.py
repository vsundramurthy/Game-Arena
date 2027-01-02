"""Exercise remote request, outbound SSE, private result and lease recovery."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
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
from app.gateway_auth import GatewayAuthError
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
    assert not create["gateway"]["online"] and "No gateway is listening" in create["message"]
    duplicate = shadow_requests.dispatch("request_shadow", ARGS, ALICE)
    assert duplicate["existing"] and duplicate["request_id"] == create["request_id"]
    with pytest.raises(shadow_requests.ShadowRequestError, match="fresh request key"):
        shadow_requests.dispatch("request_shadow", {**ARGS, "request": "different"}, ALICE)
    rid = create["request_id"]
    with pytest.raises(shadow_requests.ShadowRequestError, match="not found"):
        shadow_requests.dispatch("get_shadow_result", {**CALLER, "request_id": rid}, BOB)
    assert shadow_requests.dispatch("claim_shadow", {}, BOB)["job"] is None
    first = shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"]
    assert first["request_id"] == rid
    running = shadow_requests.dispatch("request_shadow", ARGS, ALICE)
    assert running["existing"] and running["status"] == "running" and running["session_id"] == first["session_id"]
    assert shadow_requests.dispatch("request_shadow", {**ARGS, "request_key": "new-chat"}, ALICE)["request_id"] == rid
    other_actor = {"actor": "sam", "environment": "cloud"}
    register(ALICE, other_actor)
    with pytest.raises(shadow_requests.ShadowRequestError, match="already has an active shadow"):
        shadow_requests.dispatch("request_shadow", {**ARGS, **other_actor}, ALICE)
    assert shadow_requests.dispatch("list_my_shadow_requests", CALLER, BOB)["requests"] == []
    listed = shadow_requests.dispatch("list_my_shadow_requests", CALLER, ALICE)["requests"]
    assert listed[0]["request_id"] == rid and listed[0]["status"] == "running" and "result" not in listed[0]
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
    assert shadow_requests.dispatch("request_shadow", ARGS, ALICE)["status"] == "completed"


def test_gateway_ping_reports_four_slots_and_offline_expiry(shadow_db):
    def ping(identity=ALICE):
        return shadow_requests.dispatch("ping_shadow_gateway", CALLER, identity)

    assert ping() == {"online": False, "accepting_jobs": False, "active_jobs": 0,
                      "capacity": 4, "available_slots": 0, "profiles": []}
    shadow_requests.dispatch("heartbeat_shadow_gateway", {"worker_id": "a" * 32, "online": True}, ALICE)
    assert ping()["available_slots"] == 4
    assert not ping(BOB)["online"]
    for index in range(4):
        receipt = shadow_requests.dispatch("request_shadow", {
            **ARGS, "pr_number": 529 + index, "request_key": f"job-{index}",
        }, ALICE)
        assert receipt["gateway"]["accepting_jobs"]
    jobs = [shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"] for _ in range(4)]
    assert len({job["session_id"] for job in jobs}) == 4
    assert ping() == {"online": True, "accepting_jobs": False, "active_jobs": 4,
                      "capacity": 4, "available_slots": 0, "profiles": []}
    waiting = shadow_requests.dispatch("request_shadow", {**ARGS, "pr_number": 533, "request_key": "job-4"}, ALICE)
    assert "online and busy" in waiting["message"]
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


def test_simultaneous_requests_for_one_pr_converge_on_one_job(shadow_db):
    def submit(key):
        return shadow_requests.dispatch("request_shadow", {**ARGS, "request_key": key}, ALICE)

    with ThreadPoolExecutor(max_workers=2) as pool:
        receipts = list(pool.map(submit, ["first-chat", "second-chat"]))
    assert len({receipt["request_id"] for receipt in receipts}) == 1
    assert sorted(receipt["existing"] for receipt in receipts) == [False, True]
    assert shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"]["pr_number"] == 529
    assert shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"] is None


JOB = {**CALLER, "pr_number": 529, "skill": "review", "profile": "chatgpt",
       "request": "Review the queue change", "request_key": "job-529"}
WORKER = "e" * 32
STEP = {"tool": "github_claim_review", "status": "done", "started_at": "2027-01-02T10:00:00+00:00", "duration_ms": 90}


def offer(*profiles, worker=WORKER):
    shadow_requests.dispatch("heartbeat_shadow_gateway", {
        "worker_id": worker, "online": True, "profiles": list(profiles)}, ALICE)


def claim(worker=WORKER):
    return shadow_requests.dispatch("claim_shadow", {"worker_id": worker} if worker else {}, ALICE)["job"]


def test_profile_job_needs_an_online_gateway_that_offers_the_profile(shadow_db):
    def refused(match, **changes):
        with pytest.raises(shadow_requests.ShadowRequestError, match=match):
            shadow_requests.dispatch("request_shadow", {**JOB, **changes}, ALICE)

    refused("No online gateway offers the chatgpt profile. Offered now: none")
    offer("chatgpt", "ryan")
    refused("other than the shadow", profile="claude")
    refused("need a profile", profile=None)
    refused("supported skill", skill="code-review")
    assert shadow_requests.dispatch("ping_shadow_gateway", CALLER, ALICE)["profiles"] == ["chatgpt", "ryan"]
    shadow_requests.dispatch("request_shadow", JOB, ALICE)
    refused("still doing another job", skill="merge", request_key="merge-529")
    # An older gateway sends no worker ID. It never receives a job it cannot run.
    assert claim(worker=None) is None and claim(worker="f" * 32) is None
    job = claim()
    assert (job["profile"], job["skill"]) == ("chatgpt", "review")


def test_profile_runs_one_job_at_a_time_and_an_interrupted_job_is_never_replayed(shadow_db):
    offer("chatgpt")
    first = shadow_requests.dispatch("request_shadow", JOB, ALICE)["request_id"]
    shadow_requests.dispatch("request_shadow", {**JOB, "pr_number": 530, "request_key": "job-530"}, ALICE)
    assert claim()["request_id"] == first
    assert claim() is None and not shadow_requests.pending(ALICE)
    with get_connection() as conn:
        conn.execute("UPDATE shadow_requests SET lease_expires_at = now() - interval '1 second' "
                     "WHERE request_id = %s", (first,))
    assert claim()["pr_number"] == 530
    lost = shadow_requests.dispatch("get_shadow_result", {**CALLER, "request_id": first}, ALICE)
    assert lost["status"] == "expired"


def test_job_steps_are_tracked_renewed_private_and_kept_for_thirty_days(shadow_db):
    offer("chatgpt")
    rid = shadow_requests.dispatch("request_shadow", JOB, ALICE)["request_id"]
    job = claim()
    proof = {"request_id": rid, "lease_token": job["lease_token"]}
    with get_connection() as conn:
        conn.execute("UPDATE shadow_requests SET lease_expires_at = now() + interval '5 seconds'")
    for _ in range(2):  # A repeated delivery does not duplicate steps.
        shadow_requests.dispatch("report_shadow_progress", {**proof, "steps": [STEP]}, ALICE)
    with get_connection() as conn:
        assert conn.execute("SELECT lease_expires_at > now() + interval '2 minutes' AS renewed "
                            "FROM shadow_requests").fetchone()["renewed"]
    with pytest.raises(shadow_requests.ShadowRequestError, match="ISO start time"):
        shadow_requests.dispatch("report_shadow_progress", {**proof, "steps": [{**STEP, "started_at": "x"}]}, ALICE)
    with pytest.raises(shadow_requests.ShadowRequestError, match="lease expired"):
        shadow_requests.dispatch("report_shadow_progress", {**proof, "steps": []}, BOB)
    shadow_requests.dispatch("finish_shadow", {**proof, "outcome": "completed", "head_sha": HEAD,
                                               "result": "Reviewed PR #529"}, ALICE)
    with pytest.raises(shadow_requests.ShadowRequestError, match="lease expired"):
        shadow_requests.dispatch("report_shadow_progress", {**proof, "steps": []}, ALICE)
    with get_connection() as conn:
        conn.execute("UPDATE shadow_requests SET created_at = now() - interval '29 days'")
    row = shadow_requests.dispatch("get_shadow_result", {**CALLER, "request_id": rid}, ALICE)
    assert row["steps"] == [STEP] and row["actor"] == "chatgpt" and row["mode"] == "job"
    assert shadow_requests.dispatch("list_my_shadow_requests", CALLER, ALICE)["requests"][0]["profile"] == "chatgpt"
    with get_connection() as conn:
        conn.execute("UPDATE shadow_requests SET created_at = now() - interval '31 days'")
    assert shadow_requests.dispatch("list_my_shadow_requests", CALLER, ALICE)["requests"] == []


def test_log_covers_every_requester_on_the_account_and_no_other_account(shadow_db):
    offer("chatgpt")
    other = {"actor": "sam", "environment": "cloud"}
    register(ALICE, other)
    rid = shadow_requests.dispatch("request_shadow", JOB, ALICE)["request_id"]
    shadow_requests.dispatch("request_shadow", {**ARGS, **other, "pr_number": 530}, ALICE)
    job = claim()
    shadow_requests.dispatch("report_shadow_progress", {
        "request_id": rid, "lease_token": job["lease_token"],
        "steps": [STEP, {**STEP, "tool": "github_submit_review", "status": "running", "duration_ms": None}]}, ALICE)
    log = shadow_requests.dispatch("read_shadow_log", {}, ALICE)
    assert [(e["requester"], e["profile"], e["status"]) for e in log["entries"]] == [
        ("sam", None, "queued"), ("claude", "chatgpt", "running")]
    assert log["entries"][1]["last_step"]["tool"] == "github_submit_review"
    assert log["entries"][1]["started_at"] == STEP["started_at"] and log["gateway"]["profiles"] == ["chatgpt"]
    assert all("lease_token" not in entry and "request" not in entry for entry in log["entries"])
    entry = shadow_requests.dispatch("read_shadow_log", {"request_id": rid}, ALICE)["entry"]
    assert entry["request"] == JOB["request"] and len(entry["steps"]) == 2 and "lease_token" not in entry
    assert shadow_requests.dispatch("read_shadow_log", {}, BOB)["entries"] == []
    with pytest.raises(shadow_requests.ShadowRequestError, match="not found"):
        shadow_requests.dispatch("read_shadow_log", {"request_id": rid}, BOB)


def test_invalid_text_gets_a_clear_error_without_losing_the_claim(shadow_db):
    for value in ("bad\x00request", "\ud800"):
        with pytest.raises(shadow_requests.ShadowRequestError, match="request contains invalid|request contains an invalid"):
            shadow_requests.dispatch("request_shadow", {**ARGS, "request": value}, ALICE)
    created = shadow_requests.dispatch("request_shadow", ARGS, ALICE)
    job = shadow_requests.dispatch("claim_shadow", {}, ALICE)["job"]
    args = {"request_id": created["request_id"], "lease_token": job["lease_token"],
            "outcome": "completed", "head_sha": HEAD}
    with pytest.raises(shadow_requests.ShadowRequestError, match="result contains an invalid character"):
        shadow_requests.dispatch("finish_shadow", {**args, "result": "bad\x00result"}, ALICE)
    shadow_requests.dispatch("finish_shadow", {**args, "result": "Valid private result"}, ALICE)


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
        assert 529 <= number <= 533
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
                **ARGS, "pr_number": 529 + index, "request_key": f"parallel-{index}",
            }))["structuredContent"]["request_id"] for index in range(4)]
            worker = asyncio.create_task(gateway_shadow_worker.serve_session(
                router, row, session, ReadOnlyWorkspace(), prepare, "b" * 32, set(), "github:51001"))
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


def test_luna_sign_in_failure_returns_blocked_and_worker_accepts_next_job(live_mcp, monkeypatch):
    monkeypatch.setattr(gateway_shadow_worker, "_ARENA", live_mcp)

    async def exercise():
        async with httpx.AsyncClient(trust_env=False) as client:
            async def call(name, arguments):
                response = await client.post(live_mcp + "/mcp", headers={"Authorization": "Bearer gateway-worker"},
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                          "params": {"name": name, "arguments": arguments}})
                response.raise_for_status()
                result = response.json()["result"]
                assert not result["isError"], result
                return result

            async def worker_rpc(method, name, arguments):
                return await call(name, arguments)

            async def status_for(request_id):
                async with asyncio.timeout(6):
                    while True:
                        result = (await call("get_shadow_result", {
                            **CALLER, "request_id": request_id,
                        }))["structuredContent"]
                        if result["status"] in ("completed", "blocked"):
                            return result
                        await asyncio.sleep(.05)

            session = SimpleNamespace(url=live_mcp + "/mcp", rpc=worker_rpc,
                                      headers={"Authorization": "Bearer gateway-worker"})
            row = {"expires": time.time() + 600}
            router = SimpleNamespace(tools=SimpleNamespace(rows={"arena": row}))
            attempts = 0

            async def prepare(model, prompt):
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise GatewayAuthError("Simulated refresh failure")

                async def stream():
                    yield 'data: {"choices":[{"delta":{"content":"Private findings"}}]}\n\n'
                    yield "data: [DONE]\n\n"

                return stream()

            worker = asyncio.create_task(gateway_shadow_worker.serve_session(
                router, row, session, ReadOnlyWorkspace(), prepare, "c" * 32, set(), "github:51001"))
            try:
                first = (await call("request_shadow", ARGS))["structuredContent"]["request_id"]
                blocked = await status_for(first)
                assert blocked["status"] == "blocked" and "Luna availability" in blocked["result"]
                second = (await call("request_shadow", {**ARGS, "request_key": "next-after-auth"}))[
                    "structuredContent"]["request_id"]
                assert (await status_for(second))["result"] == "Private findings"
                assert not worker.done()
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
    asyncio.run(exercise())


def test_dropped_stream_and_refused_result_do_not_cancel_other_reviews(live_mcp, monkeypatch):
    monkeypatch.setattr(gateway_shadow_worker, "_ARENA", live_mcp)

    async def exercise():
        async with httpx.AsyncClient(trust_env=False) as client:
            async def call(name, arguments):
                response = await client.post(live_mcp + "/mcp", headers={"Authorization": "Bearer gateway-worker"},
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                          "params": {"name": name, "arguments": arguments}})
                response.raise_for_status()
                return response.json()["result"]

            ids = [(await call("request_shadow", {
                **ARGS, "pr_number": 529 + index, "request_key": f"reconnect-{index}",
            }))[
                "structuredContent"]["request_id"] for index in range(2)]
            refused, delivered, started, release = (asyncio.Event() for _ in range(4))
            active = 0

            async def worker_rpc(method, name, arguments):
                if name == "finish_shadow" and arguments["request_id"] == ids[0]:
                    refused.set()
                    return {"isError": True}
                response = await call(name, arguments)
                if name == "finish_shadow" and not response["isError"]:
                    delivered.set()
                return response

            session = SimpleNamespace(url=live_mcp + "/mcp", rpc=worker_rpc,
                                      headers={"Authorization": "Bearer gateway-worker"})
            first_row, next_row = {"expires": time.time() + 600}, {"expires": time.time() + 600, "write": True}

            async def refreshed_session(_):
                return next_row, session, []

            router = SimpleNamespace(tools=SimpleNamespace(
                rows={"arena": first_row}, session=refreshed_session))
            waits = 0

            async def wait(_session):
                nonlocal waits
                waits += 1
                if waits == 1:
                    return True
                if waits == 2:
                    await asyncio.wait_for(started.wait(), 5)
                    raise httpx.ReadError("Simulate a dropped event connection")
                await asyncio.Event().wait()

            monkeypatch.setattr(gateway_shadow_worker, "wait_for_request", wait)

            async def prepare(model, prompt):
                async def stream():
                    nonlocal active
                    active += 1
                    if active == 2:
                        started.set()
                    try:
                        await release.wait()
                        yield 'data: {"choices":[{"delta":{"content":"Private findings after reconnect"}}]}\n\n'
                        yield "data: [DONE]\n\n"
                    finally:
                        active -= 1
                return stream()

            jobs = set()
            workspace = ReadOnlyWorkspace()
            with pytest.raises(httpx.ReadError, match="dropped event"):
                await gateway_shadow_worker.serve_session(
                    router, first_row, session, workspace, prepare, "d" * 32, jobs, "github:51001")
            assert active == 2 and len(jobs) == 2 and all(not task.done() for task in jobs)
            router.tools.rows["arena"] = next_row
            worker = asyncio.create_task(gateway_shadow_worker.serve_session(
                router, next_row, session, workspace, prepare, "d" * 32, jobs, "github:51001"))
            try:
                release.set()
                await asyncio.wait_for(asyncio.gather(refused.wait(), delivered.wait()), 5)
                row = (await call("get_shadow_result", {**CALLER, "request_id": ids[1]}))["structuredContent"]
                assert row["result"] == "Private findings after reconnect"
                assert not worker.done()
                with get_connection() as conn:
                    assert conn.execute("SELECT attempts FROM shadow_requests WHERE request_id = %s",
                                        (ids[1],)).fetchone()["attempts"] == 1
            finally:
                worker.cancel()
                await asyncio.gather(worker, *jobs, return_exceptions=True)
    asyncio.run(exercise())
