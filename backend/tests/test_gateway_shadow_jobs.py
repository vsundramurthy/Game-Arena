"""One profile job: scoped tools, one PR, proven completion and recorded steps."""
import asyncio
import json

from fastapi import HTTPException
import pytest

from app import gateway_shadow_worker
from app.gateway_agent import AgentTurn
from app.gateway_inference import _DONE, _sse
from app.gateway_router import Router
from app.gateway_shadow_jobs import offered, run_job
from app.gateway_workspace import Workspace, _definition

HEAD = "a" * 40
URL = "https://github.com/Jayesh-Gaming-World/Game-Arena/pull/7#pullrequestreview-1"
AUTO = {"github": "auto", "arena": "auto", "files": "auto", "docker": "auto"}


def job(kind="review", **extra):
    return dict(request_id=1, lease_token="b" * 48, skill=kind, pr_number=7, profile="chatgpt",
                request="Check the edge cases", **extra)


@pytest.fixture
def gateway(tmp_path, monkeypatch):
    runtime = Router(tmp_path / "auth.json").agents
    runtime.calls = []
    runtime.outputs = {"github_submit_review": {"review_url": URL, "verdict": "changes_requested"},
                       "github_merge_pr": {"merged": True}, "arena__mark_ready": {"review_requested": True},
                       "arena__finish_validation": {"closed": True, "feedback_id": 3}}

    async def setup(turn, ids):
        assert ids == ["arena"] and turn.scheduled is False

        async def invoke(name, args):
            runtime.calls.append((name, args))
            value = runtime.outputs.get(name, {"ok": True})
            if isinstance(value, Exception):
                raise value
            return json.dumps(value)
        for group, mutating, tool in Workspace.definitions():
            if group == "github":
                turn.add(group, mutating, tool, invoke)
        turn.add(*_definition("arena", True, "arena__mark_ready", "Mark ready.", pr_number=int), invoke)

    async def guard(turn, name, args):
        return None

    monkeypatch.setattr(AgentTurn, "setup", setup)
    monkeypatch.setattr(AgentTurn, "guard", guard)
    save(runtime, "chatgpt", AUTO)
    return runtime


def save(runtime, actor, permissions, registered=True):
    from app.gateway_store import AgentProfile
    runtime.store.edit_profile(actor, 0, AgentProfile(
        actor=actor, revision=0, model="luna", permissions=permissions, budget=100000,
        local_tools=[], tool_ids=["arena"]))
    if registered:
        runtime.store.registered(actor, "luna", "owner", save=True)


def model(*turns):
    """Each turn is a list of (tool, args), or the closing text."""
    turns = iter(turns)
    seen = []

    async def prepare(body):
        seen.append(body)
        step = next(turns)

        async def frames():
            if isinstance(step, str):
                yield _sse({"choices": [{"delta": {"content": step}, "finish_reason": "stop"}]})
            else:
                calls = [{"index": i, "id": f"c{i}", "function": {"name": n, "arguments": json.dumps(a)}}
                         for i, (n, a) in enumerate(step)]
                yield _sse({"choices": [{"delta": {"tool_calls": calls}, "finish_reason": "tool_calls"}]})
            yield _sse({"usage": {"prompt_tokens": 5, "completion_tokens": 5}})
            yield _DONE
        return frames()
    prepare.seen = seen
    return prepare


def review(number=7):
    return [("github_submit_review", dict(number=number, head_sha=HEAD, verdict="changes_requested", body="Bug"))]


def run(gateway, work, prepare):
    turns = []
    return asyncio.run(run_job(gateway, work, prepare, turns.append)), (turns or [None])[0]


def test_review_job_confirms_its_own_tools_and_records_every_step(gateway):
    prepare = model([("github_claim_review", dict(number=7, head_sha=HEAD))], review(), "Found one bug.")
    result, turn = run(gateway, job(), prepare)
    assert result["outcome"] == "completed" and result["head_sha"] == HEAD
    assert URL in result["result"] and "Found one bug." in result["result"]
    assert [name for name, _ in gateway.calls] == ["github_claim_review", "github_submit_review"]
    steps = turn.timeline()
    assert [(s["tool"], s["status"]) for s in steps] == [
        ("github_claim_review", "done"), ("github_submit_review", "done")]
    assert all(type(s["duration_ms"]) is int and "clock" not in s for s in steps)
    offered_tools = {tool.function.name for tool in prepare.seen[0].tools}
    assert "github_get_pr" in offered_tools and not offered_tools & {"git_push", "github_merge_pr", "github_open_draft"}
    assert not gateway.pending


def test_job_refuses_another_pr_before_the_tool_runs(gateway):
    result, _ = run(gateway, job(), model(review(number=8), "done"))
    assert result["outcome"] == "blocked" and "only change PR #7" in result["result"]
    assert gateway.calls == []


def test_model_cannot_use_a_tool_outside_the_job(gateway):
    merge = [("github_merge_pr", dict(number=7, head_sha=HEAD))]
    result, _ = run(gateway, job(), model(merge, "Merged it."))
    assert result["outcome"] == "blocked" and gateway.calls == []


def test_a_claim_of_success_without_the_final_tool_is_not_finished(gateway):
    result, _ = run(gateway, job("merge"), model("I merged the PR."))
    assert result["outcome"] == "blocked" and result["result"].startswith("Not finished")
    assert "head_sha" not in result


def test_final_tool_without_evidence_or_with_a_refusal_is_not_finished(gateway):
    call = [("github_merge_pr", dict(number=7, head_sha=HEAD))]
    gateway.outputs["github_merge_pr"] = {"merged": False}
    assert run(gateway, job("merge"), model(call, "Merged."))[0]["outcome"] == "blocked"
    gateway.outputs["github_merge_pr"] = HTTPException(403, "Main is red.")
    result, turn = run(gateway, job("merge"), model(call, "Merged."))
    assert result["outcome"] == "blocked" and turn.timeline()[-1]["status"] == "failed"


def test_completed_work_is_still_reported_when_the_model_fails_afterwards(gateway):
    calls = model([("github_merge_pr", dict(number=7, head_sha=HEAD))], "unused")

    async def prepare(body):
        if calls.seen:
            raise RuntimeError("provider detail")
        return await calls(body)
    result, _ = run(gateway, job("merge"), prepare)
    assert result["outcome"] == "completed" and "Merged PR #7" in result["result"]
    assert "provider detail" not in result["result"]


def test_fix_job_cannot_edit_before_checking_out_the_claimed_pr(gateway):
    commit = [("git_commit", dict(message="x", paths=["a.py"]))]
    result, _ = run(gateway, job("fix"), model(commit, "done"))
    assert "check out the PR" in result["result"] and gateway.calls == []


def test_fix_job_checks_out_edits_tests_pushes_and_marks_the_pr_ready(tmp_path, monkeypatch):
    """Use the real guard and checkout hand-off. Only GitHub, Git, Docker and Arena are replaced."""
    runtime = Router(tmp_path / "auth.json").agents
    save(runtime, "chatgpt", AUTO)
    pushed = "c" * 40
    done = []

    class Checkout:
        root = tmp_path

        def binding(self):
            return {"number": 7, "branch": "feat/x"}

        async def live_pr(self, number):
            return await live_pr(self, number)

        async def head(self, number):
            return agent.claim["head_sha"] if agent.claim else pushed

        async def pr_action(self, *args):
            raise AssertionError("The Arena agent is replaced in this test.")

        async def call(self, name, args):
            done.append(name)
            return {"git_push": pushed, "docker_test": "Exit 0\n1 passed"}.get(name, "ok")

    class Agent:
        identity = {"registered": True, "roles": ["build", "fix"]}
        claim = None

        def check_pre_work(self, feedback):
            pass

        async def check_claim(self, number):
            assert self.claim["pr_number"] == number

        async def after_push(self, number, head):
            self.claim["head_sha"] = head

        async def call(self, name, args):
            done.append(name)
            if name == "arena__claim_pr_job":
                self.claim = {"pr_number": args["pr_number"], "head_sha": HEAD}
            if name == "arena__mark_ready":
                self.claim = None
                return json.dumps({"review_requested": True})
            return json.dumps({"ok": True})

        async def close(self):
            pass

    agent = Agent()

    async def setup(turn, ids):
        turn.agent = agent
        runtime.local.configure(dict(enabled=True, selected=["files_write", "docker_test"]))
        for group, mutating, tool in Workspace.definitions():
            turn.add(group, mutating, tool, turn.workspace_call)
        for name in ("arena__claim_pr_job", "arena__mark_ready"):
            turn.add(*_definition("arena", True, name, name, pr_number=int), agent.call)

    async def checkout(workspace, number, head, verify):
        assert (number, head) == (7, HEAD)
        await verify()
        done.append("git_checkout_pr")
        return Checkout(), "Checked out PR #7"

    async def live_pr(workspace, number):
        return {"number": number, "draft": True, "head_sha": agent.claim["head_sha"]}

    async def clean(workspace):
        return {"dirty": False}

    monkeypatch.setattr(AgentTurn, "setup", setup)
    monkeypatch.setattr(Workspace, "live_pr", live_pr)
    monkeypatch.setattr("app.agent_sandbox.turn.checkout_job", checkout)
    monkeypatch.setattr("app.agent_sandbox.turn.workspace_status", clean)
    plan = [("arena__claim_pr_job", {"pr_number": 7}), ("git_checkout_pr", {"number": 7}),
            ("files_write", {"path": "a.py", "content": "x"}), ("docker_test", {"path": "backend/tests/test_a.py"}),
            ("git_commit", {"message": "Fix", "paths": ["a.py"]}), ("git_push", {}),
            ("arena__mark_ready", {"pr_number": 7})]
    result, turn = run(runtime, job("fix"), model(*[[step] for step in plan], "Fixed the bug. 1 test passed."))
    assert result["outcome"] == "completed", result
    assert result["head_sha"] == pushed and "marked it ready" in result["result"]
    assert done == [name for name, _ in plan]
    assert [(s["tool"], s["status"]) for s in turn.timeline()] == [(name, "done") for name in done]
    assert turn.job_number == 7


def test_profiles_that_ask_or_are_not_registered_or_switched_off_are_not_offered(gateway):
    save(gateway, "asks", {**AUTO, "github": "ask"})
    save(gateway, "reads", {"arena": "read"})
    save(gateway, "stranger", AUTO, registered=False)
    assert offered(gateway) == ["chatgpt"]
    result, turn = run(gateway, {**job(), "profile": "asks"}, model("unused"))
    assert result["outcome"] == "blocked" and turn is None
    gateway.enabled = {}
    assert offered(gateway) == []


def test_busy_profile_waits_then_reports_it(gateway, monkeypatch):
    monkeypatch.setattr("app.gateway_shadow_jobs.BUSY_TIMEOUT", 0)
    with gateway.exclusive("chatgpt"):
        result, _ = run(gateway, job(), model("unused"))
    assert "already working" in result["result"]
    with gateway.exclusive("chatgpt"):
        pass


def test_worker_reports_steps_then_the_result_and_stops_when_the_lease_is_lost(gateway, monkeypatch):
    sent = []

    async def publish(*, deadline, tool="finish_shadow", **data):
        sent.append((tool, data))

    prepare = model(review(), "Found one bug.")
    asyncio.run(gateway_shadow_worker.complete_job(gateway, job(), prepare, publish))
    assert sent[0][0] == "report_shadow_progress" and sent[0][1]["steps"] == []
    assert sent[-2][1]["steps"][-1]["tool"] == "github_submit_review"
    assert sent[-1][0] == "finish_shadow" and sent[-1][1]["outcome"] == "completed"

    started = asyncio.Event()

    async def hang(body):
        started.set()
        await asyncio.Event().wait()

    async def refuse(**data):
        if started.is_set():
            raise gateway_shadow_worker.ShadowUnavailable("lost")

    monkeypatch.setattr(gateway_shadow_worker, "REPORT_SECONDS", .01)
    monkeypatch.setattr(gateway_shadow_worker, "RENEW_SECONDS", 0)
    asyncio.run(asyncio.wait_for(gateway_shadow_worker.complete_job(gateway, job(), hang, refuse), 5))
    with gateway.exclusive("chatgpt"):
        pass
