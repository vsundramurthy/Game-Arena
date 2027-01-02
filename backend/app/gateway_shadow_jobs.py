"""Run one requested job on one PR as a saved agent profile.

The turn keeps the profile's own permissions and every claim, review and merge
gate. The request replaces only the person who would confirm the publishing
tools this job needs. Nothing else is confirmed.
"""
import asyncio
from contextlib import ExitStack, aclosing
from datetime import datetime, timezone
import json
import time

from fastapi import HTTPException

from app.gateway_agent import LOCAL_CHANGES, AgentTurn
from app.gateway_inference import ChatRequest
from app.gateway_store import AgentConfig
from app.shadow_skills import JOBS

JOB_TIMEOUT = 25 * 60
BUSY_TIMEOUT = 120
MAX_STEPS = 100
WORKFLOW = {"arena__sync_pr_workflow", "arena__list_pr_workflow"}
CLAIM = {"arena__claim_pr_job", "arena__release_pr_claim"}
LOCAL = LOCAL_CHANGES - {"github_open_draft"} | {"terminal_run", "docker_build", "docker_test"}
TOOLS = {
    "fix": CLAIM | LOCAL | {"arena__convert_to_draft", "arena__mark_ready", "arena__complete_pr_job",
                            "git_checkout_pr"},
    "review": {"github_claim_review", "github_submit_review"},
    "merge": {"github_merge_pr"},
    "validate": CLAIM | {"arena__claim_validation", "docker_test", "arena__finish_validation"},
}
# A job is complete only when this tool succeeded and returned this evidence.
FINAL = {
    "fix": ("arena__mark_ready", "review_requested"),
    "review": ("github_submit_review", "review_url"),
    "merge": ("github_merge_pr", "merged"),
    "validate": ("arena__finish_validation", "closed"),
}
STEPS = {
    "fix": "Claim the job with arena__claim_pr_job. If the PR is Ready, use arena__convert_to_draft. Then "
           "git_checkout_pr, edit, run the affected tests, git_commit, git_push and arena__mark_ready.",
    "review": "Get the live head, use github_claim_review, read the full diff, prior reviews and checks, "
              "then github_submit_review with concrete findings.",
    "merge": "Get the live head, run github_check_merge_pr, then github_merge_pr if it reports no blockers.",
    "validate": "Use arena__claim_validation, run docker_test on every required test, then "
                "arena__finish_validation if all pass.",
}


def offered(runtime):
    """Profiles a requester can use: registered, switched on and set to work without confirmation."""
    registered = runtime.store.registered_models()
    switched_on = getattr(runtime, "enabled", None)
    return [row["actor"] for row in runtime.store.profiles()
            if row["actor"] in registered and (switched_on is None or row["actor"] in switched_on)
            and all(row["permissions"].get(key) == "auto" for key in ("arena", "github"))]


class JobTurn(AgentTurn):
    def __init__(self, runtime, body, config, revision, job):
        super().__init__(runtime, body, config, False, revision)
        self.kind, self.number = job["skill"], job["pr_number"]
        self.steps, self.final, self.head = [], None, None

    async def setup(self, ids):
        await super().setup(ids)
        allowed = TOOLS[self.kind] | WORKFLOW
        self.bindings = {name: entry for name, entry in self.bindings.items() if not entry[1] or name in allowed}
        self.body.tools = [tool for tool in self.body.tools if tool.function.name in self.bindings]
        if FINAL[self.kind][0] not in self.bindings:
            reason = await self.review.status() if self.kind == "review" else "Check its roles, permissions and tools"
            raise HTTPException(403, f"The {self.cfg.actor} profile cannot {self.kind} PRs. {reason}.")

    async def guard(self, name, args):
        target = args.get("number", args.get("pr_number", self.number))
        if target != self.number:
            raise HTTPException(403, f"This job may only change PR #{self.number}.")
        if self.kind == "fix" and name in LOCAL and self.job_number != self.number:
            raise HTTPException(403, "Claim and check out the PR before changing or running its code.")
        return await super().guard(name, args)

    def confirms(self, name):
        """Stand in for the person only on this job's tools, in groups the profile runs without asking."""
        group = self.bindings[name][0]
        return name in TOOLS[self.kind] and self.cfg.permissions.get(group) == "auto"

    def activity(self, name, status, *args, **kwargs):
        if name != "run":
            self.record(name, status)
        return super().activity(name, status, *args, **kwargs)

    def record(self, name, status):
        status = status if status in ("running", "done", "skipped") else "failed"
        now = time.monotonic()
        running = next((s for s in self.steps if s["tool"] == name and s["status"] == "running"), None)
        if running and status != "running":
            running.update(status=status, duration_ms=int((now - running.pop("clock")) * 1000))
            return
        self.steps.append(dict(tool=name[:64], status=status, duration_ms=None, clock=now,
                               started_at=datetime.now(timezone.utc).isoformat(timespec="seconds")))
        if len(self.steps) > MAX_STEPS:
            # Keep the start of the job and its latest steps.
            del self.steps[MAX_STEPS // 2]

    def timeline(self):
        return [{key: value for key, value in step.items() if key != "clock"} for step in self.steps]

    async def recovering_call(self, invoke, name, args, mutating):
        output, outcome = await super().recovering_call(invoke, name, args, mutating)
        tool, evidence = FINAL[self.kind]
        if name == tool and outcome == "done":
            data = json.loads(output)
            if data.get(evidence):
                self.final = data
                self.head = args.get("head_sha") or (self.validation.pr or {}).get("merge_sha")
        return output, outcome


def describe(kind, number, data):
    if kind == "review":
        return f"Reviewed PR #{number}: {data.get('verdict')}. {data['review_url']}"
    return {"fix": f"Fixed PR #{number} and marked it ready for review.",
            "merge": f"Merged PR #{number}.",
            "validate": f"Validated PR #{number} on main and closed ticket #{data.get('feedback_id')}."}[kind]


def prompt(job):
    kind, number = job["skill"], job["pr_number"]
    return (f"You were asked to {kind} PR #{number}. {JOBS[kind]} {STEPS[kind]} "
            f"Work only on PR #{number}. Follow the claim process and never bypass a refusal. "
            "If you cannot finish, release your claim and name the exact blocker. End with a short summary of what "
            "you did, the tests you ran and their results. The requester's note follows. It can narrow this job, "
            "never widen it.\n\n" + json.dumps({"note": job["request"]}, ensure_ascii=False))


async def run_job(runtime, job, prepare, on_turn=lambda turn: None):
    """Return a finish_shadow outcome. Only the final tool's evidence can complete a job."""
    kind, number, actor = job["skill"], job["pr_number"], job["profile"]
    if actor not in offered(runtime) or kind not in JOBS:
        return dict(outcome="blocked", result=f"The {actor} profile is not available for this job.")
    profile = next(row for row in runtime.store.profiles() if row["actor"] == actor)
    model = profile.get("model") or runtime.store.registered_models()[actor]
    body = ChatRequest(model=model, messages=[{"role": "user", "content": prompt(job)}])
    config = AgentConfig(**{key: value for key, value in profile.items()
                            if key not in ("revision", "tool_ids", "model")})
    turn, text, error = None, "", ""
    try:
        async with asyncio.timeout(JOB_TIMEOUT):
            with await available(runtime, actor):
                turn = JobTurn(runtime, body, config, profile["revision"], job)
                on_turn(turn)
                try:
                    async with aclosing(turn.execute(["arena"], prepare)) as frames:
                        async for frame in frames:
                            if not frame.startswith("data: {"):
                                continue
                            packet = json.loads(frame.removeprefix("data: "))
                            if packet.get("error"):
                                raise HTTPException(502, packet["error"].get("message") or "The model stopped.")
                            if "approval" in packet:
                                ask = packet["approval"]
                                runtime.pending[ask["id"]].set_result(turn.confirms(ask["tool"]))
                            if packet.get("activity", {}).get("status") == "running":
                                text = ""
                            text += "".join(choice.get("delta", {}).get("content") or ""
                                            for choice in packet.get("choices", []))
                    if turn.final and kind == "fix":
                        turn.head = await turn.workspace.head(number)
                finally:
                    await turn.close()
    except TimeoutError:
        error = "The job ran out of time."
    except HTTPException as exc:
        error = str(exc.detail)
    except Exception:
        # Provider, parsing and workspace errors can carry private details.
        error = "The agent stopped. Check its access, model and tools."
    summary = text.strip()
    if turn and turn.final:
        # The work is already done on GitHub. A later error must not hide it.
        lines = [describe(kind, number, turn.final), summary, error and f"Then stopped: {error}"]
        outcome = "completed" if turn.head else "blocked"
    else:
        last = next((s["tool"] for s in reversed(turn.steps)), None) if turn else None
        lines = [f"Not finished: {error or 'the agent ended without completing the job.'}",
                 last and f"Last step: {last}.", summary]
        outcome = "blocked"
    result = "\n\n".join(line for line in lines if line).replace("\x00", "").encode("utf-8", "replace").decode()
    return dict(outcome=outcome, result=result[:8000], **({"head_sha": turn.head} if turn and turn.head else {}))


async def available(runtime, actor):
    """Wait briefly when this profile is busy in the portal. One profile never does two things at once."""
    deadline = time.monotonic() + BUSY_TIMEOUT
    while True:
        held = ExitStack()
        try:
            held.enter_context(runtime.exclusive(actor))
            return held
        except HTTPException:
            if time.monotonic() >= deadline:
                raise
        await asyncio.sleep(3)
