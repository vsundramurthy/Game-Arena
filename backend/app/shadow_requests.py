"""Account-private queue for read-only shadow reviews and claimed profile jobs."""
from datetime import datetime
import re
import secrets

from psycopg.types.json import Jsonb

from app import agent_management, agent_work
from app.db import get_connection
from app.mcp_oauth import WRITE
from app.shadow_skills import ACTOR, JOBS, MAX_CONCURRENT, MODEL, SKILLS

CHANNEL = "arena_shadow_requests"
# A profile job writes to GitHub, so an interrupted one is never replayed.
ATTEMPTS = "CASE WHEN profile IS NULL THEN 3 ELSE 1 END"
READY = f"""finished_at IS NULL AND created_at > now() - interval '30 minutes'
           AND attempts < {ATTEMPTS} AND (lease_expires_at IS NULL OR lease_expires_at <= now())"""
VISIBLE = "created_at > now() - CASE WHEN profile IS NULL THEN interval '24 hours' ELSE interval '30 days' END"
FIELDS = ("request_id, requester, pr_number, skill, profile, steps, head_sha, outcome, result, "
          "created_at, finished_at, session_id")
# An online worker must offer the profile, and a profile does one job at a time.
OFFERED = """(profile IS NULL OR (
    EXISTS (SELECT 1 FROM shadow_gateways AS g WHERE g.account_id = shadow_requests.account_id
            AND g.expires_at > now() AND shadow_requests.profile = ANY(g.profiles) {worker})
    AND NOT EXISTS (SELECT 1 FROM shadow_requests AS busy WHERE busy.account_id = shadow_requests.account_id
            AND busy.profile = shadow_requests.profile AND busy.finished_at IS NULL
            AND busy.lease_expires_at > now())))"""
STATUS = f"""CASE WHEN finished_at IS NOT NULL THEN outcome
            WHEN lease_expires_at > now() THEN 'running'
            WHEN attempts >= {ATTEMPTS} OR created_at <= now() - interval '30 minutes' THEN 'expired'
            ELSE 'queued' END"""
SHA = re.compile(r"[0-9a-f]{40}")
TOKEN = re.compile(r"[0-9a-f]{48}")
PROFILE = re.compile(r"[a-z][a-z0-9]*(-[a-z0-9]+)*")


class ShadowRequestError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise ShadowRequestError(message)


def _safe_text(value, label):
    require(isinstance(value, str) and "\x00" not in value, f"{label} contains an invalid character.")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ShadowRequestError(f"{label} contains invalid Unicode.") from None
    return value.strip()


def init_shadow_requests():
    with get_connection() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('arena_shadow_schema'))")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS shadow_requests (
                request_id BIGSERIAL PRIMARY KEY,
                account_id TEXT NOT NULL,
                requester TEXT NOT NULL,
                request_key TEXT NOT NULL,
                pr_number INTEGER NOT NULL CHECK (pr_number > 0),
                skill TEXT NOT NULL,
                request TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                attempts INTEGER NOT NULL DEFAULT 0,
                session_id TEXT,
                lease_token TEXT,
                lease_expires_at TIMESTAMPTZ,
                head_sha TEXT,
                outcome TEXT CHECK (outcome IN ('completed','blocked')),
                result TEXT,
                finished_at TIMESTAMPTZ,
                UNIQUE (account_id, requester, request_key)
            )
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS shadow_requests_account_created
            ON shadow_requests (account_id, created_at)
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS shadow_gateways (
                account_id TEXT NOT NULL,
                worker_id TEXT NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (account_id, worker_id)
            )
        """)
        conn.execute("""
            ALTER TABLE shadow_requests ADD COLUMN IF NOT EXISTS profile TEXT,
                ADD COLUMN IF NOT EXISTS steps JSONB NOT NULL DEFAULT '[]'::jsonb
        """)
        conn.execute("ALTER TABLE shadow_gateways ADD COLUMN IF NOT EXISTS profiles TEXT[] NOT NULL DEFAULT '{}'")


def _offered(conn, identity):
    return [row["profile"] for row in conn.execute("""
        SELECT DISTINCT unnest(profiles) AS profile FROM shadow_gateways
        WHERE account_id = %s AND expires_at > now() ORDER BY profile
    """, (identity.user_id,)).fetchall()]


def _identity(conn, identity, actor, environment):
    require(WRITE in identity.scopes, "A Feedback MCP writer is required.")
    try:
        agent_work._authorize(conn, identity)
        row = agent_work._agent(conn, identity, {"actor": actor, "environment": environment})
        policy = agent_management.config_for_agent(conn, row, lock=False)
    except (agent_work.AgentWorkError, agent_management.AgentManagementError) as exc:
        raise ShadowRequestError("Register an approved agent before using the shadow bridge.") from exc
    require(policy["approved"] and policy["enabled"], "The registered agent must be enabled and approved.")


def worker_identity(identity):
    with get_connection() as conn:
        _identity(conn, identity, ACTOR, "local")


def pending(identity):
    with get_connection() as conn:
        _identity(conn, identity, ACTOR, "local")
        return conn.execute(f"""
            SELECT 1 FROM shadow_requests WHERE account_id = %s AND {READY} AND {OFFERED.format(worker="")}
            AND (SELECT count(*) FROM shadow_requests AS active
                WHERE active.account_id = %s AND active.finished_at IS NULL
                AND active.lease_expires_at > now()) < %s LIMIT 1
        """, (identity.user_id, identity.user_id, MAX_CONCURRENT)).fetchone() is not None


def _heartbeat(conn, identity, args):
    _identity(conn, identity, ACTOR, "local")
    worker_id = args["worker_id"]
    require(re.fullmatch(r"[0-9a-f]{32}", worker_id), "Invalid gateway worker ID.")
    profiles = sorted(set(args.get("profiles", [])))
    require(all(PROFILE.fullmatch(name) for name in profiles), "Invalid agent profile name.")
    conn.execute("DELETE FROM shadow_gateways WHERE account_id = %s AND expires_at <= now()", (identity.user_id,))
    if not args["online"]:
        conn.execute("DELETE FROM shadow_gateways WHERE account_id = %s AND worker_id = %s",
                     (identity.user_id, worker_id))
    else:
        conn.execute("""
            INSERT INTO shadow_gateways (account_id, worker_id, expires_at, profiles)
            VALUES (%s,%s,now() + interval '50 seconds',%s)
            ON CONFLICT (account_id, worker_id) DO UPDATE SET expires_at = EXCLUDED.expires_at,
                profiles = EXCLUDED.profiles
        """, (identity.user_id, worker_id, profiles))
    return {"online": args["online"]}


def _gateway_status(conn, identity):
    row = conn.execute("""
        SELECT EXISTS (SELECT 1 FROM shadow_gateways WHERE account_id = %s AND expires_at > now()) AS online,
               (SELECT count(*) FROM shadow_requests WHERE account_id = %s
                AND finished_at IS NULL AND lease_expires_at > now()) AS active
    """, (identity.user_id, identity.user_id)).fetchone()
    slots = max(0, MAX_CONCURRENT - row["active"]) if row["online"] else 0
    return {"online": row["online"], "accepting_jobs": slots > 0, "active_jobs": row["active"],
            "capacity": MAX_CONCURRENT, "available_slots": slots, "profiles": _offered(conn, identity)}


def _status(conn, identity, args):
    _identity(conn, identity, args["actor"], args["environment"])
    return _gateway_status(conn, identity)


def _receipt(conn, identity, request_id, *, existing):
    gateway = _gateway_status(conn, identity)
    request = conn.execute(f"""
        SELECT {STATUS} AS status, session_id FROM shadow_requests
        WHERE request_id = %s AND account_id = %s
    """, (request_id, identity.user_id)).fetchone()
    if existing and request["status"] != "queued":
        message = f"The existing request is {request['status']}. Use its request ID to check the result."
    elif not gateway["online"]:
        message = "No gateway is listening. The request is queued until a gateway reconnects or the request expires."
    elif not gateway["accepting_jobs"]:
        message = "The gateway is online and busy. The request is queued for a free slot."
    else:
        message = "The gateway is online and accepting jobs."
    return {"request_id": request_id, **request, "existing": existing, "gateway": gateway, "message": message}


def _create(conn, identity, args):
    actor, environment = args["actor"], args["environment"]
    _identity(conn, identity, actor, environment)
    profile = args.get("profile")
    require(actor != (profile or ACTOR), "Choose a requesting actor other than the shadow.")
    number, skill, task, key = (args[k] for k in ("pr_number", "skill", "request", "request_key"))
    task = _safe_text(task, "The request")
    key = _safe_text(key, "The request key")
    require(task and key and skill in (SKILLS if profile is None else JOBS),
            "Provide a request, a request key and a supported skill. Fix, review, merge and validate need a profile.")
    require(profile is None or PROFILE.fullmatch(profile), "Invalid agent profile name.")
    conn.execute("SELECT pg_advisory_xact_lock(hashtext('arena_shadow'), hashtext(%s))", (identity.user_id,))
    conn.execute("DELETE FROM shadow_requests WHERE account_id = %s AND NOT (" + VISIBLE + ")", (identity.user_id,))
    old = conn.execute("""
        SELECT request_id, pr_number, skill, profile, request FROM shadow_requests
        WHERE account_id = %s AND requester = %s AND request_key = %s
    """, (identity.user_id, actor, key)).fetchone()
    if old:
        require((old["pr_number"], old["skill"], old["profile"], old["request"]) == (number, skill, profile, task),
                "Use a fresh request key for a different request.")
        return _receipt(conn, identity, old["request_id"], existing=True)
    # Serialize by account above so two requests for one PR cannot both enter the queue.
    active = conn.execute(f"""
        SELECT request_id, requester, skill, profile FROM shadow_requests WHERE account_id = %s AND pr_number = %s
          AND finished_at IS NULL AND (lease_expires_at > now()
            OR (created_at > now() - interval '30 minutes' AND attempts < {ATTEMPTS}))
        ORDER BY request_id LIMIT 1
    """, (identity.user_id, number)).fetchone()
    if active:
        require(active["requester"] == actor, "This PR already has an active shadow on your account.")
        require((active["skill"], active["profile"]) == (skill, profile),
                f"Request {active['request_id']} is still doing another job on this PR. Wait for it to finish.")
        return _receipt(conn, identity, active["request_id"], existing=True)
    offered = _offered(conn, identity)
    require(profile is None or profile in offered,
            f"No online gateway offers the {profile} profile. Offered now: {', '.join(offered) or 'none'}.")
    counts = conn.execute("""
        SELECT count(*) FILTER (WHERE created_at > now() - interval '24 hours') AS total, count(*) FILTER (
          WHERE finished_at IS NULL AND created_at > now() - interval '30 minutes'
        ) AS pending FROM shadow_requests WHERE account_id = %s
    """, (identity.user_id,)).fetchone()
    require(counts["total"] < 30 and counts["pending"] < 5, "The private shadow queue is at its account limit.")
    row = conn.execute("""
        INSERT INTO shadow_requests (account_id, requester, request_key, pr_number, skill, request, profile)
        VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING request_id
    """, (identity.user_id, actor, key, number, skill, task, profile)).fetchone()
    conn.execute("SELECT pg_notify(%s, '')", (CHANNEL,))
    return _receipt(conn, identity, row["request_id"], existing=False)


def _read(conn, identity, args):
    _identity(conn, identity, args["actor"], args["environment"])
    row = conn.execute(f"""
        SELECT {FIELDS}, {STATUS} AS status
        FROM shadow_requests WHERE account_id = %s AND requester = %s AND request_id = %s AND {VISIBLE}
    """, (identity.user_id, args["actor"], args["request_id"])).fetchone()
    require(row is not None, "Private shadow request not found.")
    # The gateway picks a job's model from the saved profile.
    return {**row, "actor": row["profile"] or ACTOR, "model": None if row["profile"] else MODEL,
            "mode": "job" if row["profile"] else "shadow"}


def _list(conn, identity, args):
    _identity(conn, identity, args["actor"], args["environment"])
    rows = conn.execute(f"""
        SELECT request_id, request_key, pr_number, skill, profile, request, session_id, created_at, finished_at,
            {STATUS} AS status
        FROM shadow_requests WHERE account_id = %s AND requester = %s AND {VISIBLE}
        ORDER BY created_at DESC, request_id DESC LIMIT 30
    """, (identity.user_id, args["actor"])).fetchall()
    return {"requests": rows}


def _log(conn, identity, args):
    """Every shadow request on this account, for the gateway that ran them."""
    _identity(conn, identity, ACTOR, "local")
    if "request_id" in args:
        row = conn.execute(f"""
            SELECT {FIELDS}, request, {STATUS} AS status FROM shadow_requests
            WHERE account_id = %s AND request_id = %s AND {VISIBLE}
        """, (identity.user_id, args["request_id"])).fetchone()
        require(row is not None, "Shadow request not found.")
        return {"entry": row}
    rows = conn.execute(f"""
        SELECT request_id, requester, pr_number, skill, profile, created_at, finished_at,
               steps->-1 AS last_step, steps->0->>'started_at' AS started_at, {STATUS} AS status
        FROM shadow_requests WHERE account_id = %s AND {VISIBLE}
        ORDER BY request_id DESC LIMIT 100
    """, (identity.user_id,)).fetchall()
    return {"gateway": _gateway_status(conn, identity), "entries": rows}


def _claim(conn, identity, args):
    """A worker that sends no ID is an older gateway and only receives read-only reviews."""
    _identity(conn, identity, ACTOR, "local")
    worker_id = args.get("worker_id", "")
    conn.execute("SELECT pg_advisory_xact_lock(hashtext('arena_shadow'), hashtext(%s))", (identity.user_id,))
    return {"job": conn.execute(f"""
        UPDATE shadow_requests SET session_id = %s, lease_token = %s, lease_expires_at = now() + interval '3 minutes',
            attempts = attempts + 1
        WHERE request_id = (
            SELECT request_id FROM shadow_requests WHERE account_id = %s AND {READY} AND {OFFERED.format(worker="AND g.worker_id = %s")}
            AND (SELECT count(*) FROM shadow_requests AS active
                WHERE active.account_id = %s AND active.finished_at IS NULL
                AND active.lease_expires_at > now()) < %s
            ORDER BY request_id LIMIT 1 FOR UPDATE SKIP LOCKED
        ) RETURNING request_id, requester, pr_number, skill, profile, request, session_id, lease_token
    """, (secrets.token_hex(16), secrets.token_hex(24),
          identity.user_id, worker_id, identity.user_id, MAX_CONCURRENT)).fetchone()}


def _report(conn, identity, args):
    """Replace the whole step list, so a repeated delivery cannot duplicate a step. Renews the lease."""
    _identity(conn, identity, ACTOR, "local")
    for step in args["steps"]:
        _safe_text(step["tool"], "The step")
        try:
            datetime.fromisoformat(step["started_at"])
        except ValueError:
            raise ShadowRequestError("A step needs an ISO start time.") from None
    row = conn.execute("""
        UPDATE shadow_requests SET steps = %s, lease_expires_at = now() + interval '3 minutes'
        WHERE account_id = %s AND request_id = %s AND lease_token = %s AND profile IS NOT NULL
          AND finished_at IS NULL AND lease_expires_at > now()
        RETURNING request_id
    """, (Jsonb(args["steps"]), identity.user_id, args["request_id"], args["lease_token"])).fetchone()
    require(row is not None, "Shadow lease expired or was replaced.")
    return row


def _finish(conn, identity, args):
    _identity(conn, identity, ACTOR, "local")
    head, outcome = args.get("head_sha"), args["outcome"]
    result = _safe_text(args["result"], "The result")
    require(TOKEN.fullmatch(args["lease_token"]) and result and
            (head is None and outcome == "blocked" or head is not None and SHA.fullmatch(head)),
            "Invalid shadow result.")
    row = conn.execute("""
        UPDATE shadow_requests SET head_sha = %s, outcome = %s, result = %s, finished_at = now(),
            lease_token = NULL, lease_expires_at = NULL
        WHERE account_id = %s AND request_id = %s AND lease_token = %s
          AND finished_at IS NULL AND lease_expires_at > now()
        RETURNING request_id
    """, (head, outcome, result, identity.user_id, args["request_id"], args["lease_token"])).fetchone()
    require(row is not None, "Shadow lease expired or was replaced.")
    conn.execute("SELECT pg_notify(%s, '')", (CHANNEL,))
    return row


def dispatch(name, args, identity):
    with get_connection() as conn:
        if name == "request_shadow":
            return _create(conn, identity, args)
        if name == "get_shadow_result":
            return _read(conn, identity, args)
        if name == "list_my_shadow_requests":
            return _list(conn, identity, args)
        if name == "read_shadow_log":
            return _log(conn, identity, args)
        if name == "claim_shadow":
            return _claim(conn, identity, args)
        if name == "report_shadow_progress":
            return _report(conn, identity, args)
        if name == "finish_shadow":
            return _finish(conn, identity, args)
        if name == "ping_shadow_gateway":
            return _status(conn, identity, args)
        if name == "heartbeat_shadow_gateway":
            return _heartbeat(conn, identity, args)
    raise ShadowRequestError("Unknown shadow operation.")


def string(max_length):
    return {"type": "string", "minLength": 1, "maxLength": max_length}


_CALLER = {"actor": string(32), "environment": {"type": "string", "enum": ["local", "cloud"]}}
_ID = {"type": "integer", "minimum": 1, "maximum": 2**53 - 1}
_STEP = {"type": "object", "additionalProperties": False,
         "required": ["tool", "status", "started_at", "duration_ms"], "properties": {
             "tool": string(64), "started_at": string(40),
             "status": {"type": "string", "enum": ["running", "done", "failed", "skipped"]},
             "duration_ms": {"type": ["integer", "null"], "minimum": 0}}}
OPTIONAL = {"request_shadow": {"profile"}, "heartbeat_shadow_gateway": {"profiles"},
            "claim_shadow": {"worker_id"}, "read_shadow_log": {"request_id"}, "finish_shadow": {"head_sha"}}
TOOLS = {
    "request_shadow": ("Request a private Luna code-review, or give a fix, review, merge or validate job on one PR "
                       "to a saved agent profile such as chatgpt", {
        **_CALLER, "pr_number": {**_ID, "maximum": 2**31 - 1},
        "skill": {"type": "string", "enum": [*SKILLS, *JOBS]}, "request": string(1000),
        "request_key": string(100), "profile": string(32),
    }),
    "get_shadow_result": ("Read your shadow request's status, steps and result", {**_CALLER, "request_id": _ID}),
    "list_my_shadow_requests": ("List private shadow requests for your registered actor", _CALLER),
    "read_shadow_log": ("Gateway only. Read what every shadow on your account did, or one request in full",
                        {"request_id": _ID}),
    "ping_shadow_gateway": ("Check whether your Luna gateway is online and accepting shadow jobs", _CALLER),
    "heartbeat_shadow_gateway": ("Report a live gateway worker to your private shadow queue", {
        "worker_id": string(32), "online": {"type": "boolean"},
        "profiles": {"type": "array", "maxItems": 50, "items": string(32)},
    }),
    "claim_shadow": ("Claim a queued private shadow request for your account", {"worker_id": string(32)}),
    "report_shadow_progress": ("Record the steps of a claimed shadow job and renew its lease", {
        "request_id": _ID, "lease_token": string(48),
        "steps": {"type": "array", "maxItems": 100, "items": _STEP},
    }),
    "finish_shadow": ("Return private findings without a GitHub post", {
        "request_id": _ID, "lease_token": string(48), "head_sha": string(40),
        "outcome": {"type": "string", "enum": ["completed", "blocked"]}, "result": string(8000),
    }),
}
