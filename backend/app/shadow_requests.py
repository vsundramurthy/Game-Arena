"""Account-private queue for proposal-only shadow sessions."""
import re
import secrets

from app import agent_management, agent_work
from app.db import get_connection
from app.mcp_oauth import WRITE
from app.shadow_skills import ACTOR, MAX_CONCURRENT, MODEL, SKILLS

CHANNEL = "arena_shadow_requests"
READY = """finished_at IS NULL AND created_at > now() - interval '30 minutes'
           AND attempts < 3 AND (lease_expires_at IS NULL OR lease_expires_at <= now())"""
VISIBLE = "created_at > now() - interval '24 hours'"
FIELDS = "request_id, requester, pr_number, skill, head_sha, outcome, result, finished_at, session_id"
SHA = re.compile(r"[0-9a-f]{40}")
TOKEN = re.compile(r"[0-9a-f]{48}")


class ShadowRequestError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise ShadowRequestError(message)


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
            SELECT 1 FROM shadow_requests WHERE account_id = %s AND {READY}
            AND (SELECT count(*) FROM shadow_requests AS active
                WHERE active.account_id = %s AND active.finished_at IS NULL
                AND active.lease_expires_at > now()) < %s LIMIT 1
        """, (identity.user_id, identity.user_id, MAX_CONCURRENT)).fetchone() is not None


def _heartbeat(conn, identity, args):
    _identity(conn, identity, ACTOR, "local")
    worker_id = args["worker_id"]
    require(re.fullmatch(r"[0-9a-f]{32}", worker_id), "Invalid gateway worker ID.")
    conn.execute("DELETE FROM shadow_gateways WHERE account_id = %s AND expires_at <= now()", (identity.user_id,))
    if not args["online"]:
        conn.execute("DELETE FROM shadow_gateways WHERE account_id = %s AND worker_id = %s",
                     (identity.user_id, worker_id))
    else:
        conn.execute("""
            INSERT INTO shadow_gateways (account_id, worker_id, expires_at)
            VALUES (%s,%s,now() + interval '50 seconds')
            ON CONFLICT (account_id, worker_id) DO UPDATE SET expires_at = EXCLUDED.expires_at
        """, (identity.user_id, worker_id))
    return {"online": args["online"]}


def _status(conn, identity, args):
    _identity(conn, identity, args["actor"], args["environment"])
    row = conn.execute("""
        SELECT EXISTS (SELECT 1 FROM shadow_gateways WHERE account_id = %s AND expires_at > now()) AS online,
               (SELECT count(*) FROM shadow_requests WHERE account_id = %s
                AND finished_at IS NULL AND lease_expires_at > now()) AS active
    """, (identity.user_id, identity.user_id)).fetchone()
    slots = max(0, MAX_CONCURRENT - row["active"]) if row["online"] else 0
    return {"online": row["online"], "accepting_jobs": slots > 0, "active_jobs": row["active"],
            "capacity": MAX_CONCURRENT, "available_slots": slots}


def _create(conn, identity, args):
    actor, environment = args["actor"], args["environment"]
    _identity(conn, identity, actor, environment)
    require(actor != ACTOR, "Choose a requesting actor other than the shadow.")
    number, skill, task, key = (args[k] for k in ("pr_number", "skill", "request", "request_key"))
    task = task.strip()
    require(task and skill in SKILLS, "Provide a supported skill and a nonempty request.")
    conn.execute("SELECT pg_advisory_xact_lock(hashtext('arena_shadow'), hashtext(%s))", (identity.user_id,))
    conn.execute("DELETE FROM shadow_requests WHERE account_id = %s AND NOT (" + VISIBLE + ")", (identity.user_id,))
    old = conn.execute("""
        SELECT request_id, pr_number, skill, request FROM shadow_requests
        WHERE account_id = %s AND requester = %s AND request_key = %s
    """, (identity.user_id, actor, key)).fetchone()
    if old:
        require((old["pr_number"], old["skill"], old["request"]) == (number, skill, task),
                "Use a fresh request key for a different request.")
        return {"request_id": old["request_id"]}
    counts = conn.execute("""
        SELECT count(*) AS total, count(*) FILTER (
          WHERE finished_at IS NULL AND created_at > now() - interval '30 minutes'
        ) AS pending FROM shadow_requests WHERE account_id = %s
    """, (identity.user_id,)).fetchone()
    require(counts["total"] < 30 and counts["pending"] < 5, "The private shadow queue is at its account limit.")
    row = conn.execute("""
        INSERT INTO shadow_requests (account_id, requester, request_key, pr_number, skill, request)
        VALUES (%s,%s,%s,%s,%s,%s) RETURNING request_id
    """, (identity.user_id, actor, key, number, skill, task)).fetchone()
    conn.execute("SELECT pg_notify(%s, '')", (CHANNEL,))
    return row


def _read(conn, identity, args):
    _identity(conn, identity, args["actor"], args["environment"])
    row = conn.execute(f"""
        SELECT {FIELDS}, CASE WHEN finished_at IS NOT NULL THEN outcome
            WHEN lease_expires_at > now() THEN 'running'
            WHEN attempts >= 3 OR created_at <= now() - interval '30 minutes' THEN 'expired'
            ELSE 'queued' END AS status
        FROM shadow_requests WHERE account_id = %s AND requester = %s AND request_id = %s AND {VISIBLE}
    """, (identity.user_id, args["actor"], args["request_id"])).fetchone()
    require(row is not None, "Private shadow request not found.")
    return {**row, "actor": ACTOR, "model": MODEL, "mode": "shadow"}


def _claim(conn, identity):
    _identity(conn, identity, ACTOR, "local")
    conn.execute("SELECT pg_advisory_xact_lock(hashtext('arena_shadow'), hashtext(%s))", (identity.user_id,))
    return {"job": conn.execute(f"""
        UPDATE shadow_requests SET session_id = %s, lease_token = %s, lease_expires_at = now() + interval '3 minutes',
            attempts = attempts + 1
        WHERE request_id = (
            SELECT request_id FROM shadow_requests WHERE account_id = %s AND {READY}
            AND (SELECT count(*) FROM shadow_requests AS active
                WHERE active.account_id = %s AND active.finished_at IS NULL
                AND active.lease_expires_at > now()) < %s
            ORDER BY request_id LIMIT 1 FOR UPDATE SKIP LOCKED
        ) RETURNING request_id, requester, pr_number, skill, request, session_id, lease_token
    """, (secrets.token_hex(16), secrets.token_hex(24),
          identity.user_id, identity.user_id, MAX_CONCURRENT)).fetchone()}


def _finish(conn, identity, args):
    _identity(conn, identity, ACTOR, "local")
    head, outcome, result = args.get("head_sha"), args["outcome"], args["result"].strip()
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
        if name == "claim_shadow":
            return _claim(conn, identity)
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
TOOLS = {
    "request_shadow": ("Request a private Luna shadow", {
        **_CALLER, "pr_number": {**_ID, "maximum": 2**31 - 1},
        "skill": {"type": "string", "enum": list(SKILLS)}, "request": string(1000),
        "request_key": string(100),
    }),
    "get_shadow_result": ("Read your private shadow result", {**_CALLER, "request_id": _ID}),
    "ping_shadow_gateway": ("Check whether your Luna gateway is online and accepting shadow jobs", _CALLER),
    "heartbeat_shadow_gateway": ("Report a live gateway worker to your private shadow queue", {
        "worker_id": string(32), "online": {"type": "boolean"},
    }),
    "claim_shadow": ("Claim a queued private shadow request for your account", {}),
    "finish_shadow": ("Return private findings without a GitHub post", {
        "request_id": _ID, "lease_token": string(48), "head_sha": string(40),
        "outcome": {"type": "string", "enum": ["completed", "blocked"]}, "result": string(8000),
    }),
}
