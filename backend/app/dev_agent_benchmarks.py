"""Developer-only summaries of externally executed, versioned agent benchmarks."""
from __future__ import annotations

from datetime import datetime
from math import sqrt
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field, StrictInt, model_validator
from psycopg.types.json import Jsonb

from app.auth import require_developer
from app.db import get_connection

router = APIRouter(prefix="/api/dev/agent-benchmarks", tags=["dev-agent-benchmarks"])
Stage = Literal["build", "fix", "review", "test", "merge", "validate"]
Split = Literal["train", "holdout", "both"]
Label = Annotated[str, Field(min_length=1, max_length=160, pattern=r"^[a-zA-Z0-9_.:/-]+$")]
Hash = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Count = Annotated[StrictInt, Field(ge=0, le=10**12)]


def init_agent_benchmarks():
    with get_connection() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (7251252,))
        conn.execute("""
            CREATE TABLE IF NOT EXISTS agent_benchmark_summaries (
                run_id UUID NOT NULL,
                observed_at TIMESTAMPTZ NOT NULL,
                model TEXT NOT NULL,
                model_revision TEXT NOT NULL,
                suite_version TEXT NOT NULL,
                prompt_version TEXT NOT NULL,
                prompt_hash TEXT NOT NULL,
                stage TEXT NOT NULL,
                split TEXT NOT NULL,
                samples INTEGER NOT NULL CHECK (samples > 0),
                passed INTEGER NOT NULL CHECK (passed BETWEEN 0 AND samples),
                tool_passed INTEGER NOT NULL CHECK (tool_passed BETWEEN 0 AND samples),
                duration_ms BIGINT NOT NULL CHECK (duration_ms >= 0),
                peak_memory_bytes BIGINT,
                input_tokens BIGINT,
                output_tokens BIGINT,
                errors JSONB NOT NULL DEFAULT '{}',
                submitted_by BIGINT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (run_id, model, stage)
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_agent_benchmark_time "
                     "ON agent_benchmark_summaries (observed_at DESC)")


class Summary(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: UUID
    observed_at: datetime
    model: Label
    model_revision: Label
    suite_version: Hash
    prompt_version: Label
    prompt_hash: Hash
    stage: Stage
    split: Split
    samples: Annotated[StrictInt, Field(ge=1, le=1000)]
    passed: Annotated[StrictInt, Field(ge=0, le=1000)]
    tool_passed: Annotated[StrictInt, Field(ge=0, le=1000)]
    duration_ms: Count
    peak_memory_bytes: Count | None = None
    input_tokens: Count | None = None
    output_tokens: Count | None = None
    errors: dict[Label, Annotated[StrictInt, Field(ge=1, le=1000)]] = Field(default_factory=dict, max_length=20)

    @model_validator(mode="after")
    def consistent(self):
        if (self.observed_at.tzinfo is None or self.passed > self.samples or self.tool_passed > self.samples
                or sum(self.errors.values()) > self.samples):
            raise ValueError("Inconsistent benchmark summary.")
        return self


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid")
    summaries: list[Summary] = Field(min_length=1, max_length=200)

    @model_validator(mode="after")
    def unique(self):
        keys = [(s.run_id, s.model, s.stage) for s in self.summaries]
        if len(keys) != len(set(keys)):
            raise ValueError("Duplicate summary.")
        return self


def wilson(passed: int, total: int) -> list[float]:
    """95% Wilson interval for observed case success, as fractions."""
    if not total:
        return [0.0, 1.0]
    z = 1.96
    p = passed / total
    denom = 1 + z*z/total
    center = (p + z*z/(2*total))/denom
    margin = z * sqrt(p*(1-p)/total + z*z/(4*total*total))/denom
    return [max(0.0, center-margin), min(1.0, center+margin)]


@router.post("")
def ingest(body: Submission, authorization: str | None = Header(default=None)):
    user = require_developer(authorization)
    with get_connection() as conn:
        for s in body.summaries:
            values = s.model_dump()
            values["errors"] = Jsonb(s.errors)
            values["submitted_by"] = int(user["id"])
            row = conn.execute("""
                INSERT INTO agent_benchmark_summaries
                (run_id, observed_at, model, model_revision, suite_version, prompt_version, prompt_hash,
                 stage, split, samples, passed, tool_passed, duration_ms, peak_memory_bytes,
                 input_tokens, output_tokens, errors, submitted_by)
                VALUES (%(run_id)s,%(observed_at)s,%(model)s,%(model_revision)s,%(suite_version)s,
                        %(prompt_version)s,%(prompt_hash)s,%(stage)s,%(split)s,%(samples)s,%(passed)s,
                        %(tool_passed)s,%(duration_ms)s,%(peak_memory_bytes)s,%(input_tokens)s,
                        %(output_tokens)s,%(errors)s,%(submitted_by)s)
                ON CONFLICT DO NOTHING RETURNING run_id
            """, values).fetchone()
            if not row:
                raise HTTPException(409, "This run summary already exists.")
    return {"stored": len(body.summaries)}


@router.get("")
def history(authorization: str | None = Header(default=None), limit: int = Query(default=500, ge=1, le=2000)):
    require_developer(authorization)
    with get_connection() as conn:
        rows = conn.execute("""
            SELECT run_id, observed_at, model, model_revision, suite_version, prompt_version, prompt_hash,
                   stage, split, samples, passed, tool_passed, duration_ms, peak_memory_bytes,
                   input_tokens, output_tokens, errors
            FROM agent_benchmark_summaries ORDER BY observed_at DESC, run_id, model, stage LIMIT %s
        """, (limit + 1,)).fetchall()
    truncated = len(rows) > limit
    rows = rows[:limit]
    groups = {}
    for row in rows:
        key = tuple(row[k] for k in ("model", "model_revision", "stage", "suite_version",
                                     "prompt_version", "prompt_hash", "split"))
        if key not in groups:
            groups[key] = {k: row[k] for k in ("model", "model_revision", "stage", "suite_version",
                                                "prompt_version", "prompt_hash", "split")}
            groups[key].update(samples=0, passed=0, tool_passed=0, duration_ms=0, runs=0)
        g = groups[key]
        for k in ("samples", "passed", "tool_passed", "duration_ms"):
            g[k] += row[k]
        g["runs"] += 1
    for g in groups.values():
        g["confidence"] = wilson(g["passed"], g["samples"])
        g["mean_ms"] = g["duration_ms"] / g["samples"]
    return {"summaries": list(groups.values()), "history": rows, "truncated": truncated}
