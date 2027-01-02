"""Developer-only benchmark ingestion and confidence summaries."""
from datetime import datetime, timezone
from uuid import uuid4

from app.dev_agent_benchmarks import wilson
from app.db import get_connection
from test_dev_mode import client, dev, _bearer, _sign_in  # noqa: F401

PATH = "/api/dev/agent-benchmarks"


def summary():
    return dict(run_id=str(uuid4()), observed_at=datetime.now(timezone.utc).isoformat(),
                model="qwen3:4b", model_revision="abc123", suite_version="a"*64,
                prompt_version="v1", prompt_hash="b"*64, stage="build", split="holdout",
                samples=4, passed=3, tool_passed=4, duration_ms=2000, errors={"score_or_tool": 1})


def test_confidence_bounds():
    assert wilson(0, 0) == [0.0, 1.0]
    low, high = wilson(3, 4)
    assert 0 < low < .75 < high < 1
    assert wilson(0, 4)[0] == 0


def test_developer_ingest_and_cohorts(client, dev, monkeypatch):
    with get_connection() as conn:
        conn.execute("TRUNCATE agent_benchmark_summaries")
    try:
        payload = summary()
        assert client.get(PATH).status_code == 401
        assert client.post(PATH, json={"summaries": [payload]}).status_code == 401
        player = _bearer(_sign_in(client, monkeypatch, email="player@example.com"))
        assert client.get(PATH, headers=player).status_code == 403
        assert client.post(PATH, headers=dev, json={"summaries": [dict(payload, passed=5)]}).status_code == 422
        assert client.post(PATH, headers=dev, json={"summaries": [dict(payload, raw_prompt="secret")]}).status_code == 422
        assert client.post(PATH, headers=dev, json={"summaries": [payload]}).json() == {"stored": 1}
        assert client.post(PATH, headers=dev, json={"summaries": [payload]}).status_code == 409
        second = dict(payload, run_id=str(uuid4()), prompt_version="v2", prompt_hash="c"*64)
        assert client.post(PATH, headers=dev, json={"summaries": [second]}).status_code == 200
        response = client.get(PATH, headers=dev).raise_for_status().json()
        assert len(response["summaries"]) == 2
        assert all(g["samples"] == 4 and g["mean_ms"] == 500 for g in response["summaries"])
        assert len(response["history"]) == 2
    finally:
        with get_connection() as conn:
            conn.execute("TRUNCATE agent_benchmark_summaries")
