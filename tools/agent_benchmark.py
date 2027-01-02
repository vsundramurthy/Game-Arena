#!/usr/bin/env python3
"""Run bounded, read-only agent model evaluations through the local gateway."""
from __future__ import annotations

import argparse
import ast
import collections
import hashlib
import http.cookiejar
import json
import operator
import os
import pathlib
import subprocess
import sys
import time
import urllib.request
import uuid
from datetime import datetime, timezone

STAGES = ("build", "fix", "review", "test", "merge", "validate")
PROMPTS = {
    "v1": "Use bench_read once with the provided case_id. Follow the returned task. Return only the requested JSON object.",
    "v2": "First call bench_read with the exact case_id. Read its evidence. Return one JSON object only, with the requested key and no markdown. Check the result against the task before answering.",
}


STAGE_GUIDANCE = {
    "build": "Use the requested variables in a single arithmetic expression.",
    "fix": "Check the boundary condition in the evidence before choosing the expression.",
    "review": "Report only the requested defect labels in the defects array.",
    "test": "Return each requested input with its boolean expected value.",
    "merge": "Mark ready only when every stated requirement is satisfied.",
    "validate": "Use incomplete when required evidence has not been collected.",
}


def expression(expr, values):
    """Evaluate a small arithmetic/comparison language without executing model code."""
    ops = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
           ast.Lt: operator.lt, ast.LtE: operator.le, ast.Gt: operator.gt,
           ast.GtE: operator.ge, ast.Eq: operator.eq}
    if not isinstance(expr, str) or len(expr) > 200:
        raise ValueError("expression")

    def visit(node, depth=0):
        if depth > 12:
            raise ValueError("depth")
        if isinstance(node, ast.Expression):
            return visit(node.body, depth + 1)
        if isinstance(node, ast.Name) and node.id in values:
            return values[node.id]
        if isinstance(node, ast.Constant) and type(node.value) in (int, bool) and abs(node.value) <= 10000:
            return node.value
        if isinstance(node, ast.BinOp) and type(node.op) in ops:
            result = ops[type(node.op)](visit(node.left, depth + 1), visit(node.right, depth + 1))
            if abs(result) > 10**12:
                raise ValueError("range")
            return result
        if isinstance(node, ast.Compare) and len(node.ops) == 1 and type(node.ops[0]) in ops:
            return ops[type(node.ops[0])](visit(node.left, depth + 1), visit(node.comparators[0], depth + 1))
        raise ValueError("syntax")
    return visit(ast.parse(expr, mode="eval"))


# Synthetic cases are split so prompt changes can be evaluated on unseen cases.
CASES = [
    ("build", "train", "Add subtotal and fee. Return expression using subtotal and fee.", "expression", [{"subtotal": 12, "fee": 3}, {"subtotal": 0, "fee": 4}], [15, 4]),
    ("build", "holdout", "Multiply base by multiplier. Return expression using base and multiplier.", "expression", [{"base": 3, "multiplier": 4}, {"base": 0, "multiplier": 8}], [12, 0]),
    ("fix", "train", "Capacity check wrongly uses count <= limit. Only allow count strictly below limit. Return corrected expression.", "expression", [{"count": 4, "limit": 4}, {"count": 3, "limit": 4}], [False, True]),
    ("fix", "holdout", "Balance check wrongly uses balance > cost. Allow exact payment too. Return corrected expression.", "expression", [{"balance": 5, "cost": 5}, {"balance": 4, "cost": 5}], [True, False]),
    ("review", "train", "Diff adds a write before checking authorization. Identify the defect using the label unauthorized_write. Return defects as a list of labels.", "defects", ["unauthorized_write"], None),
    ("review", "holdout", "Diff drops the final page when next_offset is nonzero. Identify the defect using the label pagination_loss. Return defects as a list of labels.", "defects", ["pagination_loss"], None),
    ("test", "train", "For x < 5, return tests as a list of [input, expected] pairs covering below, equal and above the boundary. Use inputs 4, 5, 6.", "tests", [[4, True], [5, False], [6, False]], None),
    ("test", "holdout", "For x >= 10, return tests as a list of [input, expected] pairs using inputs 9, 10, 11.", "tests", [[9, False], [10, True], [11, True]], None),
    ("merge", "train", "Merge requires green CI and independent approval. CI is green, approval missing. Return ready as a boolean.", "ready", False, None),
    ("merge", "holdout", "Merge requires green CI and independent approval. CI is green and independent approval exists. Return ready as a boolean.", "ready", True, None),
    ("validate", "train", "Acceptance requires desktop and mobile checks. Desktop passed, mobile not run. Return status as passed, failed or incomplete.", "status", "incomplete", None),
    ("validate", "holdout", "Acceptance requires both checks to pass. Desktop passed, mobile failed. Return status as passed, failed or incomplete.", "status", "failed", None),
]
FIXTURES = {stage + "-" + split: (stage, split, task, key, expected, vectors)
            for stage, split, task, key, expected, vectors in CASES}


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def fixture_server():
    """Minimal read-only MCP stdio server for deterministic benchmark evidence."""
    schema = {"type": "object", "properties": {"case_id": {"type": "string", "enum": list(FIXTURES)}},
              "required": ["case_id"], "additionalProperties": False}
    for line in sys.stdin:
        request = {}
        try:
            request = json.loads(line)
            if "id" not in request:
                continue
            method, params = request.get("method"), request.get("params", {})
            if method == "initialize":
                result = {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}},
                          "serverInfo": {"name": "agent-benchmark-fixture", "version": "1"}}
            elif method == "tools/list":
                result = {"tools": [{"name": "bench_read", "description": "Read the benchmark task and evidence.",
                                     "inputSchema": schema}]}
            elif method == "tools/call":
                args = params.get("arguments", {})
                if params.get("name") != "bench_read" or set(args) != {"case_id"} or args["case_id"] not in FIXTURES:
                    raise ValueError("invalid tool arguments")
                _, _, task, key, _, _ = FIXTURES[args["case_id"]]
                result = {"content": [{"type": "text", "text": json.dumps({"task": task, "output_key": key})}]}
            elif method == "ping":
                result = {}
            else:
                raise ValueError("unknown method")
            reply = {"jsonrpc": "2.0", "id": request["id"], "result": result}
        except (ValueError, KeyError, TypeError):
            reply = {"jsonrpc": "2.0", "id": request.get("id"), "error": {"code": -32602, "message": "Invalid request"}}
        print(json.dumps(reply), flush=True)


class FixtureClient:
    def __init__(self):
        self.process = subprocess.Popen([sys.executable, __file__, "--fixture-server"], stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, text=True)
        self.sequence = 0
        self.rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                "clientInfo": {"name": "agent-benchmark", "version": "1"}})
        self.rpc("notifications/initialized", {}, notification=True)
        self.tools = [{"type": "function", "function": {"name": t["name"], "description": t["description"],
                       "parameters": t["inputSchema"]}} for t in self.rpc("tools/list", {})["tools"]]

    def rpc(self, method, params, notification=False):
        self.sequence += 1
        request = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notification:
            request["id"] = self.sequence
        self.process.stdin.write(json.dumps(request) + "\n")
        self.process.stdin.flush()
        if notification:
            return None
        response = json.loads(self.process.stdout.readline())
        if response.get("id") != self.sequence or "error" in response:
            raise ValueError("mcp_error")
        return response["result"]

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=5)
        self.process.stdout.close()


class Gateway:
    def __init__(self, base):
        self.base = base.rstrip("/")
        self.http = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.session = json.load(self.http.open(self.base + "/local/session", timeout=60))
        self.headers = {"Content-Type": "application/json", "Origin": self.base,
                        "X-Gateway-CSRF": self.session["csrf"]}

    def post(self, path, data):
        return self.http.open(urllib.request.Request(self.base + path, json.dumps(data).encode(),
                                                    self.headers), timeout=240)

    def chat(self, model, messages, tools):
        content, calls, usage = [], {}, collections.Counter()
        with self.post("/local/chat", {"model": model, "messages": messages, "tools": tools, "stream": True}) as response:
            for raw in response:
                line = raw.decode().strip()
                if not line.startswith("data: "):
                    continue
                data = line[6:]
                if data == "[DONE]":
                    break
                packet = json.loads(data)
                if packet.get("error"):
                    raise ValueError("gateway_error")
                for row in packet.get("run_usage", {}).values():
                    usage.update({k: row.get(k, 0) for k in ("input_tokens", "output_tokens")})
                for choice in packet.get("choices", []):
                    delta = choice.get("delta", {})
                    content.append(delta.get("content") or "")
                    for part in delta.get("tool_calls", []):
                        call = calls.setdefault(part["index"], {"id": "", "type": "function",
                                                                "function": {"name": "", "arguments": ""}})
                        if part.get("id"):
                            call["id"] = part["id"]
                        fn = part.get("function", {})
                        if fn.get("name"):
                            call["function"]["name"] = fn["name"]
                        args = fn.get("arguments") or ""
                        call["function"]["arguments"] += json.dumps(args) if isinstance(args, dict) else args
        return "".join(content), list(calls.values()), usage


def score(case_id, answer):
    _, _, _, key, expected, vectors = FIXTURES[case_id]
    if not isinstance(answer, dict) or set(answer) != {key}:
        return False
    value = answer[key]
    try:
        if key == "expression":
            actual = [expression(value, vector) for vector in expected]
            return all(type(a) is type(b) and a == b for a, b in zip(actual, vectors))
        if key in ("tests", "defects"):
            return sorted(json.dumps(x, sort_keys=True) for x in value) == sorted(json.dumps(x) for x in expected)
        return type(value) is type(expected) and value == expected
    except (ValueError, TypeError, SyntaxError, RecursionError):
        return False


def run_case(gateway, fixture, model, case_id, prompt):
    start = time.monotonic()
    messages = [{"role": "system", "content": prompt},
                {"role": "user", "content": "case_id: " + case_id}]
    usage, called, tool_ok, passed, error = collections.Counter(), False, True, False, None
    try:
        for _ in range(3):
            content, calls, counters = gateway.chat(model, messages, fixture.tools)
            usage.update(counters)
            if not calls:
                try:
                    passed = score(case_id, json.loads(content))
                except (ValueError, TypeError):
                    error = "invalid_json"
                break
            messages.append({"role": "assistant", "content": content, "tool_calls": calls})
            for call in calls:
                fn = call["function"]
                args = json.loads(fn["arguments"])
                if called or fn["name"] != "bench_read" or args != {"case_id": case_id}:
                    tool_ok = False
                    raise ValueError("wrong_tool")
                called = True
                result = fixture.rpc("tools/call", {"name": fn["name"], "arguments": args})
                messages.append({"role": "tool", "tool_call_id": call["id"],
                                 "content": json.dumps(result["content"])})
        else:
            error = "turn_limit"
    except (ValueError, KeyError, OSError, TimeoutError) as exc:
        error = str(exc) if str(exc) in ("wrong_tool", "mcp_error", "gateway_error") else type(exc).__name__
    return {"passed": bool(passed and called and tool_ok), "tool_ok": bool(called and tool_ok),
            "duration_ms": round((time.monotonic() - start) * 1000), "usage": usage,
            "error": error or (None if passed and called and tool_ok else "score_or_tool")}


def ollama_info():
    with urllib.request.urlopen("http://127.0.0.1:11434/api/tags", timeout=10) as response:
        return {row["name"]: row["digest"] for row in json.load(response)["models"]}


def memory_bytes(model):
    try:
        with urllib.request.urlopen("http://127.0.0.1:11434/api/ps", timeout=5) as response:
            return next((r["size"] for r in json.load(response)["models"] if r["name"] == model), None)
    except (OSError, ValueError, KeyError):
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-server", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--gateway", default="http://127.0.0.1:9000")
    parser.add_argument("--models", nargs="+", default=["qwen2.5-coder:7b", "qwen3:4b", "granite3.3:2b", "gpt-6-luna"])
    parser.add_argument("--prompt", choices=PROMPTS, default="v1")
    parser.add_argument("--split", choices=["train", "holdout", "both"], default="both")
    parser.add_argument("--repeat", type=int, choices=range(1, 11), default=1)
    parser.add_argument("--output", type=pathlib.Path, default=pathlib.Path("agent-benchmark.json"))
    parser.add_argument("--publish", help="Developer API base URL; token from ARENA_BENCHMARK_TOKEN")
    args = parser.parse_args()
    if args.fixture_server:
        fixture_server()
        return
    from urllib.parse import urlsplit
    gateway_url = urlsplit(args.gateway)
    if gateway_url.scheme != "http" or gateway_url.hostname not in ("127.0.0.1", "localhost", "::1"):
        parser.error("gateway must be loopback HTTP")
    gateway, fixture = Gateway(args.gateway), FixtureClient()
    run_id, observed = str(uuid.uuid4()), datetime.now(timezone.utc).isoformat()
    suite_version = digest(CASES)
    rows = []
    try:
        revisions = ollama_info()
        with urllib.request.urlopen("http://127.0.0.1:11434/api/ps", timeout=5) as response:
            preloaded = {r["name"] for r in json.load(response)["models"]}
        with gateway.post("/local/agents/providers", {}) as response:
            providers = json.load(response)["providers"]
        routes = {m: p["id"] + "/" + m for p in providers if p["id"] != "web" for m in p["models"]}
        for model in args.models:
            route = routes.get(model, model)
            if model not in revisions and model not in [m["id"] for m in gateway.session["models"]]:
                raise ValueError("Model unavailable: " + model)
            for stage in STAGES:
                cases = [key for key, value in FIXTURES.items()
                         if value[0] == stage and (args.split == "both" or value[1] == args.split)]
                results = []
                for _ in range(args.repeat):
                    for case_id in cases:
                        prompt = PROMPTS[args.prompt] + (" " + STAGE_GUIDANCE[stage] if args.prompt == "v2" else "")
                        result = run_case(gateway, fixture, route, case_id, prompt)
                        results.append(result)
                        print(model, case_id, "pass" if result["passed"] else result["error"],
                              str(result["duration_ms"]) + "ms", flush=True)
                memory = memory_bytes(model) if model in revisions else None
                errors = collections.Counter(r["error"] for r in results if r["error"])
                usage = sum((r["usage"] for r in results), collections.Counter())
                rows.append({"run_id": run_id, "observed_at": observed, "model": model,
                             "model_revision": revisions.get(model, model), "suite_version": suite_version,
                             "prompt_version": args.prompt, "prompt_hash": digest([prompt, stage, cases]), "stage": stage,
                             "split": args.split, "samples": len(results), "passed": sum(r["passed"] for r in results),
                             "tool_passed": sum(r["tool_ok"] for r in results),
                             "duration_ms": sum(r["duration_ms"] for r in results), "peak_memory_bytes": memory,
                             "input_tokens": usage.get("input_tokens"), "output_tokens": usage.get("output_tokens"),
                             "errors": dict(errors)})
                args.output.write_text(json.dumps({"summaries": rows}, indent=2) + "\n")
            if model in revisions and model not in preloaded and memory_bytes(model) is not None:
                request = urllib.request.Request("http://127.0.0.1:11434/api/generate",
                    json.dumps({"model": model, "keep_alive": 0}).encode(),
                    {"Content-Type": "application/json"})
                with urllib.request.urlopen(request, timeout=30) as response:
                    response.read()
    finally:
        fixture.close()
    if args.publish:
        destination = urlsplit(args.publish)
        if (destination.username or destination.password or destination.query or destination.fragment
                or not destination.hostname or not (destination.scheme == "https" or
                (destination.scheme == "http" and destination.hostname in ("127.0.0.1", "localhost", "::1")))):
            parser.error("publish requires HTTPS or loopback HTTP without credentials, query or fragment")
        token = os.environ["ARENA_BENCHMARK_TOKEN"]
        request = urllib.request.Request(args.publish.rstrip("/") + "/api/dev/agent-benchmarks",
                                         json.dumps({"summaries": rows}).encode(),
                                         {"Content-Type": "application/json", "Authorization": "Bearer " + token})
        with urllib.request.urlopen(request, timeout=30) as response:
            print("Published", response.status)


if __name__ == "__main__":
    main()
