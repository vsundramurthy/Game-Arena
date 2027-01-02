# Agent model benchmark — 2027-01-02

Feedback #519. Preliminary local gateway evaluation on an Apple M1 Max with 64 GiB unified memory.

Each model ran one synthetic held-out case per stage with each prompt version. The same six cases were reused for v2. The fixture server uses read-only MCP over stdio, and the local gateway routes inference. No live PRs or repositories were changed by the benchmark.

| Model | v1 passed | v2 passed | v1 tool calls correct | v2 tool calls correct | v1 mean | v2 mean | Sampled local memory |
|---|---:|---:|---:|---:|---:|---:|---:|
| qwen2.5-coder:7b | 0/6 | 0/6 | 0/6 | 0/6 | 1.20s | 3.18s | 6.58 GB |
| qwen3:4b | 6/6 | 6/6 | 6/6 | 6/6 | 21.68s | 38.00s | 41.82 GB |
| granite3.3:2b | 0/6 | 0/6 | 1/6 | 0/6 | 0.86s | 1.24s | 12.47 GB |
| gpt-6-luna | 6/6 | 6/6 | 6/6 | 6/6 | 3.91s | 3.93s | N/A |

## Stage results

Each cell shows v1 / v2 success on one case per stage.

| Model | Build | Fix | Review | Test | Merge | Validate |
|---|---:|---:|---:|---:|---:|---:|
| qwen2.5-coder:7b | 0/0 | 0/0 | 0/0 | 0/0 | 0/0 | 0/0 |
| qwen3:4b | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |
| granite3.3:2b | 0/0 | 0/0 | 0/0 | 0/0 | 0/0 | 0/0 |
| gpt-6-luna | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 | 1/1 |

## Interpretation

Luna and Qwen3 4B passed these bounded cases. Luna was faster in this run. Qwen3 4B used substantial sampled Ollama memory with the gateway default context. Qwen2.5 Coder 7B did not make the required tool calls. Granite 2B rarely made the required call. The revised prompts did not close the observed gaps. These results cover the gateway automatic tool-call path.

This is a smoke evaluation, not evidence of production readiness. One case per stage gives very wide confidence intervals. The same cases were reused for both prompts and are not independent. Fixture tasks use arithmetic expressions and small structured decisions, not full repository changes. Tool accuracy measures one correct fixture call. Timing includes cold starts and gateway overhead. Memory is an Ollama process snapshot, including context allocation, and is unavailable for Luna. Provider usage can be unavailable.

For stronger evidence, add representative unseen cases and repeat runs under controlled context and temperature. Evaluate prompt revisions on fresh cases before assigning a model to a stage. Keep CI, review and merge gates authoritative.

## Reproduce

Run python3 tools/agent_benchmark.py --prompt v1 --split holdout --output /tmp/agent-bench-v1.json with the local gateway and Ollama connected. Repeat with --prompt v2. The CLI runs models sequentially and releases models it loaded. Use --repeat for repeat observations. The JSON contains summaries suitable for Developer Tools → Agent Benchmarks import. For API publication, pass --publish with a trusted API base URL and set ARENA_BENCHMARK_TOKEN to a developer session token. Never commit tokens.

The versioned fixture and prompt text live in tools/agent_benchmark.py. Change the prompt version when changing instructions. Results are grouped by suite hash, prompt hash, split and model revision. The JSON alongside this report contains the measured summaries.
