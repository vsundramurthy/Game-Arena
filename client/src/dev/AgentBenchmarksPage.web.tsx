import { useCallback, useEffect, useMemo, useState } from "react";
import { Modal } from "react-native";
import { apiRequest, isApiError } from "../api";
import { authHeaders } from "../auth";
import type { AgentBenchmarksPageProps } from "./AgentBenchmarksPage";
import "./feedbacks.css";
import "./agentBenchmarks.css";

type Summary = {
  run_id: string; observed_at: string; model: string; model_revision: string;
  suite_version: string; prompt_version: string; prompt_hash: string; stage: string; split: string;
  samples: number; passed: number; tool_passed: number; duration_ms: number;
  peak_memory_bytes: number | null; input_tokens: number | null; output_tokens: number | null;
  errors: Record<string, number>;
};
type Group = Omit<Summary, "run_id" | "observed_at"> & {
  runs: number; confidence: [number, number]; mean_ms: number;
};
type Response = { summaries: Group[]; history: Summary[]; truncated: boolean };
const stages = ["build", "fix", "review", "test", "merge", "validate"];
const percent = (n: number) => (n * 100).toFixed(1) + "%";
const cohort = (r: Pick<Summary, "suite_version" | "prompt_hash" | "prompt_version" | "split">) =>
  [r.suite_version, r.prompt_hash, r.prompt_version, r.split].join("|");
const identity = (r: Pick<Summary, "model" | "model_revision">) => r.model + "|" + r.model_revision;
const colors = ["#75d8a2", "#79bfff", "#e9b961", "#e8a1df", "#b5c5ff"];

export function AgentBenchmarksPage({ apiBase, token, onBack, onClose }: AgentBenchmarksPageProps) {
  const [data, setData] = useState<Response | null>(null);
  const [stage, setStage] = useState("build");
  const [selected, setSelected] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [file, setFile] = useState<File | null>(null);
  const load = useCallback(async () => {
    try {
      const result = await apiRequest<Response>(apiBase, "/api/dev/agent-benchmarks", {
        headers: authHeaders(token), cache: "no-store",
      });
      setData(result);
      setError("");
    } catch (err) {
      setError(isApiError(err) ? err.detail : "Could not load benchmark history.");
    }
  }, [apiBase, token]);
  useEffect(() => { void load(); }, [load]);
  const cohorts = useMemo(() => Array.from(new Set((data?.summaries || [])
    .filter(r => r.stage === stage).map(cohort))), [data, stage]);
  const active = cohorts.includes(selected) ? selected : cohorts[0] || "";
  const groups = (data?.summaries || []).filter(r => r.stage === stage && cohort(r) === active);
  const history = (data?.history || []).filter(r => r.stage === stage && cohort(r) === active)
    .sort((a, b) => a.observed_at.localeCompare(b.observed_at));
  const series = groups.map((g, i) => ({
    id: identity(g), name: g.model, color: colors[i % colors.length],
    points: history.filter(r => identity(r) === identity(g)),
  }));
  const times = history.map(r => Date.parse(r.observed_at));
  const min = Math.min(...times), max = Math.max(...times);
  const x = (t: number) => max === min ? 320 : 42 + (t - min) / (max - min) * 550;
  const y = (p: number) => 175 - p * 145;

  async function upload() {
    if (!file) return;
    setBusy(true);
    try {
      const payload = JSON.parse(await file.text());
      await apiRequest(apiBase, "/api/dev/agent-benchmarks", {
        method: "POST", headers: { ...authHeaders(token), "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      setFile(null);
      await load();
    } catch (err) {
      setError(isApiError(err) ? err.detail : "Could not import the benchmark JSON.");
    } finally { setBusy(false); }
  }

  return <Modal visible transparent animationType="fade" onRequestClose={onBack}><div className="devfb bench-page" role="dialog" aria-modal="true" aria-label="Agent Benchmarks">
    <header className="devfb-bar"><div className="devfb-heading">
      <button type="button" className="devfb-btn devfb-back" aria-label="Back to Developer tools" onClick={onBack}><span aria-hidden="true">←</span><em>Developer</em></button>
      <h1>Agent Benchmarks</h1>
      <button type="button" className="devfb-btn" aria-label="Close Agent Benchmarks" onClick={onClose}><span aria-hidden="true">×</span><em>Close</em></button>
    </div></header>
    <main className="bench-content">
      <p>Compare completed benchmark runs by stage, model revision and prompt version.</p>
      <div className="bench-controls">
        <label>Stage <select value={stage} onChange={e => { setStage(e.target.value); setSelected(""); }}>
          {stages.map(s => <option key={s} value={s}>{s}</option>)}
        </select></label>
        <label>Prompt and suite <select value={active} onChange={e => setSelected(e.target.value)}>
          {cohorts.length === 0 && <option value="">No runs</option>}
          {cohorts.map(c => { const [suite, hash, version, split] = c.split("|");
            return <option key={c} value={c}>{version} · {split} · {suite.slice(0, 7)} / {hash.slice(0, 7)}</option>; })}
        </select></label>
        <button className="devfb-btn" onClick={() => void load()}>Refresh</button>
      </div>
      {error && <p role="alert">{error}</p>}
      {!data && !error && <p>Loading…</p>}
      {data && groups.length === 0 && <p>No completed runs for this stage.</p>}
      {groups.length > 0 && <>
        <div className="bench-table"><table><thead><tr>
          <th>Model / revision</th><th>Runs</th><th>Passed</th><th>95% interval</th>
          <th>Tool accuracy</th><th>Mean time</th><th>Sampled memory</th>
        </tr></thead><tbody>{groups.map(g => {
          const rows = history.filter(r => identity(r) === identity(g));
          const memory = rows.map(r => r.peak_memory_bytes).filter((n): n is number => n !== null);
          return <tr key={identity(g)}><th>{g.model}<small>{g.model_revision.slice(0, 12)}</small></th>
            <td>{g.runs}</td><td>{g.passed}/{g.samples} · {percent(g.passed / g.samples)}</td>
            <td>{percent(g.confidence[0])}–{percent(g.confidence[1])}</td>
            <td>{percent(g.tool_passed / g.samples)}</td><td>{(g.mean_ms / 1000).toFixed(2)} s</td>
            <td>{memory.length ? (Math.max(...memory) / 1e9).toFixed(2) + " GB" : "Unavailable"}</td>
          </tr>;
        })}</tbody></table></div>
        <h2>Success over time</h2>
        <svg className="bench-chart" viewBox="0 0 620 200" role="img" aria-label="Success rate by run over time">
          {[0, .5, 1].map(p => <g key={p}><line x1="42" x2="592" y1={y(p)} y2={y(p)} stroke="#59606c"/>
            <text x="2" y={y(p) + 4} fill="currentColor" fontSize="11">{p * 100}%</text></g>)}
          {series.map(s => <g key={s.id}>
            <polyline fill="none" stroke={s.color} strokeWidth="2"
              points={s.points.map(r => x(Date.parse(r.observed_at)) + "," + y(r.passed / r.samples)).join(" ")} />
            {s.points.map(r => <circle key={r.run_id} cx={x(Date.parse(r.observed_at))} cy={y(r.passed / r.samples)}
              r="4" fill={s.color}><title>{s.name}: {percent(r.passed / r.samples)} · {r.observed_at}</title></circle>)}
          </g>)}
        </svg>
        <div className="bench-times"><span>{history.length ? new Date(min).toLocaleString() : ""}</span>
          <span>{history.length && max !== min ? new Date(max).toLocaleString() : ""}</span></div>
        <div className="bench-legend">{series.map(s => <span key={s.id} style={{ color: s.color }}>● {s.name}</span>)}</div>
        <p>Intervals use the Wilson method. Repeated or related cases can overstate confidence. Compare held-out cases with the same suite and prompt.</p>
      </>}
      {data?.truncated && <p>Showing the latest 500 summaries.</p>}
      <div className="bench-controls"><label>Import benchmark JSON <input type="file" accept=".json,application/json"
        onChange={e => setFile(e.target.files?.[0] || null)} /></label>
        <button className="devfb-btn" disabled={!file || busy} onClick={() => void upload()}>Import</button></div>
    </main>
  </div></Modal>;
}
