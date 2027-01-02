const byId = id => document.getElementById(id);
const actor = byId("actor");
const filter = byId("filter");
const rows = byId("rows");
const status = byId("status");
const date = new Intl.DateTimeFormat(undefined, { dateStyle: "short", timeStyle: "short" });
const labels = { queued: "Queued", running: "Running", completed: "Completed", blocked: "Blocked", expired: "Expired" };
const skills = { "code-review": "Code review", "fix-proposal": "Fix proposal" };
let csrf, shadowActor, model, timer;
let snapshot = [];
let sequence = 0;
let details = null;

async function request(path, parameters) {
  const response = await fetch(`${path}?${new URLSearchParams(parameters)}`, {
    method: "POST", headers: { "X-Gateway-CSRF": csrf }, cache: "no-store",
  });
  const result = await response.json();
  if (!response.ok) throw new Error(typeof result.detail === "string" ? result.detail : "The shadow queue could not be loaded.");
  return result;
}

function gateway(health) {
  byId("online").textContent = health ? health.online ? "Online" : "Offline" : "—";
  byId("online").dataset.online = String(health?.online === true);
  byId("accepting").textContent = health ? health.accepting_jobs ? "Yes" : "No" : "—";
  byId("active").textContent = health ? `${health.active_jobs} of ${health.capacity}` : "—";
  byId("slots").textContent = health ? health.available_slots : "—";
}

async function toggleDetails(row) {
  if (details?.id === row.request_id) {
    details = null;
    render();
    rows.querySelector(`[data-request="${row.request_id}"] button`)?.focus();
    return;
  }
  const activeActor = actor.value;
  const view = { id: row.request_id, state: row.status, text: "Loading private result…" };
  details = view;
  render();
  rows.querySelector(`[data-request="${row.request_id}"] button`)?.focus();
  try {
    const result = await request("/local/shadow-requests/result", { actor: activeActor, request_id: row.request_id });
    if (details !== view || actor.value !== activeActor) return;
    view.text = result.result || "No result is available yet.";
    view.head = result.head_sha;
  } catch (error) {
    if (details !== view || actor.value !== activeActor) return;
    view.text = error.message;
  }
  const current = rows.querySelector(`[data-request="${row.request_id}"] .result`);
  if (current) fillResult(current, view);
}

function fillResult(panel, view) {
  panel.querySelector(".head").textContent = view.head ? `Commit ${view.head.slice(0, 8)}` : "";
  panel.querySelector(".result-text").textContent = view.text;
}

function render() {
  const visible = snapshot.filter(row => !filter.value || row.status === filter.value);
  byId("count").textContent = `${visible.length} ${visible.length === 1 ? "request" : "requests"}`;
  byId("queue").hidden = visible.length === 0;
  const priorFocus = document.activeElement?.closest("[data-request]")?.dataset.request;
  rows.replaceChildren(...visible.map(row => {
    const entry = byId("request").content.cloneNode(true);
    entry.querySelector("article").dataset.request = row.request_id;
    const pr = entry.querySelector(".pr");
    pr.href = `https://github.com/Jayesh-Gaming-World/Game-Arena/pull/${row.pr_number}`;
    pr.textContent = `PR #${row.pr_number} · ${skills[row.skill] || row.skill}`;
    entry.querySelector(".request-id").textContent = `Request #${row.request_id}`;
    const badge = entry.querySelector(".badge");
    badge.dataset.status = row.status;
    badge.textContent = labels[row.status] || row.status;
    entry.querySelector(".worker").textContent = shadowActor === "chatgpt" ? "ChatGPT" : shadowActor;
    entry.querySelector(".model").textContent = `Model: ${model}`;
    const created = new Date(row.created_at);
    entry.querySelector(".created").textContent = Number.isFinite(created.getTime()) ? date.format(created) : "—";
    const panel = entry.querySelector(".result");
    const button = entry.querySelector(".details");
    panel.id = `result-${row.request_id}`;
    button.setAttribute("aria-controls", panel.id);
    button.setAttribute("aria-label", `Details for request ${row.request_id}`);
    button.addEventListener("click", () => toggleDetails(row));
    if (details?.id === row.request_id) {
      panel.hidden = false;
      button.setAttribute("aria-expanded", "true");
      fillResult(panel, details);
    }
    return entry;
  }));
  if (priorFocus) rows.querySelector(`[data-request="${priorFocus}"] button`)?.focus();
}

async function refresh(reset = false) {
  clearTimeout(timer);
  const requested = actor.value;
  if (!requested) return;
  const current = ++sequence;
  if (reset) {
    details = null;
    snapshot = [];
    gateway(null);
    render();
    status.textContent = "Loading shadow requests…";
  }
  try {
    const data = await request("/local/shadow-requests", { actor: requested });
    if (current !== sequence) return;
    snapshot = data.requests;
    const updated = snapshot.find(row => row.request_id === details?.id);
    if (details && !updated) details = null;
    else if (details && updated.status !== details.state) {
      details = null;
      void toggleDetails(updated);
    }
    gateway(data.gateway);
    render();
    status.textContent = byId("queue").hidden ? "No requests match this view." : "";
  } catch (error) {
    if (current !== sequence) return;
    snapshot = [];
    details = null;
    gateway(null);
    render();
    status.textContent = error.message;
  } finally {
    if (current === sequence && !document.hidden) timer = setTimeout(refresh, 5000);
  }
}

actor.addEventListener("change", () => refresh(true));
filter.addEventListener("change", () => {
  render();
  if (!status.textContent || status.textContent === "No requests match this view.") {
    status.textContent = byId("queue").hidden ? "No requests match this view." : "";
  }
});
byId("refresh").addEventListener("click", () => refresh());
document.addEventListener("visibilitychange", () => {
  if (document.hidden) clearTimeout(timer);
  else if (csrf && actor.value) void refresh();
});

async function start() {
  const session = await fetch("/local/session", { cache: "no-store" });
  if (!session.ok) throw new Error("Could not connect to the local Agent Portal.");
  csrf = (await session.json()).csrf;
  const data = await request("/local/shadow-requests", {});
  shadowActor = data.shadow_actor;
  model = data.model;
  actor.replaceChildren(...data.profiles.map(name => new Option(name, name)));
  if (!actor.options.length) {
    status.textContent = "Create a requesting agent profile in the Agent Portal first.";
    return;
  }
  const saved = localStorage.getItem("game-arena.router.agent-profile");
  if (data.profiles.includes(saved)) actor.value = saved;
  actor.disabled = false;
  byId("refresh").disabled = false;
  await refresh(true);
}
start().catch(error => { status.textContent = error.message; });
