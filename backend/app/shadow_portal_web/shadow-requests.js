const byId = id => document.getElementById(id);
const log = byId("log");
const status = byId("status");
const filters = { agent: byId("agent"), job: byId("job"), status: byId("filter") };
const day = new Intl.DateTimeFormat(undefined, { weekday: "long", month: "long", day: "numeric" });
const minute = new Intl.DateTimeFormat(undefined, { timeStyle: "short" });
const clock = new Intl.DateTimeFormat(undefined, { timeStyle: "medium" });
const labels = { queued: "Queued", running: "Running", completed: "Completed", blocked: "Not finished", expired: "Expired" };
const jobs = { fix: "Fix", review: "Review", merge: "Merge", validate: "Validate", "code-review": "Private review of" };
const stepNames = {
  arena__sync_pr_workflow: "Check the PR's workflow state", arena__list_pr_workflow: "Check the work queue",
  arena__claim_pr_job: "Claim the job", arena__release_pr_claim: "Release the claim",
  arena__convert_to_draft: "Move the PR to Draft", arena__mark_ready: "Mark the PR ready",
  arena__claim_validation: "Claim the validation", arena__finish_validation: "Close the ticket",
  github_claim_review: "Claim the review", github_submit_review: "Submit the review",
  github_check_merge_pr: "Check the merge gates", github_merge_pr: "Merge the PR",
  github_get_pr: "Read the PR", github_pr_diff: "Read the diff", github_pr_reviews: "Read earlier reviews",
  github_pr_comments: "Read review comments", github_pr_file: "Read a file", github_checks: "Read the CI checks",
  git_checkout_pr: "Check out the PR", git_status: "Check local changes", git_diff: "Read local changes",
  git_commit: "Commit changes", git_push: "Push changes", files_read: "Read a file", files_search: "Search the code",
  files_list: "List files", files_write: "Edit a file", terminal_run: "Inspect the workspace",
  docker_test: "Run a test", docker_build: "Run the build",
};
const stepStates = { running: "Running", done: "Done", failed: "Failed", skipped: "Skipped" };
const stepName = step => stepNames[step.tool] || step.tool.replace(/^arena__/, "").replaceAll("_", " ");
const agentOf = entry => entry.profile || "chatgpt";
let csrf, timer;
let entries = [];
let open = null;
let loading = false;

async function request(path, parameters = {}) {
  const response = await fetch(`${path}?${new URLSearchParams(parameters)}`, {
    method: "POST", headers: { "X-Gateway-CSRF": csrf }, cache: "no-store",
  });
  const result = await response.json();
  if (!response.ok) throw new Error(typeof result.detail === "string" ? result.detail : "The log could not be loaded.");
  return result;
}

function length(milliseconds) {
  const seconds = Math.max(0, Math.round(milliseconds / 1000));
  return seconds < 60 ? `${seconds}s` : `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
}

function showGateway(gateway) {
  const line = byId("gateway");
  line.dataset.online = String(gateway.online);
  if (!gateway.online) {
    line.textContent = "Offline. New jobs wait or are refused until the gateway reconnects.";
    return;
  }
  const agents = gateway.profiles?.length
    ? `Agents available for jobs: ${gateway.profiles.join(", ")}` : "No agent is available for jobs. Switch one on in the portal";
  line.textContent = `Online. ${gateway.active_jobs} of ${gateway.capacity} running. ${agents}.`;
}

function context(entry) {
  const parts = [`Asked by ${entry.requester}`];
  const start = Date.parse(entry.started_at || entry.created_at);
  if (entry.finished_at) parts.push(`Took ${length(Date.parse(entry.finished_at) - start)}`);
  if (entry.status === "running" && entry.last_step) parts.push(`Now: ${stepName(entry.last_step)}`);
  if (["blocked", "expired"].includes(entry.status) && entry.last_step) parts.push(`Stopped at: ${stepName(entry.last_step)}`);
  return parts.join(" · ");
}

function stepItem(step) {
  const item = document.createElement("li");
  const time = document.createElement("time");
  time.dateTime = step.started_at;
  time.textContent = clock.format(new Date(step.started_at));
  const name = document.createElement("span");
  name.textContent = stepName(step);
  const state = document.createElement("small");
  state.dataset.step = step.status;
  state.textContent = stepStates[step.status] + (step.duration_ms === null ? "" : ` · ${(step.duration_ms / 1000).toFixed(1)}s`);
  item.append(time, name, state);
  return item;
}

function fillDetail(panel) {
  const detail = open.detail;
  panel.querySelector(".note").textContent = detail?.request || (open.error ? "—" : "Loading…");
  panel.querySelector(".timeline").hidden = !detail?.steps?.length;
  panel.querySelector(".steps").replaceChildren(...(detail?.steps || []).map(stepItem));
  panel.querySelector(".result-text").textContent = open.error || (!detail ? "Loading…" : detail.result || {
    queued: "Waiting for the agent to start.", running: "Still working.",
    expired: "No result. The job stopped or never started, and it is not repeated. Check the PR before asking again.",
  }[detail.status]);
}

function draw(entry) {
  const row = byId("entry").content.cloneNode(true);
  const article = row.querySelector("article");
  const button = row.querySelector(".entry");
  const panel = row.querySelector(".detail");
  article.dataset.request = entry.request_id;
  const created = new Date(entry.created_at);
  row.querySelector(".when").dateTime = entry.created_at;
  row.querySelector(".when").textContent = minute.format(created);
  row.querySelector(".title").textContent = `${agentOf(entry)} · ${jobs[entry.skill] || entry.skill} PR #${entry.pr_number}`;
  row.querySelector(".context").textContent = context(entry);
  const badge = row.querySelector(".badge");
  badge.dataset.status = entry.status;
  badge.textContent = labels[entry.status] || entry.status;
  const link = row.querySelector(".pr");
  link.href = `https://github.com/Jayesh-Gaming-World/Game-Arena/pull/${entry.pr_number}`;
  link.textContent = `Open PR #${entry.pr_number} on GitHub`;
  panel.id = `detail-${entry.request_id}`;
  button.setAttribute("aria-controls", panel.id);
  button.addEventListener("click", () => toggle(entry));
  if (open?.id === entry.request_id) {
    panel.hidden = false;
    button.setAttribute("aria-expanded", "true");
    fillDetail(panel);
  }
  return row;
}

function render() {
  const visible = entries.filter(entry => (!filters.agent.value || agentOf(entry) === filters.agent.value)
    && (!filters.job.value || entry.skill === filters.job.value)
    && (!filters.status.value || entry.status === filters.status.value));
  const focused = document.activeElement?.closest("[data-request]")?.dataset.request;
  const days = new Map();
  for (const entry of visible) {
    const name = day.format(new Date(entry.created_at));
    if (!days.has(name)) days.set(name, []);
    days.get(name).push(entry);
  }
  log.replaceChildren(...[...days].map(([name, list]) => {
    const section = document.createElement("section");
    const heading = document.createElement("h2");
    heading.textContent = name;
    const box = document.createElement("div");
    box.className = "day";
    box.append(...list.map(draw));
    section.append(heading, box);
    return section;
  }));
  byId("count").textContent = `${visible.length} ${visible.length === 1 ? "entry" : "entries"}`;
  status.textContent = visible.length ? "" : entries.length ? "No entries match these filters."
    : "No shadow agent has worked yet. Jobs appear here as soon as an agent asks for one.";
  if (focused) log.querySelector(`[data-request="${focused}"] .entry`)?.focus();
}

function agents() {
  const names = [...new Set(entries.map(agentOf))].sort();
  const chosen = filters.agent.value;
  if (chosen && !names.includes(chosen)) names.push(chosen);
  filters.agent.replaceChildren(new Option("All agents", ""), ...names.map(name => new Option(name, name)));
  filters.agent.value = chosen;
}

async function loadDetail() {
  const view = open;
  try {
    view.detail = await request("/local/shadow-requests/result", { request_id: view.id });
    view.error = "";
  } catch (error) {
    view.error = error.message;
  }
  const panel = open === view && log.querySelector(`[data-request="${view.id}"] .detail`);
  if (panel) fillDetail(panel);
}

function toggle(entry) {
  open = open?.id === entry.request_id ? null : { id: entry.request_id, state: entry.status };
  render();
  if (open) void loadDetail();
}

async function refresh() {
  clearTimeout(timer);
  if (loading) return;
  loading = true;
  try {
    const data = await request("/local/shadow-requests");
    entries = data.entries;
    showGateway(data.gateway);
    agents();
    render();
    const current = entries.find(entry => entry.request_id === open?.id);
    if (current && (current.status === "running" || current.status !== open.state)) {
      open.state = current.status;
      void loadDetail();
    }
  } catch (error) {
    // Keep the entries on screen. Say that they may be out of date.
    status.textContent = entries.length ? `Not updated. ${error.message}` : error.message;
  } finally {
    loading = false;
    if (!document.hidden) timer = setTimeout(refresh, 5000);
  }
}

for (const control of Object.values(filters)) control.addEventListener("change", render);
document.addEventListener("visibilitychange", () => {
  if (document.hidden) clearTimeout(timer);
  else if (csrf) void refresh();
});

async function start() {
  const session = await fetch("/local/session", { cache: "no-store" });
  if (!session.ok) throw new Error("Could not connect to the local Agent Portal.");
  csrf = (await session.json()).csrf;
  await refresh();
}
start().catch(error => { status.textContent = error.message; });
