"use strict";
/* Task Queue dashboard. Talks to the REST API on the same origin.
   Every value from the server is inserted with textContent, never as HTML. */

const $ = (selector, root = document) => root.querySelector(selector);
const FINAL = new Set(["succeeded", "dead", "cancelled", "expired"]);
const CANCELLABLE = new Set(["pending", "scheduled", "retrying"]);
const REFRESH_MS = 3000;

/* ---------- small helpers ---------- */

function h(tag, props, ...kids) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props || {})) {
    if (value == null || value === false) continue;
    if (key === "class") node.className = value;
    else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else node.setAttribute(key, value === true ? "" : value);
  }
  for (const kid of kids.flat()) {
    if (kid == null || kid === false) continue;
    node.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return node;
}

const store = {
  read(area, key, fallback) {
    try { return JSON.parse(window[area].getItem(key)) ?? fallback; } catch { return fallback; }
  },
  write(area, key, value) {
    try { window[area].setItem(key, JSON.stringify(value)); } catch { /* storage can be blocked */ }
  },
};

function ago(ms) {
  if (!ms) return "";
  const seconds = Math.max(0, Math.round((Date.now() - ms) / 1000));
  if (seconds < 5) return "just now";
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
  return `${Math.floor(seconds / 86400)}d ago`;
}
const clock = (ms) => (ms ? new Date(ms).toLocaleString() : "");
const plural = (n, one, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;
const shortId = (id) => id.slice(0, 8);

function toast(message, bad = false) {
  const item = h("div", { class: `toast${bad ? " bad" : ""}` }, message);
  $("#toasts").append(item);
  setTimeout(() => item.remove(), bad ? 6000 : 3000);
}

/* ---------- API ---------- */

class ApiError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

let apiKey = store.read("sessionStorage", "tq.key", "");

function describeError(detail) {
  if (typeof detail === "string") return detail;
  if (Array.isArray(detail)) {
    return detail.map((e) => `${(e.loc || []).filter((p) => p !== "body").join(".") || "request"}: ${e.msg}`).join("; ");
  }
  return "Request failed.";
}

function setConnection(state, text) {
  $("#conn").dataset.state = state;
  $("#conn-text").textContent = text;
}

async function request(path, options = {}) {
  const headers = { Accept: "application/json" };
  if (options.json !== undefined) headers["Content-Type"] = "application/json";
  if (apiKey) headers["X-API-Key"] = apiKey;
  let response;
  try {
    response = await fetch(path, {
      method: options.method || "GET",
      headers,
      body: options.json !== undefined ? JSON.stringify(options.json) : undefined,
    });
  } catch {
    setConnection("down", "Can't reach server");
    throw new ApiError(0, "Can't reach the server. Check that the containers are running.");
  }
  setConnection("ok", "Connected");
  if (response.status === 401) {
    askForKey();
    throw new ApiError(401, "An API key is required.");
  }
  if (response.status === 204) return { response, data: null };
  const isJson = (response.headers.get("content-type") || "").includes("json");
  const data = isJson ? await response.json().catch(() => null) : null;
  if (!response.ok) {
    throw new ApiError(response.status, describeError(data && data.detail) || `Request failed (${response.status}).`);
  }
  return { response, data };
}

const api = async (path, options) => (await request(path, options)).data;

async function downloadExport(job) {
  try {
    const { response } = await request(`/jobs/${job.id}/download`);
    const blob = await response.blob();
    const link = h("a", { href: URL.createObjectURL(blob), download: (job.result && job.result.file) || `${job.id}.csv` });
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(link.href), 10000);
  } catch (error) {
    toast(error.message, true);
  }
}

/* ---------- API key dialog ---------- */

function askForKey() {
  const dialog = $("#key-dialog");
  if (!dialog.open) dialog.showModal();
}
$("#key-btn").addEventListener("click", askForKey);
$("#key-form").addEventListener("submit", (event) => {
  if (event.submitter && event.submitter.value === "save") {
    apiKey = $("#key-input").value.trim();
    store.write("sessionStorage", "tq.key", apiKey);
    $("#key-input").value = "";
    $("#key-btn").hidden = false;
    refresh();
  }
});
if (apiKey) $("#key-btn").hidden = false;

/* ---------- tracked jobs (the API has no "list jobs" call, so remember what you send) ---------- */

let tracked = store.read("localStorage", "tq.jobs", []);
const cache = new Map(); // job id -> job object, or {expired: true}

function track(id, task) {
  tracked = [{ id, task, at: Date.now() }, ...tracked.filter((t) => t.id !== id)].slice(0, 50);
  store.write("localStorage", "tq.jobs", tracked);
}

async function loadJob(id) {
  try {
    cache.set(id, await api(`/jobs/${id}`));
  } catch (error) {
    if (error.status === 404) cache.set(id, { id, state: "expired", expired: true });
    else throw error;
  }
  return cache.get(id);
}

/* ---------- shared pieces ---------- */

const badge = (state) => h("span", { class: "badge", "data-s": state }, state);

function empty(title, text, action) {
  return h("div", { class: "empty" }, h("strong", null, title), text, action ? h("div", { class: "row", style: "justify-content:center;margin-top:12px" }, action) : null);
}

function guard(action) {
  return async (event) => {
    const button = event.currentTarget;
    button.disabled = true;
    try { await action(); } catch (error) { toast(error.message, true); } finally { button.disabled = false; }
  };
}

async function updateDeadBadge(queues) {
  const total = queues.reduce((sum, q) => sum + q.dead, 0);
  const node = $("#dead-count");
  node.hidden = total === 0;
  node.textContent = total;
  node.setAttribute("aria-label", `${plural(total, "dead job")}`);
}

/* ---------- view: overview ---------- */

const STATES = [
  ["scheduled", "delayed", "Scheduled"],
  ["ready", "ready", "Waiting"],
  ["processing", "processing", "Running"],
  ["dead", "dead", "Dead"],
];

function headline(queues, workers) {
  const sum = (key) => queues.reduce((total, q) => total + q[key], 0);
  const dead = sum("dead");
  const active = sum("ready") + sum("processing") + sum("delayed");
  if (dead > 0) {
    return h("div", { class: "status-line" },
      h("h1", null, `${plural(dead, "job")} failed and ${dead === 1 ? "needs" : "need"} attention`),
      h("a", { class: "go", href: "#/dead" }, "Review dead letters"));
  }
  if (active > 0) {
    const running = sum("processing");
    return h("h1", null, `${plural(active, "job")} in progress, ${running} running`);
  }
  return h("h1", null, workers.length ? "All queues are idle" : "No workers are running");
}

async function viewOverview(root, first) {
  const [queues, workers] = await Promise.all([api("/queues"), api("/workers")]);
  updateDeadBadge(queues);

  const legend = h("div", { class: "legend", "aria-hidden": "true" },
    STATES.map(([state, , label]) => h("span", { "data-s": state }, h("i", { class: "dot" }), label)));

  const lanes = queues.map((q) => {
    const total = STATES.reduce((sum, [, key]) => sum + q[key], 0);
    const bar = total
      ? h("div", { class: "bar", role: "img", "aria-label": STATES.map(([, key, label]) => `${q[key]} ${label.toLowerCase()}`).join(", ") },
          STATES.map(([state, key]) => q[key] > 0 && h("div", { class: "seg", "data-s": state, style: `flex-grow:${q[key]}` })))
      : h("div", { class: "bar" });
    const counts = h("div", { class: "bar-counts" },
      STATES.map(([state, key, label]) => h("span", { class: `key${q[key] ? "" : " zero"}`, "data-s": state },
        h("i", { class: "dot" }), h("b", null, q[key]), label.toLowerCase())));
    const t = q.totals;
    return h("div", { class: "lane" },
      h("div", { class: "lane-name" }, q.queue,
        h("small", null, q.concurrency_limit ? `up to ${q.concurrency_limit} at once` : "no queue limit")),
      h("div", null, bar, counts),
      h("dl", { class: "totals", "aria-label": `Lifetime totals for ${q.queue}` },
        h("dt", null, "Succeeded"), h("dd", null, t.succeeded),
        h("dt", null, "Retried"), h("dd", null, t.retried),
        h("dt", null, "Dead-lettered"), h("dd", null, t.dead_lettered)));
  });

  const workerTable = workers.length
    ? h("div", { class: "table-wrap" }, h("table", null,
        h("thead", null, h("tr", null, h("th", null, "Worker"), h("th", null, "Queues"), h("th", { class: "num" }, "Busy"), h("th", null, "Seen"))),
        h("tbody", null, workers.map((w) => h("tr", null,
          h("td", { class: "mono" }, w.id.length > 22 ? `${w.id.slice(0, 22)}…` : w.id),
          h("td", null, w.queues.split(",").join(", ")),
          h("td", { class: "num" }, `${w.active} / ${w.concurrency}`),
          h("td", null, ago(Number(w.last_seen) * 1000)))))))
    : empty("No workers online", "Jobs will wait until a worker starts.", h("code", null, "docker compose up -d"));

  root.replaceChildren(
    h("div", { class: "page-head" }, headline(queues, workers)),
    h("section", { class: "panel", "aria-label": "Queues" }, h("h2", null, "Where jobs are right now"), legend, lanes),
    h("section", { class: "panel", "aria-label": "Workers" }, h("h2", null, `Workers (${workers.length})`), workerTable));
}

/* ---------- view: send a job ---------- */

const EXAMPLES = {
  send_email: { to: "asha@example.com", subject: "Welcome", body: "Your account is ready." },
  export_data: { format: "csv", sample_rows: 500 },
  sleep: { seconds: 5 },
  flaky: { fail_times: 2 },
};

const PRESETS = [
  { title: "20 five-second jobs", note: "Watch them run side by side", jobs: () => Array.from({ length: 20 }, () => ({ task: "sleep", payload: { seconds: 5 } })) },
  { title: "A job that fails twice", note: "Retries with a growing delay, then succeeds", jobs: () => [{ task: "flaky", payload: { fail_times: 2 } }] },
  { title: "A job that always fails", note: "Ends up in dead letters", jobs: () => [{ task: "flaky", payload: { fail_times: 99 }, max_retries: 1, backoff_base_seconds: 0.5 }] },
];

async function submitJob(body) {
  const result = await api("/jobs", { method: "POST", json: body });
  track(result.id, body.task);
  return result;
}

let tasksCache = null;

async function viewSubmit(root, first) {
  if (!first) return; // keep what the person is typing
  tasksCache = tasksCache || (await api("/tasks"));
  const tasks = tasksCache;

  const select = h("select", { id: "f-task" }, tasks.map((t) => h("option", { value: t.task }, t.task)));
  const payload = h("textarea", { id: "f-payload", spellcheck: "false", "aria-describedby": "payload-hint" });
  const hint = h("p", { class: "hint", id: "payload-hint" });
  const number = (id, label, placeholder) => h("div", null, h("label", { for: id }, label), h("input", { id, type: "number", min: "0", step: "any", placeholder }));
  const errorBox = h("p", { class: "err", role: "alert", hidden: true });

  const useTask = () => {
    const spec = tasks.find((t) => t.task === select.value);
    const example = EXAMPLES[spec.task] || Object.fromEntries(Object.keys(spec.payload_schema.properties || {}).map((k) => [k, ""]));
    payload.value = JSON.stringify(example, null, 2);
    const fields = Object.keys(spec.payload_schema.properties || {}).join(", ");
    hint.textContent = `Runs on the ${spec.queue} queue. Up to ${spec.max_retries} retries, ${spec.timeout_seconds}s limit per attempt. Fields: ${fields}.`;
  };
  select.addEventListener("change", useTask);
  useTask();

  const form = h("form", { class: "stack", novalidate: true, onsubmit: async (event) => {
    event.preventDefault();
    errorBox.hidden = true;
    let parsed;
    try { parsed = JSON.parse(payload.value); } catch {
      errorBox.textContent = "The payload isn't valid JSON. Check for missing quotes or commas.";
      errorBox.hidden = false;
      return;
    }
    const body = { task: select.value, payload: parsed };
    for (const [id, key] of [["f-delay", "delay_seconds"], ["f-retries", "max_retries"], ["f-timeout", "timeout_seconds"], ["f-backoff", "backoff_base_seconds"]]) {
      const value = $(`#${id}`).value;
      if (value !== "") body[key] = Number(value);
    }
    const idem = $("#f-idem").value.trim();
    if (idem) body.idempotency_key = idem;
    const button = $("#f-send");
    button.disabled = true;
    try {
      const result = await submitJob(body);
      toast(result.created ? `Job ${shortId(result.id)} sent` : `Same idempotency key: showing job ${shortId(result.id)}`);
      location.hash = `#/jobs/${result.id}`;
    } catch (error) {
      errorBox.textContent = error.message;
      errorBox.hidden = false;
    } finally { button.disabled = false; }
  } },
    h("div", null, h("label", { for: "f-task" }, "Task"), select),
    h("div", null, h("label", { for: "f-payload" }, "Payload (JSON)"), payload, hint),
    h("details", null, h("summary", null, "Options"),
      h("div", { class: "fields" },
        number("f-delay", "Delay (seconds)", "0"),
        number("f-retries", "Max retries", "task default"),
        number("f-timeout", "Timeout (seconds)", "task default"),
        number("f-backoff", "Retry delay base (seconds)", "task default")),
      h("div", { style: "margin-top:12px" }, h("label", { for: "f-idem" }, "Idempotency key"),
        h("input", { id: "f-idem", type: "text", autocomplete: "off", maxlength: "200" }),
        h("p", { class: "hint" }, "Sending the same key again returns the existing job instead of creating a duplicate."))),
    errorBox,
    h("div", { class: "row" }, h("button", { class: "btn primary", id: "f-send", type: "submit" }, "Send job")));

  const presets = h("div", { class: "presets" }, PRESETS.map((preset) =>
    h("button", { class: "btn preset", type: "button", onclick: guard(async () => {
      const jobs = preset.jobs();
      const results = [];
      for (const job of jobs) results.push(await submitJob(job));
      toast(`${plural(results.length, "job")} sent`);
      location.hash = jobs.length === 1 ? `#/jobs/${results[0].id}` : "#/";
    }) }, preset.title, h("small", null, preset.note))));

  root.replaceChildren(
    h("div", { class: "page-head" }, h("div", null, h("h1", null, "Send a job"), h("p", null, "Jobs run in the background. Pick a task, edit its payload and send it."))),
    h("div", { class: "grid-2" },
      h("section", { class: "panel" }, h("h2", null, "New job"), form),
      h("section", { class: "panel" }, h("h2", null, "Try the queue"), h("p", { class: "muted small", style: "margin-bottom:12px" }, "One click, ready-made jobs. Open Overview in another tab to watch."), presets)));
}

/* ---------- view: jobs ---------- */

function fieldRows(job) {
  const rows = [];
  const add = (label, value) => value !== undefined && value !== "" && rows.push(h("dt", null, label), h("dd", null, value));
  add("State", badge(job.state));
  add("Task", job.task);
  add("Queue", job.queue);
  add("Attempts", `${job.attempts} of ${job.max_retries + 1} allowed`);
  add("Created", job.created_at && `${clock(job.created_at)} (${ago(job.created_at)})`);
  add("Started", job.started_at && clock(job.started_at));
  add("Finished", job.finished_at && clock(job.finished_at));
  add("Runs again", job.run_at && (job.run_at > Date.now() ? `in ${Math.ceil((job.run_at - Date.now()) / 1000)}s` : "now"));
  add("Worker", job.worker && h("span", { class: "mono" }, job.worker));
  return rows;
}

function jobDetail(id) {
  const job = cache.get(id);
  if (!job) return empty("Loading", "");
  if (job.expired) {
    return empty("This job is gone", "Finished jobs are kept for 24 hours, then removed.");
  }
  const pre = (value) => h("pre", null, typeof value === "string" ? value : JSON.stringify(value, null, 2));
  const actions = [];
  if (CANCELLABLE.has(job.state)) {
    actions.push(h("button", { class: "btn danger", type: "button", onclick: guard(async () => {
      await api(`/jobs/${job.id}`, { method: "DELETE" });
      toast("Job cancelled");
      await loadJob(job.id);
      refresh();
    }) }, "Cancel job"));
  }
  if (job.state === "succeeded" && job.task === "export_data") {
    actions.push(h("button", { class: "btn primary", type: "button", onclick: guard(() => downloadExport(job)) }, "Download file"));
  }
  if (job.state === "dead") {
    actions.push(h("button", { class: "btn primary", type: "button", onclick: guard(async () => {
      await api(`/dead/${job.id}/retry`, { method: "POST" });
      toast("Job sent back to the queue");
      await loadJob(job.id);
      refresh();
    }) }, "Retry job"));
  }
  return h("div", { class: "detail stack" },
    h("h2", { class: "mono" }, job.id),
    h("dl", null, fieldRows(job)),
    job.last_error && h("div", null, h("h2", { style: "margin-bottom:6px" }, "Last error"), h("pre", { class: "err" }, job.last_error)),
    job.result !== undefined && h("div", null, h("h2", { style: "margin-bottom:6px" }, "Result"), pre(job.result)),
    h("div", null, h("h2", { style: "margin-bottom:6px" }, "Payload"), pre(job.payload)),
    actions.length ? h("div", { class: "row" }, actions) : null);
}

async function viewJobs(root, first, selected) {
  const toLoad = tracked.filter((t) => !cache.has(t.id) || !FINAL.has(cache.get(t.id).state)).map((t) => t.id);
  if (selected && !toLoad.includes(selected) && (!cache.has(selected) || !FINAL.has(cache.get(selected).state))) toLoad.push(selected);
  await Promise.all(toLoad.map((id) => loadJob(id).catch(() => {})));
  if (selected && !cache.has(selected)) await loadJob(selected).catch(() => {});

  const keepFocus = document.activeElement && document.activeElement.id === "lookup-id" ? $("#lookup-id").value : null;
  const open = (id) => { location.hash = `#/jobs/${id}`; };

  const lookup = h("form", { class: "lookup", onsubmit: (event) => {
    event.preventDefault();
    const id = $("#lookup-id").value.trim().toLowerCase();
    if (!/^[0-9a-f]{32}$/.test(id)) { toast("Job IDs are 32 characters of 0-9 and a-f.", true); return; }
    open(id);
  } },
    h("input", { id: "lookup-id", type: "text", placeholder: "Find a job by its ID", "aria-label": "Job ID", autocomplete: "off", spellcheck: "false" }),
    h("button", { class: "btn", type: "submit" }, "Find"));

  const list = tracked.length
    ? h("div", { class: "table-wrap" }, h("table", null,
        h("thead", null, h("tr", null, h("th", null, "Job"), h("th", null, "Task"), h("th", null, "State"), h("th", { class: "num" }, "Tries"))),
        h("tbody", null, tracked.map((t) => {
          const job = cache.get(t.id);
          return h("tr", { "data-open": true, tabindex: "0", "aria-selected": t.id === selected ? "true" : "false",
            onclick: () => open(t.id), onkeydown: (e) => { if (e.key === "Enter") open(t.id); } },
            h("td", null, h("span", { class: "mono" }, shortId(t.id)), h("div", { class: "muted small" }, ago(t.at))),
            h("td", null, t.task),
            h("td", null, job ? badge(job.state) : "…"),
            h("td", { class: "num" }, job && !job.expired ? job.attempts : ""));
        }))))
    : empty("No jobs yet", "Jobs you send from this browser show up here.", h("a", { class: "btn primary", href: "#/submit", style: "text-decoration:none" }, "Send a job"));

  root.replaceChildren(
    h("div", { class: "page-head" }, h("div", null, h("h1", null, "Jobs"), h("p", null, "Jobs you sent from this browser, newest first. Select one to see its payload, result and errors."))),
    h("div", { class: "grid-2" },
      h("section", { class: "panel" }, h("div", { class: "stack" }, lookup, list)),
      h("section", { class: "panel", "aria-live": "polite" }, selected ? jobDetail(selected) : empty("Select a job", "Its details appear here."))));
  if (keepFocus !== null) { const box = $("#lookup-id"); box.value = keepFocus; box.focus(); }
}

/* ---------- view: dead letters ---------- */

let deadQueue = null;

async function viewDead(root, first, queueFromRoute) {
  const queues = await api("/queues");
  updateDeadBadge(queues);
  const names = queues.map((q) => q.queue);
  if (queueFromRoute && names.includes(queueFromRoute)) deadQueue = queueFromRoute;
  if (!deadQueue || !names.includes(deadQueue)) deadQueue = (queues.find((q) => q.dead > 0) || queues[0] || {}).queue;
  const dead = deadQueue ? await api(`/queues/${encodeURIComponent(deadQueue)}/dead?limit=100`) : [];

  const picker = h("select", { "aria-label": "Queue", style: "width:auto", onchange: (e) => { deadQueue = e.target.value; refresh(); } },
    queues.map((q) => h("option", { value: q.queue, selected: q.queue === deadQueue }, `${q.queue} (${q.dead})`)));

  const items = dead.length
    ? dead.map((job) => h("div", { class: "dead-item" },
        h("header", null, h("strong", null, job.task), h("a", { class: "mono", href: `#/jobs/${job.id}` }, shortId(job.id)),
          h("span", { class: "muted small" }, `${plural(job.attempts, "attempt")}, failed ${ago(job.finished_at)}`)),
        h("pre", { class: "err" }, job.last_error || "No error recorded"),
        h("div", { class: "row" },
          h("button", { class: "btn sm primary", type: "button", onclick: guard(async () => {
            await api(`/dead/${job.id}/retry`, { method: "POST" });
            toast("Job sent back to the queue");
            refresh();
          }) }, "Retry"),
          h("button", { class: "btn sm danger", type: "button", onclick: guard(async () => {
            if (!confirm("Delete this job permanently?")) return;
            await api(`/dead/${job.id}`, { method: "DELETE" });
            toast("Job deleted");
            refresh();
          }) }, "Delete"))))
    : [empty("Nothing has failed", "Jobs that run out of retries are kept here so you can fix the cause and retry them.")];

  root.replaceChildren(
    h("div", { class: "page-head" },
      h("div", null, h("h1", null, "Dead letters"), h("p", null, "Jobs that failed every attempt. Fix the cause, then retry them.")),
      h("div", { class: "row" }, picker,
        dead.length > 1 && h("button", { class: "btn", type: "button", onclick: guard(async () => {
          const { requeued } = await api(`/queues/${encodeURIComponent(deadQueue)}/dead/retry`, { method: "POST" });
          toast(`${plural(requeued, "job")} sent back to the queue`);
          refresh();
        }) }, `Retry all ${dead.length}`))),
    h("section", { class: "panel" }, items));
}

/* ---------- router ---------- */

const root = $("#view");
let route = { name: "overview" };
let rendered = null;
let busy = false;

function parseRoute() {
  const [, name = "", arg] = location.hash.split("/");
  if (name === "submit") return { name: "submit" };
  if (name === "jobs") return { name: "jobs", arg: /^[0-9a-f]{32}$/.test(arg || "") ? arg : null };
  if (name === "dead") return { name: "dead", arg: arg ? decodeURIComponent(arg) : null };
  return { name: "overview" };
}

const VIEWS = { overview: viewOverview, submit: viewSubmit, jobs: viewJobs, dead: viewDead };
const TITLES = { overview: "Overview", submit: "Send a job", jobs: "Jobs", dead: "Dead letters" };

async function refresh() {
  if (busy) return;
  busy = true;
  const first = rendered !== location.hash;
  try {
    await VIEWS[route.name](root, first, route.arg);
    rendered = location.hash;
  } catch (error) {
    if (error.status !== 401 && first) {
      root.replaceChildren(h("section", { class: "panel" }, empty("Couldn't load this page", error.message,
        h("button", { class: "btn", type: "button", onclick: () => refresh() }, "Try again"))));
    }
  } finally { busy = false; }
}

function navigate() {
  route = parseRoute();
  rendered = null;
  document.title = `${TITLES[route.name]} · Task Queue`;
  for (const link of document.querySelectorAll(".tabs a")) {
    if (link.dataset.route === route.name) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  refresh().then(() => { if (route.name !== "overview") root.focus({ preventScroll: true }); });
}

window.addEventListener("hashchange", navigate);

const auto = $("#auto");
auto.checked = store.read("localStorage", "tq.live", true);
auto.addEventListener("change", () => store.write("localStorage", "tq.live", auto.checked));
setInterval(() => {
  const typing = ["INPUT", "TEXTAREA", "SELECT"].includes(document.activeElement && document.activeElement.tagName);
  if (auto.checked && !document.hidden && !(route.name === "submit") && !typing) refresh();
}, REFRESH_MS);
document.addEventListener("visibilitychange", () => { if (!document.hidden) refresh(); });

navigate();
