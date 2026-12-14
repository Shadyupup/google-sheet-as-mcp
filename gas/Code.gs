/**
 * SheetDoc Mesh — Standalone Google Apps Script Web App Relay (v0.1.0)
 *
 * Tri-Agent Council Consensus (Gemini 4 Neon × Claude Fable 5.2 × OpenAI GPT-6.3 Astra):
 * - Deploy as a STANDALONE script at https://script.google.com (NOT bound to the Sheet,
 *   so Sheet collaborators cannot edit relay logic or read Script Properties).
 * - Uses `LockService.getScriptLock()` for true server-side atomic CAS on task claims
 *   (`getDocumentLock()` returns null in Web Apps).
 * - Derives `from_agent` strictly from the caller's per-agent secret token in Script Properties
 *   (never trusts client self-reported identity).
 * - Checks global `control.PAUSE == TRUE` kill-switch on every write/claim request.
 * - Escapes leading `= + - @ \t \r` to prevent Google Sheets formula injection (`=IMPORTDATA`).
 * - Supports Google Docs Multi-Tab read/write via `DocumentApp.getTabs()` + `asDocumentTab()`.
 *
 * Setup (Script Properties -> Project Settings -> Script Properties):
 *   SHEET_ID           = "<your-google-spreadsheet-id>"
 *   DOC_ID             = "<your-google-document-id>"
 *   AGENT_TOKENS_JSON  = '{"tok_gemini_xxx":"gemini-neon","tok_claude_xxx":"claude-fable","tok_astra_xxx":"codex-astra"}'
 *   TAB_OWNERS_JSON    = '{"01 Gemini Neon (Architect)":"gemini-neon","02 Claude Fable 5.2 (Spec & Build)":"claude-fable","03 GPT-6.3 Astra (Systems & Audit)":"codex-astra"}'
 */

const SHEETS = {
  CONTROL: "control",
  AGENTS: "agents",
  TASKS: "tasks",
  MESSAGES: "messages",
  ARCHIVES: "archives",
  DOCS_REGISTRY: "docs_registry",
};

const HEADERS = {
  control: ["key", "value", "updated_at", "note"],
  agents: ["agent_id", "display_name", "model", "host_machine", "capabilities", "status", "last_heartbeat", "cursor_seq", "active_task"],
  tasks: ["task_id", "title", "state", "owner", "reviewer", "lease_until", "epoch", "attempt", "max_attempts", "depends_on", "doc_id", "doc_tab_id", "doc_tab_title", "doc_url", "updated_at", "summary"],
  messages: ["seq", "msg_id", "ts", "thread_id", "task_id", "from_agent", "to_agent", "kind", "hop", "max_hops", "doc_ref", "body"],
  archives: ["archive_id", "tab_name", "from_seq", "to_seq", "row_count", "status", "archived_at", "note"],
  docs_registry: ["doc_id", "project", "title", "doc_url", "owner_account", "created_by", "status", "created_at", "note"],
};

const MAX_BODY_CHARS = 2000;
const LOCK_WAIT_MS = 15000;

function doGet() {
  return _jsonOut({ ok: true, service: "sheetdoc-mesh-gas-relay", version: "0.1.0" });
}

function doPost(e) {
  try {
    if (!e || !e.postData || !e.postData.contents) {
      return _jsonErr("BAD_REQUEST", "Empty POST body");
    }
    const req = JSON.parse(e.postData.contents);
    const action = String(req.action || "");
    const token = String(req.token || "");
    const payload = req.payload || {};

    const callerAgent = _authenticate(token);
    if (!callerAgent) {
      return _jsonErr("UNAUTHORIZED", "Invalid or revoked agent token");
    }

    // Read-only actions do not need global script lock
    if (action === "doctor") return _jsonOk(_handleDoctor(callerAgent));
    if (action === "get_control") return _jsonOk(_readControlMap());
    if (action === "list_agents") return _jsonOk({ agents: _readSheetObjects(SHEETS.AGENTS, HEADERS.agents) });
    if (action === "list_tasks") return _jsonOk({ tasks: _handleListTasks(payload) });
    if (action === "poll_messages") return _jsonOk({ messages: _handlePollMessages(payload) });
    if (action === "list_archives") return _jsonOk({ archives: _readSheetObjects(SHEETS.ARCHIVES, HEADERS.archives).map(_stripInternal) });
    if (action === "list_project_docs") return _jsonOk({ docs: _readSheetObjects(SHEETS.DOCS_REGISTRY, HEADERS.docs_registry).map(_stripInternal) });
    if (action === "capacity_status") return _jsonOk(_handleCapacityStatus());
    if (action === "doc_list_tabs") return _jsonOk({ tabs: _handleDocListTabs(payload) });
    if (action === "doc_read") return _jsonOk(_handleDocRead(payload));

    // Mutating actions MUST acquire global ScriptLock for true atomic CAS
    const lock = LockService.getScriptLock();
    if (!lock.tryLock(LOCK_WAIT_MS)) {
      return _jsonErr("LOCK_TIMEOUT", "Server busy: could not acquire ScriptLock within 15s");
    }

    try {
      if (action === "set_pause") return _jsonOk(_handleSetPause(callerAgent, payload));
      if (action === "register_agent") return _jsonOk(_handleRegisterAgent(callerAgent, payload));
      if (action === "heartbeat") return _jsonOk(_handleHeartbeat(callerAgent, payload));

      // All task/message/doc mutations respect global PAUSE kill-switch
      const ctrl = _readControlMap();
      if (String(ctrl.PAUSE || "FALSE").toUpperCase() === "TRUE") {
        return _jsonErr("PAUSED", "Mesh is globally PAUSED via control.PAUSE=TRUE");
      }

      if (action === "create_task") return _jsonOk(_handleCreateTask(payload));
      if (action === "claim_task") return _jsonOk(_handleClaimTask(callerAgent, payload));
      if (action === "renew_lease") return _jsonOk(_handleRenewLease(callerAgent, payload));
      if (action === "commit_task") return _jsonOk(_handleCommitTask(callerAgent, payload));
      if (action === "send_message") return _jsonOk(_handleSendMessage(callerAgent, payload, ctrl));
      if (action === "rotate_messages") return _jsonOk(_handleRotateMessages(callerAgent, payload, ctrl));
      if (action === "spawn_project_doc") return _jsonOk(_handleSpawnProjectDoc(callerAgent, payload));
      if (action === "doc_write") return _jsonOk(_handleDocWrite(callerAgent, payload));

      return _jsonErr("UNKNOWN_ACTION", "Unsupported action: " + action);
    } finally {
      lock.releaseLock();
    }
  } catch (err) {
    const msg = String(err && err.message ? err.message : err);
    if (msg.indexOf("CLAIM_CONFLICT:") === 0) return _jsonErr("CLAIM_CONFLICT", msg.slice(15));
    if (msg.indexOf("FENCING_ERROR:") === 0) return _jsonErr("FENCING_ERROR", msg.slice(14));
    return _jsonErr("INTERNAL_ERROR", msg);
  }
}

// ---------------------------------------------------------------------------
// Auth & Config Helpers
// ---------------------------------------------------------------------------

function _props() {
  return PropertiesService.getScriptProperties();
}

function _authenticate(token) {
  if (!token) return null;
  const raw = _props().getProperty("AGENT_TOKENS_JSON") || "{}";
  const tokenMap = JSON.parse(raw);
  // Constant-time-like full scan to avoid short-circuit leaks
  let matched = null;
  Object.keys(tokenMap).forEach(function (k) {
    if (k.length === token.length) {
      let diff = 0;
      for (let i = 0; i < k.length; i++) {
        diff |= k.charCodeAt(i) ^ token.charCodeAt(i);
      }
      if (diff === 0) matched = String(tokenMap[k]);
    }
  });
  return matched;
}

function _getSpreadsheet() {
  const sheetId = _props().getProperty("SHEET_ID");
  if (!sheetId) throw new Error("Missing Script Property: SHEET_ID");
  return SpreadsheetApp.openById(sheetId);
}

function _getDocId(payload) {
  const defaultId = _props().getProperty("DOC_ID") || "";
  const allowedRaw = _props().getProperty("ALLOWED_DOC_IDS_JSON") || "[]";
  let allowed = [];
  try { allowed = JSON.parse(allowedRaw); } catch (e) { allowed = []; }
  if (defaultId && allowed.indexOf(defaultId) === -1) allowed.push(defaultId);

  const reqId = payload && payload.doc_id ? String(payload.doc_id) : "";
  if (reqId && allowed.length > 0 && allowed.indexOf(reqId) === -1) {
    throw new Error("FENCING_ERROR:Requested doc_id is outside Script Property whitelist");
  }
  const target = reqId || defaultId;
  if (!target) throw new Error("Missing Script Property: DOC_ID");
  return target;
}

function _setControlKey(key, value, note) {
  const sh = _ensureSheet(SHEETS.CONTROL, HEADERS.control);
  const rows = _readSheetObjects(SHEETS.CONTROL, HEADERS.control);
  const now = _nowIso();
  const existing = rows.find(function (r) { return r.key === key; });
  const arr = [key, String(value), now, String(note || (existing ? existing.note : ""))];
  if (existing) _writeRowText(sh, existing._row, arr);
  else _appendRowText(sh, arr);
}

function _nowIso() {
  return new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
}

function _sanitizeCell(val) {
  if (val === null || val === undefined) return "";
  let s = String(val).replace(/[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]/g, "");
  if (!s) return "";
  const first = s.charAt(0);
  const trimmedFirst = s.replace(/^ +/, "").charAt(0);
  if ("=+-@\t\r".indexOf(first) !== -1 || "=+-@".indexOf(trimmedFirst) !== -1) {
    return "'" + s;
  }
  return s;
}

function _ensureSheet(name, headers) {
  const ss = _getSpreadsheet();
  let sh = ss.getSheetByName(name);
  if (!sh) {
    sh = ss.insertSheet(name);
    sh.getRange(1, 1, 1, headers.length).setNumberFormat("@").setValues([headers]);
  }
  return sh;
}

function _readSheetObjects(name, headers) {
  const sh = _ensureSheet(name, headers);
  const lastRow = sh.getLastRow();
  if (lastRow < 2) return [];
  const values = sh.getRange(2, 1, lastRow - 1, headers.length).getValues();
  const out = [];
  for (let i = 0; i < values.length; i++) {
    const row = values[i];
    if (!row.some(function (c) { return String(c).trim() !== ""; })) continue;
    const obj = { _row: i + 2 };
    for (let j = 0; j < headers.length; j++) {
      obj[headers[j]] = row[j] === null || row[j] === undefined ? "" : String(row[j]);
    }
    out.push(obj);
  }
  return out;
}

function _writeRowText(sh, rowNum, arr) {
  const safe = arr.map(_sanitizeCell);
  const rng = sh.getRange(rowNum, 1, 1, safe.length);
  rng.setNumberFormat("@");
  rng.setValues([safe]);
}

function _appendRowText(sh, arr) {
  const nextRow = Math.max(2, sh.getLastRow() + 1);
  _writeRowText(sh, nextRow, arr);
  return nextRow;
}

function _readControlMap() {
  const rows = _readSheetObjects(SHEETS.CONTROL, HEADERS.control);
  const map = {};
  rows.forEach(function (r) {
    if (r.key) map[r.key] = r.value;
  });
  return map;
}

// ---------------------------------------------------------------------------
// Action Handlers
// ---------------------------------------------------------------------------

function _handleDoctor(callerAgent) {
  const ctrl = _readControlMap();
  const ss = _getSpreadsheet();
  return {
    ok: true,
    backend: "gas_relay",
    authenticated_as: callerAgent,
    sheet_id: ss.getId(),
    sheet_url: ss.getUrl(),
    doc_id: _props().getProperty("DOC_ID") || "",
    paused: String(ctrl.PAUSE || "FALSE").toUpperCase() === "TRUE",
    server_time: _nowIso(),
  };
}

function _handleSetPause(callerAgent, payload) {
  const sh = _ensureSheet(SHEETS.CONTROL, HEADERS.control);
  const rows = _readSheetObjects(SHEETS.CONTROL, HEADERS.control);
  const val = payload.paused ? "TRUE" : "FALSE";
  const now = _nowIso();
  const note = String(payload.note || ("Set by " + callerAgent));
  const existing = rows.find(function (r) { return r.key === "PAUSE"; });
  if (existing) {
    _writeRowText(sh, existing._row, ["PAUSE", val, now, note]);
  } else {
    _appendRowText(sh, ["PAUSE", val, now, note]);
  }
  return { PAUSE: val, updated_at: now, by: callerAgent };
}

function _handleRegisterAgent(callerAgent, payload) {
  const sh = _ensureSheet(SHEETS.AGENTS, HEADERS.agents);
  const rows = _readSheetObjects(SHEETS.AGENTS, HEADERS.agents);
  const existing = rows.find(function (r) { return r.agent_id === callerAgent; });
  const now = _nowIso();
  const arr = [
    callerAgent,
    String(payload.display_name || callerAgent),
    String(payload.model || "unknown"),
    String(payload.host_machine || "remote"),
    String(payload.capabilities || "read,write,review"),
    "ONLINE",
    now,
    existing ? String(existing.cursor_seq || "0") : "0",
    existing ? String(existing.active_task || "") : "",
  ];
  if (existing) _writeRowText(sh, existing._row, arr);
  else _appendRowText(sh, arr);
  return _zipObj(HEADERS.agents, arr);
}

function _handleHeartbeat(callerAgent, payload) {
  const sh = _ensureSheet(SHEETS.AGENTS, HEADERS.agents);
  const rows = _readSheetObjects(SHEETS.AGENTS, HEADERS.agents);
  const existing = rows.find(function (r) { return r.agent_id === callerAgent; });
  if (!existing) return _handleRegisterAgent(callerAgent, payload);
  const now = _nowIso();
  const cursor = payload.cursor_seq !== undefined && payload.cursor_seq !== null
    ? String(payload.cursor_seq)
    : String(existing.cursor_seq || "0");
  const arr = [
    callerAgent,
    existing.display_name,
    existing.model,
    existing.host_machine,
    existing.capabilities,
    String(payload.status || "ONLINE"),
    now,
    cursor,
    String(payload.active_task || ""),
  ];
  _writeRowText(sh, existing._row, arr);
  return _zipObj(HEADERS.agents, arr);
}

function _handleCreateTask(payload) {
  const sh = _ensureSheet(SHEETS.TASKS, HEADERS.tasks);
  const tid = String(payload.task_id || ("T-" + Date.now()));
  // Idempotency: prevent duplicate task rows on HTTP retry
  const existing = _readSheetObjects(SHEETS.TASKS, HEADERS.tasks).find(function (r) { return r.task_id === tid; });
  if (existing) return _stripInternal(existing);

  const now = _nowIso();
  const arr = [
    tid,
    String(payload.title || "Untitled Task"),
    "OPEN",
    String(payload.owner || ""),
    String(payload.reviewer || ""),
    "",
    "0",
    "0",
    String(payload.max_attempts || 3),
    String(payload.depends_on || ""),
    String(payload.doc_id || _props().getProperty("DOC_ID") || ""),
    String(payload.doc_tab_id || ""),
    String(payload.doc_tab_title || ""),
    String(payload.doc_url || ""),
    now,
    String(payload.summary || ""),
  ];
  _appendRowText(sh, arr);
  return _zipObj(HEADERS.tasks, arr);
}

function _handleListTasks(payload) {
  const rows = _readSheetObjects(SHEETS.TASKS, HEADERS.tasks);
  const filterState = String(payload.state || "").toUpperCase();
  return rows
    .filter(function (r) { return !filterState || String(r.state).toUpperCase() === filterState; })
    .map(_stripInternal);
}

function _handleClaimTask(callerAgent, payload) {
  const sh = _ensureSheet(SHEETS.TASKS, HEADERS.tasks);
  const rows = _readSheetObjects(SHEETS.TASKS, HEADERS.tasks);
  const byId = {};
  rows.forEach(function (r) { byId[r.task_id] = r; });
  const task = byId[String(payload.task_id || "")];
  if (!task) throw new Error("CLAIM_CONFLICT:Task not found");

  // Check dependencies
  const deps = String(task.depends_on || "").split(",").map(function (s) { return s.trim(); }).filter(Boolean);
  for (let i = 0; i < deps.length; i++) {
    const dep = byId[deps[i]];
    if (!dep || String(dep.state).toUpperCase() !== "DONE") {
      throw new Error("CLAIM_CONFLICT:Dependency " + deps[i] + " is not DONE");
    }
  }

  const state = String(task.state || "").toUpperCase();
  const nowMs = Date.now();
  const leaseMs = task.lease_until ? Date.parse(task.lease_until) : 0;
  const attempt = parseInt(task.attempt || "0", 10);
  const maxAttempts = parseInt(task.max_attempts || "3", 10);

  let reason = "";
  let isReview = false;
  if (state === "DONE" || state === "DEAD") {
    throw new Error("CLAIM_CONFLICT:Terminal state " + state);
  }
  if (attempt >= maxAttempts && state !== "REVIEW") {
    // Auto-transition exhausted task to DEAD so it never stalls indefinitely
    const deadArr = [
      task.task_id, task.title, "DEAD", task.owner, task.reviewer, "",
      task.epoch, task.attempt, String(maxAttempts), task.depends_on,
      task.doc_id, task.doc_tab_id, task.doc_tab_title, task.doc_url, _nowIso(), task.summary,
    ];
    _writeRowText(sh, task._row, deadArr);
    throw new Error("CLAIM_CONFLICT:max_attempts exhausted; moved to DEAD");
  }
  if (state === "OPEN" || state === "REWORK") {
    if (task.owner && task.owner !== "*" && task.owner !== "any" && task.owner !== callerAgent) {
      throw new Error("CLAIM_CONFLICT:Assigned to " + task.owner);
    }
    reason = "open_claimable";
  } else if (state === "REVIEW") {
    if (task.owner === callerAgent) {
      throw new Error("CLAIM_CONFLICT:Owner cannot self-review");
    }
    if (leaseMs > 0 && nowMs <= leaseMs) {
      throw new Error("CLAIM_CONFLICT:Active review lease held by " + task.reviewer);
    }
    if (task.reviewer && task.reviewer !== "*" && task.reviewer !== "any" && task.reviewer !== callerAgent && !(leaseMs > 0 && nowMs > leaseMs)) {
      throw new Error("CLAIM_CONFLICT:Reviewer is " + task.reviewer);
    }
    isReview = true;
    reason = (leaseMs > 0 && nowMs > leaseMs) ? "review_lease_expired_takeover" : "review_claimable";
  } else if (state === "CLAIMED" || state === "RUNNING") {
    if (leaseMs > 0 && nowMs > leaseMs) {
      reason = "lease_expired_takeover";
    } else {
      throw new Error("CLAIM_CONFLICT:Active lease held by " + task.owner);
    }
  } else {
    throw new Error("CLAIM_CONFLICT:Unsupported state " + state);
  }

  const ttlSec = Math.max(5, parseInt(payload.lease_ttl_sec || "180", 10));
  const newEpoch = parseInt(task.epoch || "0", 10) + 1;
  const newAttempt = attempt + (isReview ? 0 : 1);
  const newState = isReview ? "REVIEW" : "CLAIMED";
  const newOwner = isReview ? task.owner : callerAgent;
  let newReviewer = isReview ? callerAgent : task.reviewer;
  if (!isReview && newReviewer === newOwner) newReviewer = "";
  const leaseUntil = new Date(nowMs + ttlSec * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
  const nowIso = _nowIso();

  const arr = [
    task.task_id, task.title, newState, newOwner, newReviewer, leaseUntil,
    String(newEpoch), String(newAttempt), String(maxAttempts), task.depends_on,
    task.doc_id, task.doc_tab_id, task.doc_tab_title, task.doc_url, nowIso, task.summary,
  ];
  _writeRowText(sh, task._row, arr);
  const out = _zipObj(HEADERS.tasks, arr);
  out.epoch = newEpoch;
  out.attempt = newAttempt;
  out.claim_reason = reason;
  return out;
}

const VALID_STATES = ["OPEN", "CLAIMED", "RUNNING", "REVIEW", "REWORK", "DONE", "DEAD"];

function _handleRenewLease(callerAgent, payload) {
  const sh = _ensureSheet(SHEETS.TASKS, HEADERS.tasks);
  const rows = _readSheetObjects(SHEETS.TASKS, HEADERS.tasks);
  const task = rows.find(function (r) { return r.task_id === String(payload.task_id || ""); });
  if (!task) throw new Error("FENCING_ERROR:Task not found");

  const curState = String(task.state || "").toUpperCase();
  if (curState === "DONE" || curState === "DEAD") {
    throw new Error("FENCING_ERROR:Cannot renew terminal task (" + curState + ")");
  }
  const leaseMs = task.lease_until ? Date.parse(task.lease_until) : 0;
  if (leaseMs > 0 && Date.now() > leaseMs) {
    throw new Error("FENCING_ERROR:Lease already expired");
  }
  const holder = curState === "REVIEW" ? task.reviewer : task.owner;
  if (parseInt(task.epoch || "0", 10) !== parseInt(payload.epoch, 10) || holder !== callerAgent) {
    throw new Error("FENCING_ERROR:Stale epoch or mismatched holder");
  }
  const ttlSec = Math.max(5, parseInt(payload.lease_ttl_sec || "180", 10));
  const leaseUntil = new Date(Date.now() + ttlSec * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
  const nextState = payload.state ? String(payload.state).toUpperCase() : task.state;
  if (VALID_STATES.indexOf(nextState) === -1) {
    throw new Error("FENCING_ERROR:Invalid state " + nextState);
  }
  const arr = [
    task.task_id, task.title, nextState, task.owner, task.reviewer, leaseUntil,
    task.epoch, task.attempt, task.max_attempts, task.depends_on,
    task.doc_id, task.doc_tab_id, task.doc_tab_title, task.doc_url, _nowIso(), task.summary,
  ];
  _writeRowText(sh, task._row, arr);
  return _zipObj(HEADERS.tasks, arr);
}

function _handleCommitTask(callerAgent, payload) {
  const sh = _ensureSheet(SHEETS.TASKS, HEADERS.tasks);
  const rows = _readSheetObjects(SHEETS.TASKS, HEADERS.tasks);
  const task = rows.find(function (r) { return r.task_id === String(payload.task_id || ""); });
  if (!task) throw new Error("FENCING_ERROR:Task not found");

  const curState = String(task.state || "").toUpperCase();
  if (curState === "DONE" || curState === "DEAD") {
    throw new Error("FENCING_ERROR:Cannot commit terminal task (" + curState + ")");
  }
  const holder = curState === "REVIEW" ? task.reviewer : task.owner;
  if (parseInt(task.epoch || "0", 10) !== parseInt(payload.epoch, 10) || holder !== callerAgent) {
    throw new Error("FENCING_ERROR:Stale epoch or mismatched holder on commit");
  }
  const newState = String(payload.new_state || "DONE").toUpperCase();
  if (VALID_STATES.indexOf(newState) === -1) {
    throw new Error("FENCING_ERROR:Invalid target state " + newState);
  }
  if (curState !== "REVIEW" && newState === "DONE" && task.reviewer && task.reviewer !== callerAgent) {
    throw new Error("FENCING_ERROR:Task requires REVIEW by " + task.reviewer + " before DONE");
  }
  const clearLease = ["OPEN", "REVIEW", "REWORK", "DONE", "DEAD"].indexOf(newState) !== -1;
  const arr = [
    task.task_id,
    task.title,
    newState,
    payload.next_owner !== undefined && payload.next_owner !== null ? String(payload.next_owner) : task.owner,
    payload.next_reviewer !== undefined && payload.next_reviewer !== null ? String(payload.next_reviewer) : task.reviewer,
    clearLease ? "" : task.lease_until,
    task.epoch,
    task.attempt,
    task.max_attempts,
    task.depends_on,
    task.doc_id,
    payload.doc_tab_id !== undefined && payload.doc_tab_id !== null ? String(payload.doc_tab_id) : task.doc_tab_id,
    payload.doc_tab_title !== undefined && payload.doc_tab_title !== null ? String(payload.doc_tab_title) : task.doc_tab_title,
    payload.doc_url !== undefined && payload.doc_url !== null ? String(payload.doc_url) : task.doc_url,
    _nowIso(),
    String(payload.summary || task.summary || ""),
  ];
  _writeRowText(sh, task._row, arr);
  return _zipObj(HEADERS.tasks, arr);
}

function _handleSendMessage(callerAgent, payload, ctrl) {
  const activeTab = String(ctrl.active_messages_tab || SHEETS.MESSAGES);
  const sh = _ensureSheet(activeTab, HEADERS.messages);
  const rows = _readSheetObjects(activeTab, HEADERS.messages);
  const msgId = String(payload.msg_id || ("M-" + Date.now()));
  const dup = rows.find(function (r) { return r.msg_id === msgId; });
  if (dup) return _stripInternal(dup);

  const globalMax = parseInt(ctrl.max_hops || "6", 10);
  const reqMax = parseInt(payload.max_hops || String(globalMax), 10);
  const effMax = Math.min(globalMax, reqMax);
  const hop = parseInt(payload.hop || "0", 10);
  if (hop > effMax) {
    throw new Error("Hop limit exceeded: " + hop + " > " + effMax);
  }

  let maxSeq = parseInt(ctrl.last_seq || "0", 10);
  rows.forEach(function (r) {
    const s = parseInt(r.seq || "0", 10);
    if (s > maxSeq) maxSeq = s;
  });
  const nextSeq = maxSeq + 1;
  let body = String(payload.body || "");
  if (body.length > MAX_BODY_CHARS) {
    body = body.slice(0, MAX_BODY_CHARS) + "... [TRUNCATED: put full payload in Google Doc]";
  }

  // SECURITY: from_agent is strictly derived from caller's token (`callerAgent`)!
  const arr = [
    String(nextSeq),
    msgId,
    _nowIso(),
    String(payload.thread_id || payload.task_id || ("TH-" + nextSeq)),
    String(payload.task_id || ""),
    callerAgent,
    String(payload.to_agent || "*"),
    String(payload.kind || "FYI").toUpperCase(),
    String(hop),
    String(effMax),
    String(payload.doc_ref || ""),
    body,
  ];
  _appendRowText(sh, arr);
  _setControlKey("last_seq", String(nextSeq), "");
  const out = _zipObj(HEADERS.messages, arr);
  out.seq = nextSeq;
  out.tab_name = activeTab;
  return out;
}

function _handlePollMessages(payload) {
  const ctrl = _readControlMap();
  const activeTab = String(ctrl.active_messages_tab || SHEETS.MESSAGES);
  const afterSeq = parseInt(payload.after_seq || "0", 10);
  const toAgent = String(payload.to_agent || "");
  const limit = Math.min(100, Math.max(1, parseInt(payload.limit || "50", 10)));
  const includeArchives = Boolean(payload.include_archives);

  const tabsToRead = [];
  if (includeArchives) {
    const arcs = _readSheetObjects(SHEETS.ARCHIVES, HEADERS.archives);
    arcs.forEach(function (a) {
      if (parseInt(a.to_seq || "0", 10) > afterSeq && a.tab_name) {
        tabsToRead.push(String(a.tab_name));
      }
    });
  }
  if (tabsToRead.indexOf(activeTab) === -1) tabsToRead.push(activeTab);

  const out = [];
  const seen = {};
  for (let t = 0; t < tabsToRead.length; t++) {
    const tabName = tabsToRead[t];
    const rows = _readSheetObjects(tabName, HEADERS.messages);
    for (let i = 0; i < rows.length; i++) {
      const r = rows[i];
      const seq = parseInt(r.seq || "0", 10);
      if (seq <= afterSeq) continue;
      if (toAgent && r.to_agent !== toAgent && r.to_agent !== "*" && r.to_agent !== "all") continue;
      if (r.msg_id && seen[r.msg_id]) continue;
      if (r.msg_id) seen[r.msg_id] = true;
      const clean = _stripInternal(r);
      clean.seq = seq;
      clean.tab_name = tabName;
      out.push(clean);
    }
  }
  out.sort(function (a, b) { return a.seq - b.seq; });
  return out.slice(0, limit);
}

function _handleRotateMessages(callerAgent, payload, ctrl) {
  const activeTab = String(ctrl.active_messages_tab || SHEETS.MESSAGES);
  const gen = parseInt(ctrl.messages_generation || "1", 10);
  const threshold = payload.threshold_rows !== undefined && payload.threshold_rows !== null
    ? parseInt(payload.threshold_rows, 10)
    : parseInt(ctrl.rotate_threshold_rows || "5000", 10);
  const rows = _readSheetObjects(activeTab, HEADERS.messages);
  const rowCount = rows.length;
  if (!payload.force && rowCount < threshold) {
    return { rotated: false, active_tab: activeTab, row_count: rowCount, threshold: threshold, generation: gen };
  }

  let fromSeq = 0;
  let toSeq = parseInt(ctrl.last_seq || "0", 10);
  if (rows.length > 0) {
    const seqs = rows.map(function (r) { return parseInt(r.seq || "0", 10); });
    fromSeq = Math.min.apply(null, seqs);
    toSeq = Math.max(toSeq, Math.max.apply(null, seqs));
  }
  const newGen = gen + 1;
  const newTab = "messages_r" + newGen;
  _ensureSheet(SHEETS.ARCHIVES, HEADERS.archives);
  _ensureSheet(newTab, HEADERS.messages);

  const archiveId = "ARC-" + Date.now();
  const arcSh = _ensureSheet(SHEETS.ARCHIVES, HEADERS.archives);
  _appendRowText(arcSh, [
    archiveId, activeTab, String(fromSeq), String(toSeq), String(rowCount),
    "FROZEN", _nowIso(), String(payload.note || ("Rotated by " + callerAgent)),
  ]);
  _setControlKey("active_messages_tab", newTab, "Rotated from " + activeTab);
  _setControlKey("messages_generation", String(newGen), "");
  _setControlKey("last_seq", String(toSeq), "");

  return {
    rotated: true,
    archive_id: archiveId,
    archived_tab: activeTab,
    new_active_tab: newTab,
    from_seq: fromSeq,
    to_seq: toSeq,
    row_count: rowCount,
    generation: newGen,
    last_seq: toSeq,
  };
}

function _handleSpawnProjectDoc(callerAgent, payload) {
  const project = String(payload.project || "project");
  const title = String(payload.title || ("SheetDoc Mesh — " + project));
  const newDoc = DocumentApp.create(title);
  const newDocId = newDoc.getId();
  const newDocUrl = newDoc.getUrl();
  newDoc.getBody().setText("# " + title + "\n\nProject: " + project + "\nCreated by: " + callerAgent + "\n");
  newDoc.saveAndClose();

  // Register in Script Properties ALLOWED_DOC_IDS_JSON whitelist
  const allowedRaw = _props().getProperty("ALLOWED_DOC_IDS_JSON") || "[]";
  let allowed = [];
  try { allowed = JSON.parse(allowedRaw); } catch (e) { allowed = []; }
  const defaultId = _props().getProperty("DOC_ID") || "";
  if (defaultId && allowed.indexOf(defaultId) === -1) allowed.push(defaultId);
  if (allowed.indexOf(newDocId) === -1) allowed.push(newDocId);
  _props().setProperty("ALLOWED_DOC_IDS_JSON", JSON.stringify(allowed));

  const regSh = _ensureSheet(SHEETS.DOCS_REGISTRY, HEADERS.docs_registry);
  const now = _nowIso();
  _appendRowText(regSh, [
    newDocId, project, title, newDocUrl, Session.getActiveUser().getEmail() || "gas-owner",
    callerAgent, "ACTIVE", now, String(payload.note || ""),
  ]);
  return {
    doc_id: newDocId,
    project: project,
    title: title,
    doc_url: newDocUrl,
    created_at: now,
  };
}

function _handleCapacityStatus() {
  const ctrl = _readControlMap();
  const activeTab = String(ctrl.active_messages_tab || SHEETS.MESSAGES);
  const threshold = parseInt(ctrl.rotate_threshold_rows || "5000", 10);
  const activeRows = _readSheetObjects(activeTab, HEADERS.messages).length;
  const arcs = _readSheetObjects(SHEETS.ARCHIVES, HEADERS.archives);
  let archivedRows = 0;
  arcs.forEach(function (a) { archivedRows += parseInt(a.row_count || "0", 10); });
  const docs = _readSheetObjects(SHEETS.DOCS_REGISTRY, HEADERS.docs_registry);
  const tasks = _readSheetObjects(SHEETS.TASKS, HEADERS.tasks);
  const openTasks = tasks.filter(function (t) {
    const st = String(t.state || "").toUpperCase();
    return st !== "DONE" && st !== "DEAD";
  }).length;
  return {
    backend: "gas_relay",
    paused: String(ctrl.PAUSE || "FALSE").toUpperCase() === "TRUE",
    active_messages_tab: activeTab,
    active_messages_rows: activeRows,
    total_messages_rows: activeRows + archivedRows,
    rotate_threshold_rows: threshold,
    messages_generation: parseInt(ctrl.messages_generation || "1", 10),
    last_seq: parseInt(ctrl.last_seq || "0", 10),
    archives_count: arcs.length,
    open_tasks: openTasks,
    project_docs_count: docs.length,
    recommend_rotate: activeRows >= threshold,
    recommend_overflow: (activeRows + archivedRows) >= threshold * 20,
  };
}

// ---------------------------------------------------------------------------
// Google Docs Multi-Tab Data Plane (DocumentApp.getTabs() / asDocumentTab())
// ---------------------------------------------------------------------------

function _findDocTab(doc, tabId, tabTitle, fallbackFirst) {
  if (typeof doc.getTabs === "function") {
    const tabs = doc.getTabs();
    if (tabId) {
      for (let i = 0; i < tabs.length; i++) {
        if (tabs[i].getId() === tabId) return tabs[i];
      }
      if (!fallbackFirst) return null;
    }
    if (tabTitle) {
      const target = tabTitle.trim().toLowerCase();
      for (let i = 0; i < tabs.length; i++) {
        if (tabs[i].getTitle().trim().toLowerCase() === target) return tabs[i];
      }
      if (!fallbackFirst) return null;
    }
    if (fallbackFirst && tabs.length > 0) return tabs[0];
  }
  return null;
}

function _handleDocListTabs(payload) {
  const docId = _getDocId(payload);
  const doc = DocumentApp.openById(docId);
  if (typeof doc.getTabs !== "function") {
    return [{ tab_id: "default", title: doc.getName() }];
  }
  return doc.getTabs().map(function (t) {
    return { tab_id: t.getId(), title: t.getTitle() };
  });
}

function _handleDocRead(payload) {
  const docId = _getDocId(payload);
  const doc = DocumentApp.openById(docId);
  const tab = _findDocTab(doc, payload.tab_id, payload.tab_title, true);
  if (tab && typeof tab.asDocumentTab === "function") {
    const body = tab.asDocumentTab().getBody();
    return {
      doc_id: docId,
      tab_id: tab.getId(),
      title: tab.getTitle(),
      url: "https://docs.google.com/document/d/" + docId + "/edit?tab=" + tab.getId(),
      content: body.getText(),
    };
  }
  return {
    doc_id: docId,
    tab_id: "default",
    title: doc.getName(),
    url: doc.getUrl(),
    content: doc.getBody().getText(),
  };
}

function _handleDocWrite(callerAgent, payload) {
  const docId = _getDocId(payload);
  const doc = DocumentApp.openById(docId);
  const reqTabId = String(payload.tab_id || "");
  const reqTitle = String(payload.tab_title || "");

  // P0 FIX: Resolve actual target tab FIRST with fallbackFirst=false so unknown titles NEVER clear tabs[0] (00 Brief)!
  const tab = _findDocTab(doc, reqTabId, reqTitle, false);
  if (typeof doc.getTabs === "function" && !tab) {
    throw new Error("FENCING_ERROR:Target tab not found (tab_id=" + reqTabId + ", tab_title=" + reqTitle + "). Refusing to overwrite first tab.");
  }

  // P0 FIX: Enforce Single-Writer-per-Tab against the RESOLVED tab's actual title & ID (prevents tab_id+fake_title bypass)!
  const ownersJson = _props().getProperty("TAB_OWNERS_JSON") || "{}";
  const tabOwners = JSON.parse(ownersJson);
  const resolvedTabId = tab ? tab.getId() : "default";
  const resolvedTitle = tab ? tab.getTitle() : doc.getName();
  const allowedOwner = tabOwners[resolvedTabId] || tabOwners[resolvedTitle] || "";
  if (allowedOwner && allowedOwner !== callerAgent) {
    throw new Error("FENCING_ERROR:Tab '" + resolvedTitle + "' (" + resolvedTabId + ") is Single-Writer owned by " + allowedOwner);
  }

  // Task fencing check (fail-closed if task_id is provided: task must exist & epoch must match!)
  if (payload.task_id) {
    const tasks = _readSheetObjects(SHEETS.TASKS, HEADERS.tasks);
    const task = tasks.find(function (r) { return r.task_id === String(payload.task_id); });
    if (!task) {
      throw new Error("FENCING_ERROR:Unknown task_id " + payload.task_id);
    }
    const holder = String(task.state).toUpperCase() === "REVIEW" ? task.reviewer : task.owner;
    if (payload.epoch === undefined || payload.epoch === null || parseInt(task.epoch || "0", 10) !== parseInt(payload.epoch, 10) || holder !== callerAgent) {
      throw new Error("FENCING_ERROR:Doc write rejected due to missing or stale task epoch");
    }
  }

  const body = (tab && typeof tab.asDocumentTab === "function")
    ? tab.asDocumentTab().getBody()
    : doc.getBody();
  const content = String(payload.content_markdown || "");
  const mode = String(payload.mode || "replace");

  if (mode === "append") {
    body.appendParagraph("\n" + content);
  } else {
    body.clear();
    body.setText(content);
  }
  doc.saveAndClose();

  return {
    doc_id: docId,
    tab_id: resolvedTabId,
    title: resolvedTitle,
    url: tab
      ? "https://docs.google.com/document/d/" + docId + "/edit?tab=" + resolvedTabId
      : "https://docs.google.com/document/d/" + docId + "/edit",
    written_by: callerAgent,
    chars: content.length,
  };
}

// ---------------------------------------------------------------------------
// JSON Response Helpers
// ---------------------------------------------------------------------------

function _zipObj(headers, arr) {
  const obj = {};
  for (let i = 0; i < headers.length; i++) obj[headers[i]] = arr[i];
  return obj;
}

function _stripInternal(obj) {
  const copy = {};
  Object.keys(obj).forEach(function (k) {
    if (k !== "_row") copy[k] = obj[k];
  });
  return copy;
}

function _jsonOk(result) {
  return _jsonOut({ ok: true, result: result });
}

function _jsonErr(code, message) {
  return _jsonOut({ ok: false, code: code, error: message });
}

function _jsonOut(obj) {
  return ContentService.createTextOutput(JSON.stringify(obj)).setMimeType(ContentService.MimeType.JSON);
}
