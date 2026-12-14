"""Native Google Workspace CLI transport using Antigravity's official `gsheets` & `gdocs` CLIs.

Features:
- All Sheet writes use `gsheets mutate batch --value-input RAW` (immune to formula injection & comma bugs).
- Uses advisory `fcntl.flock` mutex + fresh remote reads + `(owner, epoch)` CAS verification so
  multiple local sidecars running concurrently on the same live Google Sheet never race or clobber.
- Multi-tab Google Doc read/write via `gdocs` (`list-tabs`, `create-tab`, `import-md --update --tab`, `read --tab`, `get-url`).
"""

from __future__ import annotations

from contextlib import contextmanager
import fcntl
import json
import os
import re
import shutil
import subprocess
import tempfile
from typing import Any, Dict, Iterator, List, Optional

from ..protocol import (
    AGENTS_HEADERS,
    AGENTS_SHEET,
    ARCHIVES_HEADERS,
    ARCHIVES_SHEET,
    CONTROL_HEADERS,
    CONTROL_SHEET,
    DEFAULT_CONTROL_ROWS,
    DEFAULT_MAX_HOPS,
    DEFAULT_ROTATE_THRESHOLD_ROWS,
    DOCS_REGISTRY_HEADERS,
    DOCS_REGISTRY_SHEET,
    MESSAGES_HEADERS,
    MESSAGES_SHEET,
    TASK_STATES,
    TASKS_HEADERS,
    TASKS_SHEET,
    format_ts_iso,
    generate_ulid,
    is_task_claimable,
    sanitize_sheet_cell,
    truncate_body,
    utc_now_iso,
    utc_now_ts,
)
from .base import (
    ClaimConflictError,
    FencingError,
    MeshPausedError,
    MeshTransport,
    TransportError,
)


def _run_cli(cmd: List[str], timeout: int = 90, google_account: str = "") -> str:
    env = None
    if google_account:
        env = dict(os.environ)
        env["AGY_ACCOUNT"] = google_account
    try:
        res = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env,
        )
    except FileNotFoundError as e:
        raise TransportError(f"CLI binary not found: {cmd[0]}") from e
    except subprocess.TimeoutExpired as e:
        raise TransportError(f"CLI timed out ({timeout}s): {' '.join(cmd[:4])}") from e

    if res.returncode != 0:
        detail = (res.stderr or res.stdout).strip()
        raise TransportError(f"Command failed ({res.returncode}): {' '.join(cmd[:4])}\n{detail[:1000]}")
    return res.stdout


def _extract_values_2d(raw_json: str) -> List[List[str]]:
    text = raw_json.strip()
    if not text:
        return []
    try:
        data = json.loads(text)
    except json.JSONDecodeError as e:
        # Fail-closed: never silently return [] (which could mask PAUSE=TRUE!)
        raise TransportError(f"Malformed JSON from gsheets CLI: {text[:200]}") from e
    if isinstance(data, list):
        return [[str(c) for c in row] if isinstance(row, list) else [str(row)] for row in data]
    if isinstance(data, dict):
        vals = data.get("values") or data.get("rows") or data.get("data") or []
        if isinstance(vals, list):
            return [[str(c) for c in row] if isinstance(row, list) else [str(row)] for row in vals]
    return []


def _rows_to_dicts(rows: List[List[str]], headers: List[str]) -> List[Dict[str, Any]]:
    if not rows:
        return []
    # Skip header row if it matches first column header
    start = 1 if rows[0] and rows[0][0].strip() == headers[0] else 0
    out: List[Dict[str, Any]] = []
    for idx, r in enumerate(rows[start:], start=start + 1):
        if not any(str(c).strip() for c in r):
            continue
        padded = list(r) + [""] * max(0, len(headers) - len(r))
        rec: Dict[str, Any] = {headers[i]: padded[i] for i in range(len(headers))}
        rec["_row_num"] = idx
        out.append(rec)
    return out


class GoogleCliTransport(MeshTransport):
    def __init__(
        self,
        sheet_id: str,
        doc_id: str = "",
        sheet_url: str = "",
        doc_url: str = "",
        lock_file: Optional[str] = None,
        google_account: str = "",
        allowed_doc_ids: Optional[List[str]] = None,
    ) -> None:
        self.sheet_id = (sheet_id or "").strip()
        self.doc_id = (doc_id or "").strip()
        self.google_account = (google_account or "").strip()
        self.allowed_doc_ids = set(d.strip() for d in (allowed_doc_ids or []) if d and d.strip())
        if self.doc_id:
            self.allowed_doc_ids.add(self.doc_id)
        self.sheet_url = sheet_url or (
            f"https://docs.google.com/spreadsheets/d/{self.sheet_id}/edit" if self.sheet_id else ""
        )
        self.doc_url = doc_url or (
            f"https://docs.google.com/document/d/{self.doc_id}/edit" if self.doc_id else ""
        )
        acct_slug = re.sub(r"[^a-zA-Z0-9_-]", "_", self.google_account) if self.google_account else "default"
        self.lock_file = lock_file or os.path.join(
            tempfile.gettempdir(), f"sheetdoc_mesh_{acct_slug}_{self.sheet_id or 'default'}.lock"
        )

    def _cli(self, cmd: List[str], timeout: int = 90) -> str:
        return _run_cli(cmd, timeout=timeout, google_account=self.google_account)

    @contextmanager
    def _mutex(self) -> Iterator[None]:
        os.makedirs(os.path.dirname(self.lock_file), exist_ok=True)
        with open(self.lock_file, "a+", encoding="utf-8") as fh:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    def _read_sheet(self, tab_name: str, col_end: str = "P") -> List[List[str]]:
        if not self.sheet_id:
            raise TransportError("sheet_id is not configured for google_cli transport.")
        # Open-ended column range avoids a fixed 2000-row ceiling
        out = self._cli(
            [
                "gsheets",
                "readonly",
                "read",
                self.sheet_id,
                f"{tab_name}!A:{col_end}",
                "--json",
            ]
        )
        return _extract_values_2d(out)

    def _batch_raw(self, ops: List[Dict[str, Any]]) -> str:
        if not self.sheet_id:
            raise TransportError("sheet_id is not configured for google_cli transport.")
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as tf:
            json.dump(ops, tf, ensure_ascii=False)
            tmp_path = tf.name
        try:
            return self._cli(
                [
                    "gsheets",
                    "mutate",
                    "batch",
                    self.sheet_id,
                    "-f",
                    tmp_path,
                    "--value-input",
                    "RAW",
                ]
            )
        finally:
            try:
                os.remove(tmp_path)
            except OSError:
                pass

    def _list_sheet_titles(self) -> Dict[str, int]:
        raw = self._cli(["gsheets", "readonly", "list-sheets", self.sheet_id, "--json"])
        data = json.loads(raw) if raw.strip() else []
        items = data if isinstance(data, list) else data.get("sheets", [])
        out: Dict[str, int] = {}
        for item in items:
            props = item.get("properties", item)
            title = str(props.get("title", ""))
            sid = props.get("sheetId", props.get("id"))
            if title and sid is not None:
                out[title] = int(sid)
        return out

    def _ensure_sheet_tab(self, tab_name: str, headers: List[str]) -> int:
        existing = self._list_sheet_titles()
        if tab_name in existing:
            return existing[tab_name]
        self._cli(["gsheets", "mutate", "add-sheet", self.sheet_id, "--title", tab_name])
        refreshed = self._list_sheet_titles()
        sid = refreshed.get(tab_name, 0)
        self._batch_raw(
            [{"op": "write", "range": f"{tab_name}!A1", "data": [headers], "value_input": "RAW"}]
        )
        try:
            self._cli(["gsheets", "mutate", "freeze", self.sheet_id, "--sheet-id", str(sid), "--rows", "1"])
            self._cli(
                [
                    "gsheets",
                    "mutate",
                    "format",
                    self.sheet_id,
                    "--sheet-id",
                    str(sid),
                    "--start-row",
                    "0",
                    "--end-row",
                    "1",
                    "--start-col",
                    "0",
                    "--end-col",
                    str(len(headers)),
                    "--bold",
                    "--bg-color",
                    "#1A73E8",
                    "--fg-color",
                    "#FFFFFF",
                    "--wrap",
                ]
            )
        except Exception:
            pass
        return sid

    def _set_control_keys_unlocked(self, updates: Dict[str, str], note: str = "") -> None:
        now = utc_now_iso()
        rows = _rows_to_dicts(self._read_sheet(CONTROL_SHEET, "D"), CONTROL_HEADERS)
        by_key = {str(r.get("key", "")): r for r in rows}
        ops: List[Dict[str, Any]] = []
        appends: List[List[str]] = []
        for key, val in updates.items():
            existing = by_key.get(key)
            row_vals = [
                sanitize_sheet_cell(key),
                sanitize_sheet_cell(val),
                now,
                sanitize_sheet_cell(note or (existing.get("note", "") if existing else "")),
            ]
            if existing:
                rn = int(existing["_row_num"])
                ops.append(
                    {"op": "write", "range": f"{CONTROL_SHEET}!A{rn}:D{rn}", "data": [row_vals], "value_input": "RAW"}
                )
            else:
                appends.append(row_vals)
        if appends:
            ops.append({"op": "append", "range": f"{CONTROL_SHEET}!A1", "data": appends, "value_input": "RAW"})
        if ops:
            self._batch_raw(ops)

    def _assert_not_paused(self) -> Dict[str, str]:
        ctrl = self.get_control()
        if str(ctrl.get("PAUSE", "FALSE")).strip().upper() == "TRUE":
            raise MeshPausedError("Mesh is globally PAUSED via Google Sheet control.PAUSE=TRUE")
        return ctrl

    @classmethod
    def bootstrap_workspace(
        cls,
        sheet_title: str = "SheetDoc Mesh — Control Plane (IM Queue & Tasks)",
        doc_title: str = "SheetDoc Mesh — Tri-Agent Long-Form Workspace",
        tabs: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Create and initialize a real Google Sheet (4 tabs, styled) + multi-tab Google Doc."""
        tab_names = tabs or [
            "00 Brief",
            "01 Gemini Neon (Architect)",
            "02 Claude Fable 5.2 (Spec & Build)",
            "03 GPT-6.3 Astra (Systems & Audit)",
            "04 Final Consensus",
        ]

        # 1. Create Google Doc & its multi-tabs
        doc_out = _run_cli(["gdocs", "mutate", "create", "--title", doc_title, "--json"])
        doc_id = ""
        doc_url = ""
        try:
            dj = json.loads(doc_out)
            doc_id = dj.get("documentId") or dj.get("id") or ""
            doc_url = dj.get("url") or dj.get("link") or ""
        except json.JSONDecodeError:
            m = re.search(r"/document/d/([a-zA-Z0-9_-]+)", doc_out)
            if m:
                doc_id = m.group(1)
        if not doc_id:
            m = re.search(r"/document/d/([a-zA-Z0-9_-]+)", doc_out)
            if m:
                doc_id = m.group(1)
        if not doc_id:
            raise TransportError(f"Could not parse documentId from `gdocs mutate create`: {doc_out}")
        if not doc_url:
            doc_url = f"https://docs.google.com/document/d/{doc_id}/edit"

        # Rename initial default tab to tab_names[0], then create remaining tabs
        existing_tabs_raw = _run_cli(["gdocs", "readonly", "list-tabs", doc_id, "--json"])
        existing_tabs = cls._parse_tabs_json(existing_tabs_raw)
        created_tabs: List[Dict[str, str]] = []
        if existing_tabs and tab_names:
            first_tab_id = existing_tabs[0]["tab_id"]
            _run_cli(["gdocs", "mutate", "rename-tab", doc_id, first_tab_id, tab_names[0]])
            created_tabs.append({"tab_id": first_tab_id, "title": tab_names[0]})
            for idx, tname in enumerate(tab_names[1:], start=1):
                _run_cli(["gdocs", "mutate", "create-tab", doc_id, "--title", tname, "--index", str(idx)])
        # Refresh tab IDs cleanly
        refreshed_tabs = cls._parse_tabs_json(
            _run_cli(["gdocs", "readonly", "list-tabs", doc_id, "--json"])
        )

        # 2. Create Google Sheet with 4 tabs
        sh_out = _run_cli(["gsheets", "mutate", "create", "--title", sheet_title, "--json"])
        sheet_id = ""
        sheet_url = ""
        try:
            sj = json.loads(sh_out)
            sheet_id = sj.get("spreadsheetId") or sj.get("id") or ""
            sheet_url = sj.get("spreadsheetUrl") or sj.get("url") or ""
        except json.JSONDecodeError:
            pass
        if not sheet_id:
            m = re.search(r"/spreadsheets/d/([a-zA-Z0-9_-]+)", sh_out)
            if m:
                sheet_id = m.group(1)
            else:
                m2 = re.search(r"ID:\s*([a-zA-Z0-9_-]+)", sh_out)
                if m2:
                    sheet_id = m2.group(1)
        if not sheet_id:
            raise TransportError(f"Could not parse spreadsheetId from `gsheets mutate create`: {sh_out}")
        if not sheet_url:
            sheet_url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/edit"

        # Inspect initial sheet ID and rename it to `messages`, add `tasks`, `agents`, `control`
        sheets_info_raw = _run_cli(["gsheets", "readonly", "list-sheets", sheet_id, "--json"])
        first_sid = 0
        try:
            si = json.loads(sheets_info_raw)
            if isinstance(si, list) and si:
                first_sid = int(si[0].get("sheetId", si[0].get("id", 0)))
            elif isinstance(si, dict) and si.get("sheets"):
                s0 = si["sheets"][0]
                first_sid = int(s0.get("properties", s0).get("sheetId", 0))
        except Exception:
            first_sid = 0

        _run_cli(["gsheets", "mutate", "rename-sheet", sheet_id, "--sheet-id", str(first_sid), "--title", MESSAGES_SHEET])
        for tab in (TASKS_SHEET, AGENTS_SHEET, CONTROL_SHEET):
            _run_cli(["gsheets", "mutate", "add-sheet", sheet_id, "--title", tab])

        # Write headers & default control rows using RAW batch
        transport = cls(sheet_id=sheet_id, doc_id=doc_id, sheet_url=sheet_url, doc_url=doc_url)
        now = utc_now_iso()
        ctrl_rows = [CONTROL_HEADERS]
        for key, val, _, note in DEFAULT_CONTROL_ROWS:
            if key == "workspace_doc_id":
                val = doc_id
            elif key == "workspace_doc_url":
                val = doc_url
            ctrl_rows.append([key, val, now, note])

        transport._batch_raw(
            [
                {"op": "write", "range": f"{MESSAGES_SHEET}!A1", "data": [MESSAGES_HEADERS], "value_input": "RAW"},
                {"op": "write", "range": f"{TASKS_SHEET}!A1", "data": [TASKS_HEADERS], "value_input": "RAW"},
                {"op": "write", "range": f"{AGENTS_SHEET}!A1", "data": [AGENTS_HEADERS], "value_input": "RAW"},
                {"op": "write", "range": f"{CONTROL_SHEET}!A1", "data": ctrl_rows, "value_input": "RAW"},
            ]
        )

        # Light visual polish: freeze row 1 & bold dark header on all 4 sheets
        try:
            sheets_after = json.loads(
                _run_cli(["gsheets", "readonly", "list-sheets", sheet_id, "--json"])
            )
            items = sheets_after if isinstance(sheets_after, list) else sheets_after.get("sheets", [])
            col_counts = {
                MESSAGES_SHEET: len(MESSAGES_HEADERS),
                TASKS_SHEET: len(TASKS_HEADERS),
                AGENTS_SHEET: len(AGENTS_HEADERS),
                CONTROL_SHEET: len(CONTROL_HEADERS),
            }
            for item in items:
                props = item.get("properties", item)
                title = props.get("title", "")
                sid = props.get("sheetId", props.get("id"))
                if sid is None or title not in col_counts:
                    continue
                _run_cli(["gsheets", "mutate", "freeze", sheet_id, "--sheet-id", str(sid), "--rows", "1"])
                _run_cli(
                    [
                        "gsheets",
                        "mutate",
                        "format",
                        sheet_id,
                        "--sheet-id",
                        str(sid),
                        "--start-row",
                        "0",
                        "--end-row",
                        "1",
                        "--start-col",
                        "0",
                        "--end-col",
                        str(col_counts[title]),
                        "--bold",
                        "--bg-color",
                        "#1A73E8",
                        "--fg-color",
                        "#FFFFFF",
                        "--wrap",
                    ]
                )
        except Exception:
            pass  # Formatting polish is best-effort

        return {
            "sheet_id": sheet_id,
            "sheet_url": sheet_url,
            "doc_id": doc_id,
            "doc_url": doc_url,
            "tabs": refreshed_tabs,
        }

    @staticmethod
    def _parse_tabs_json(raw: str) -> List[Dict[str, str]]:
        tabs: List[Dict[str, str]] = []
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return tabs

        def _walk(items: Any) -> None:
            if not isinstance(items, list):
                return
            for item in items:
                if not isinstance(item, dict):
                    continue
                props = item.get("tabProperties", item)
                tid = props.get("tabId") or props.get("tab_id") or props.get("id") or ""
                title = props.get("title") or ""
                if tid:
                    tabs.append({"tab_id": str(tid), "title": str(title)})
                _walk(item.get("childTabs") or item.get("children") or [])

        if isinstance(data, list):
            _walk(data)
        elif isinstance(data, dict):
            _walk(data.get("tabs") or [])
        return tabs

    def doctor(self) -> Dict[str, Any]:
        has_gsheets = bool(shutil.which("gsheets"))
        has_gdocs = bool(shutil.which("gdocs"))
        ctrl = self.get_control() if (has_gsheets and self.sheet_id) else {}
        tabs = self.doc_list_tabs() if (has_gdocs and self.doc_id) else []
        return {
            "backend": "google_cli",
            "gsheets_installed": has_gsheets,
            "gdocs_installed": has_gdocs,
            "sheet_id": self.sheet_id,
            "sheet_url": self.sheet_url,
            "doc_id": self.doc_id,
            "doc_url": self.doc_url,
            "doc_tabs": len(tabs),
            "paused": str(ctrl.get("PAUSE", "FALSE")).upper() == "TRUE",
            "ok": has_gsheets and has_gdocs and bool(self.sheet_id),
        }

    def get_control(self) -> Dict[str, str]:
        rows = _rows_to_dicts(self._read_sheet(CONTROL_SHEET, "D"), CONTROL_HEADERS)
        return {str(r["key"]): str(r["value"]) for r in rows if r.get("key")}

    def set_pause(self, paused: bool, note: str = "") -> Dict[str, Any]:
        val = "TRUE" if paused else "FALSE"
        now = utc_now_iso()
        with self._mutex():
            rows = _rows_to_dicts(self._read_sheet(CONTROL_SHEET, "D"), CONTROL_HEADERS)
            target_row = None
            for r in rows:
                if r.get("key") == "PAUSE":
                    target_row = int(r["_row_num"])
                    break
            row_vals = ["PAUSE", val, now, sanitize_sheet_cell(note or "Updated via mesh CLI")]
            if target_row:
                self._batch_raw(
                    [{"op": "write", "range": f"{CONTROL_SHEET}!A{target_row}:D{target_row}", "data": [row_vals], "value_input": "RAW"}]
                )
            else:
                self._batch_raw(
                    [{"op": "append", "range": f"{CONTROL_SHEET}!A1", "data": [row_vals], "value_input": "RAW"}]
                )
        return {"PAUSE": val, "updated_at": now}

    def _register_agent_unlocked(
        self,
        agent_id: str,
        display_name: str,
        model: str,
        host_machine: str,
        capabilities: str = "read,write,review",
    ) -> Dict[str, Any]:
        now = utc_now_iso()
        rows = _rows_to_dicts(self._read_sheet(AGENTS_SHEET, "I"), AGENTS_HEADERS)
        existing = next((r for r in rows if r.get("agent_id") == agent_id), None)
        cursor_seq = existing.get("cursor_seq", "0") if existing else "0"
        active_task = existing.get("active_task", "") if existing else ""
        row_vals = [
            sanitize_sheet_cell(agent_id),
            sanitize_sheet_cell(display_name),
            sanitize_sheet_cell(model),
            sanitize_sheet_cell(host_machine),
            sanitize_sheet_cell(capabilities),
            "ONLINE",
            now,
            str(cursor_seq or 0),
            sanitize_sheet_cell(active_task),
        ]
        if existing:
            rn = int(existing["_row_num"])
            self._batch_raw(
                [{"op": "write", "range": f"{AGENTS_SHEET}!A{rn}:I{rn}", "data": [row_vals], "value_input": "RAW"}]
            )
        else:
            self._batch_raw(
                [{"op": "append", "range": f"{AGENTS_SHEET}!A1", "data": [row_vals], "value_input": "RAW"}]
            )
        return dict(zip(AGENTS_HEADERS, row_vals))

    def register_agent(
        self,
        agent_id: str,
        display_name: str,
        model: str,
        host_machine: str,
        capabilities: str = "read,write,review",
    ) -> Dict[str, Any]:
        with self._mutex():
            return self._register_agent_unlocked(agent_id, display_name, model, host_machine, capabilities)

    def heartbeat(
        self,
        agent_id: str,
        status: str = "ONLINE",
        cursor_seq: Optional[int] = None,
        active_task: str = "",
    ) -> Dict[str, Any]:
        now = utc_now_iso()
        with self._mutex():
            rows = _rows_to_dicts(self._read_sheet(AGENTS_SHEET, "I"), AGENTS_HEADERS)
            existing = next((r for r in rows if r.get("agent_id") == agent_id), None)
            if not existing:
                # Avoid re-entrant flock self-deadlock by using unlocked helper!
                return self._register_agent_unlocked(agent_id, agent_id, "unknown", "local")
            rn = int(existing["_row_num"])
            new_cursor = str(cursor_seq) if cursor_seq is not None else str(existing.get("cursor_seq", "0"))
            row_vals = [
                sanitize_sheet_cell(existing["agent_id"]),
                sanitize_sheet_cell(existing["display_name"]),
                sanitize_sheet_cell(existing["model"]),
                sanitize_sheet_cell(existing["host_machine"]),
                sanitize_sheet_cell(existing["capabilities"]),
                sanitize_sheet_cell(status),
                now,
                new_cursor,
                sanitize_sheet_cell(active_task),
            ]
            self._batch_raw(
                [{"op": "write", "range": f"{AGENTS_SHEET}!A{rn}:I{rn}", "data": [row_vals], "value_input": "RAW"}]
            )
            return dict(zip(AGENTS_HEADERS, row_vals))

    def list_agents(self) -> List[Dict[str, Any]]:
        rows = _rows_to_dicts(self._read_sheet(AGENTS_SHEET, "I"), AGENTS_HEADERS)
        for r in rows:
            r.pop("_row_num", None)
        return rows

    def create_task(
        self,
        title: str,
        task_id: Optional[str] = None,
        owner: str = "",
        reviewer: str = "",
        depends_on: str = "",
        doc_id: str = "",
        doc_tab_id: str = "",
        doc_tab_title: str = "",
        doc_url: str = "",
        summary: str = "",
        max_attempts: int = 3,
    ) -> Dict[str, Any]:
        tid = task_id or generate_ulid("T-")
        now = utc_now_iso()
        target_doc = doc_id or self.doc_id
        target_url = doc_url or self.doc_url
        with self._mutex():
            self._assert_not_paused()
            existing_rows = _rows_to_dicts(self._read_sheet(TASKS_SHEET, "P"), TASKS_HEADERS)
            dup = next((r for r in existing_rows if r.get("task_id") == tid), None)
            if dup:
                dup.pop("_row_num", None)
                return dup
            row_vals = [
                sanitize_sheet_cell(tid),
                sanitize_sheet_cell(title),
                "OPEN",
                sanitize_sheet_cell(owner),
                sanitize_sheet_cell(reviewer),
                "",
                "0",
                "0",
                str(max_attempts),
                sanitize_sheet_cell(depends_on),
                sanitize_sheet_cell(target_doc),
                sanitize_sheet_cell(doc_tab_id),
                sanitize_sheet_cell(doc_tab_title),
                sanitize_sheet_cell(target_url),
                now,
                sanitize_sheet_cell(summary),
            ]
            self._batch_raw(
                [{"op": "append", "range": f"{TASKS_SHEET}!A1", "data": [row_vals], "value_input": "RAW"}]
            )
        return dict(zip(TASKS_HEADERS, row_vals))

    def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        rows = _rows_to_dicts(self._read_sheet(TASKS_SHEET, "P"), TASKS_HEADERS)
        out = []
        for r in rows:
            r.pop("_row_num", None)
            if state and str(r.get("state", "")).upper() != state.upper():
                continue
            out.append(r)
        return out

    def claim_task(
        self,
        task_id: str,
        agent_id: str,
        lease_ttl_sec: int = 180,
    ) -> Dict[str, Any]:
        with self._mutex():
            self._assert_not_paused()
            rows = _rows_to_dicts(self._read_sheet(TASKS_SHEET, "P"), TASKS_HEADERS)
            by_id = {r["task_id"]: r for r in rows}
            task = by_id.get(task_id)
            if not task:
                raise ClaimConflictError(f"Task not found: {task_id}")

            dep_str = str(task.get("depends_on", "")).strip()
            if dep_str:
                for dep_id in [d.strip() for d in dep_str.split(",") if d.strip()]:
                    dep_task = by_id.get(dep_id)
                    if not dep_task or str(dep_task.get("state", "")).upper() != "DONE":
                        raise ClaimConflictError(f"Dependency {dep_id} is not DONE yet")

            now_ts = utc_now_ts()
            ok, reason = is_task_claimable(task, agent_id, now_ts=now_ts)
            if not ok:
                raise ClaimConflictError(f"Cannot claim {task_id}: {reason}")

            rn = int(task["_row_num"])
            cur_epoch = int(task.get("epoch") or 0)
            cur_attempt = int(task.get("attempt") or 0)
            is_review = str(task.get("state", "")).upper() == "REVIEW"
            new_epoch = cur_epoch + 1
            new_attempt = cur_attempt + (0 if is_review else 1)
            new_state = "REVIEW" if is_review else "CLAIMED"
            new_owner = task["owner"] if is_review else agent_id
            new_reviewer = agent_id if is_review else task["reviewer"]
            if not is_review and new_reviewer == new_owner:
                new_reviewer = ""
            lease_until = format_ts_iso(now_ts + max(1, int(lease_ttl_sec)))
            now_iso = format_ts_iso(now_ts)

            updated_row = [
                sanitize_sheet_cell(task["task_id"]),
                sanitize_sheet_cell(task["title"]),
                new_state,
                sanitize_sheet_cell(new_owner),
                sanitize_sheet_cell(new_reviewer),
                lease_until,
                str(new_epoch),
                str(new_attempt),
                str(task.get("max_attempts") or 3),
                sanitize_sheet_cell(task.get("depends_on", "")),
                sanitize_sheet_cell(task.get("doc_id", "")),
                sanitize_sheet_cell(task.get("doc_tab_id", "")),
                sanitize_sheet_cell(task.get("doc_tab_title", "")),
                sanitize_sheet_cell(task.get("doc_url", "")),
                now_iso,
                sanitize_sheet_cell(task.get("summary", "")),
            ]
            self._batch_raw(
                [{"op": "write", "range": f"{TASKS_SHEET}!A{rn}:P{rn}", "data": [updated_row], "value_input": "RAW"}]
            )
            res = dict(zip(TASKS_HEADERS, updated_row))
            res["epoch"] = new_epoch
            res["attempt"] = new_attempt
            res["claim_reason"] = reason
            return res

    def renew_lease(
        self,
        task_id: str,
        agent_id: str,
        epoch: int,
        lease_ttl_sec: int = 180,
        state: Optional[str] = None,
    ) -> Dict[str, Any]:
        with self._mutex():
            self._assert_not_paused()
            rows = _rows_to_dicts(self._read_sheet(TASKS_SHEET, "P"), TASKS_HEADERS)
            task = next((r for r in rows if r.get("task_id") == task_id), None)
            if not task:
                raise FencingError(f"Task not found: {task_id}")
            if str(task.get("state", "")).upper() in ("DONE", "DEAD"):
                raise FencingError(f"Cannot renew terminal task {task_id} ({task.get('state')})")
            holder = task["reviewer"] if task["state"] == "REVIEW" else task["owner"]
            if int(task.get("epoch") or 0) != int(epoch) or holder != agent_id:
                raise FencingError(
                    f"Fencing token rejected for {task_id}: expected holder={holder} epoch={task.get('epoch')}, got {agent_id}/{epoch}"
                )
            rn = int(task["_row_num"])
            now_ts = utc_now_ts()
            lease_until = format_ts_iso(now_ts + max(1, int(lease_ttl_sec)))
            next_state = state.upper() if state else task["state"]
            if next_state not in TASK_STATES:
                raise TransportError(f"Invalid task state: {next_state}")
            updated_row = [
                sanitize_sheet_cell(task["task_id"]),
                sanitize_sheet_cell(task["title"]),
                next_state,
                sanitize_sheet_cell(task["owner"]),
                sanitize_sheet_cell(task["reviewer"]),
                lease_until,
                str(epoch),
                str(task.get("attempt") or 0),
                str(task.get("max_attempts") or 3),
                sanitize_sheet_cell(task.get("depends_on", "")),
                sanitize_sheet_cell(task.get("doc_id", "")),
                sanitize_sheet_cell(task.get("doc_tab_id", "")),
                sanitize_sheet_cell(task.get("doc_tab_title", "")),
                sanitize_sheet_cell(task.get("doc_url", "")),
                format_ts_iso(now_ts),
                sanitize_sheet_cell(task.get("summary", "")),
            ]
            self._batch_raw(
                [{"op": "write", "range": f"{TASKS_SHEET}!A{rn}:P{rn}", "data": [updated_row], "value_input": "RAW"}]
            )
            res = dict(zip(TASKS_HEADERS, updated_row))
            res["epoch"] = int(epoch)
            return res

    def commit_task(
        self,
        task_id: str,
        agent_id: str,
        epoch: int,
        new_state: str,
        summary: str = "",
        doc_tab_id: Optional[str] = None,
        doc_tab_title: Optional[str] = None,
        doc_url: Optional[str] = None,
        next_owner: Optional[str] = None,
        next_reviewer: Optional[str] = None,
    ) -> Dict[str, Any]:
        target_state = new_state.upper()
        if target_state not in TASK_STATES:
            raise TransportError(f"Invalid task state: {target_state}")
        with self._mutex():
            self._assert_not_paused()
            rows = _rows_to_dicts(self._read_sheet(TASKS_SHEET, "P"), TASKS_HEADERS)
            task = next((r for r in rows if r.get("task_id") == task_id), None)
            if not task:
                raise FencingError(f"Task not found: {task_id}")
            if str(task.get("state", "")).upper() in ("DONE", "DEAD"):
                raise FencingError(f"Cannot commit terminal task {task_id} ({task.get('state')})")
            holder = task["reviewer"] if task["state"] == "REVIEW" else task["owner"]
            if int(task.get("epoch") or 0) != int(epoch) or holder != agent_id:
                raise FencingError(
                    f"Fencing token rejected on commit for {task_id}: expected holder={holder} epoch={task.get('epoch')}, got {agent_id}/{epoch}"
                )
            rn = int(task["_row_num"])
            now_iso = utc_now_iso()
            owner_val = task["owner"] if next_owner is None else next_owner
            reviewer_val = task["reviewer"] if next_reviewer is None else next_reviewer
            tab_id_val = task["doc_tab_id"] if doc_tab_id is None else doc_tab_id
            tab_title_val = task["doc_tab_title"] if doc_tab_title is None else doc_tab_title
            url_val = task["doc_url"] if doc_url is None else doc_url
            lease_val = "" if target_state in ("OPEN", "REVIEW", "REWORK", "DONE", "DEAD") else task["lease_until"]

            updated_row = [
                sanitize_sheet_cell(task["task_id"]),
                sanitize_sheet_cell(task["title"]),
                target_state,
                sanitize_sheet_cell(owner_val),
                sanitize_sheet_cell(reviewer_val),
                lease_val,
                str(epoch),
                str(task.get("attempt") or 0),
                str(task.get("max_attempts") or 3),
                sanitize_sheet_cell(task.get("depends_on", "")),
                sanitize_sheet_cell(task.get("doc_id", "")),
                sanitize_sheet_cell(tab_id_val),
                sanitize_sheet_cell(tab_title_val),
                sanitize_sheet_cell(url_val),
                now_iso,
                sanitize_sheet_cell(summary or task.get("summary", "")),
            ]
            self._batch_raw(
                [{"op": "write", "range": f"{TASKS_SHEET}!A{rn}:P{rn}", "data": [updated_row], "value_input": "RAW"}]
            )
            res = dict(zip(TASKS_HEADERS, updated_row))
            res["epoch"] = int(epoch)
            return res

    def send_message(
        self,
        from_agent: str,
        to_agent: str,
        kind: str,
        body: str,
        thread_id: str = "",
        task_id: str = "",
        hop: int = 0,
        max_hops: int = DEFAULT_MAX_HOPS,
        doc_ref: str = "",
        msg_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        mid = msg_id or generate_ulid("M-")
        with self._mutex():
            ctrl = self._assert_not_paused()
            try:
                global_max = int(ctrl.get("max_hops", DEFAULT_MAX_HOPS))
            except ValueError:
                global_max = DEFAULT_MAX_HOPS
            eff_max = min(int(max_hops), global_max)
            if int(hop) > eff_max:
                raise TransportError(f"Hop limit exceeded: hop={hop} > max_hops={eff_max}")

            active_tab = ctrl.get("active_messages_tab", MESSAGES_SHEET) or MESSAGES_SHEET
            rows = _rows_to_dicts(self._read_sheet(active_tab, "L"), MESSAGES_HEADERS)
            for existing in rows:
                if existing.get("msg_id") == mid:
                    existing.pop("_row_num", None)
                    return existing
            max_seq = int(ctrl.get("last_seq", "0") or 0)
            for r in rows:
                try:
                    max_seq = max(max_seq, int(r.get("seq") or 0))
                except ValueError:
                    pass
            next_seq = max_seq + 1
            now = utc_now_iso()
            tid = thread_id or task_id or generate_ulid("TH-")
            row_vals = [
                str(next_seq),
                sanitize_sheet_cell(mid),
                now,
                sanitize_sheet_cell(tid),
                sanitize_sheet_cell(task_id),
                sanitize_sheet_cell(from_agent),
                sanitize_sheet_cell(to_agent),
                sanitize_sheet_cell(kind.upper()),
                str(int(hop)),
                str(eff_max),
                sanitize_sheet_cell(doc_ref),
                sanitize_sheet_cell(truncate_body(body)),
            ]
            self._batch_raw(
                [{"op": "append", "range": f"{active_tab}!A1", "data": [row_vals], "value_input": "RAW"}]
            )
            self._set_control_keys_unlocked({"last_seq": str(next_seq)})
            res = dict(zip(MESSAGES_HEADERS, row_vals))
            res["seq"] = next_seq
            res["tab_name"] = active_tab
            return res

    def poll_messages(
        self,
        after_seq: int = 0,
        to_agent: Optional[str] = None,
        limit: int = 50,
        include_archives: bool = False,
    ) -> List[Dict[str, Any]]:
        ctrl = self.get_control()
        active_tab = ctrl.get("active_messages_tab", MESSAGES_SHEET) or MESSAGES_SHEET
        tabs_to_read: List[str] = []
        if include_archives:
            for arc in self.list_archives():
                try:
                    to_seq = int(arc.get("to_seq") or 0)
                except ValueError:
                    to_seq = 0
                if to_seq > int(after_seq) and arc.get("tab_name"):
                    tabs_to_read.append(str(arc["tab_name"]))
        if active_tab not in tabs_to_read:
            tabs_to_read.append(active_tab)

        out: List[Dict[str, Any]] = []
        seen_ids = set()
        for tab_name in tabs_to_read:
            rows = _rows_to_dicts(self._read_sheet(tab_name, "L"), MESSAGES_HEADERS)
            for r in rows:
                r.pop("_row_num", None)
                try:
                    seq = int(r.get("seq") or 0)
                except ValueError:
                    continue
                if seq <= int(after_seq):
                    continue
                if to_agent and r.get("to_agent") not in (to_agent, "*", "all"):
                    continue
                mid = str(r.get("msg_id", ""))
                if mid and mid in seen_ids:
                    continue
                if mid:
                    seen_ids.add(mid)
                r["seq"] = seq
                r["tab_name"] = tab_name
                out.append(r)
        out.sort(key=lambda x: x["seq"])
        return out[: int(limit)]

    def rotate_messages(
        self,
        threshold_rows: Optional[int] = None,
        force: bool = False,
        note: str = "",
    ) -> Dict[str, Any]:
        """Non-destructively freeze the active messages tab and switch to `messages_r{gen+1}`."""
        with self._mutex():
            ctrl = self._assert_not_paused()
            active_tab = ctrl.get("active_messages_tab", MESSAGES_SHEET) or MESSAGES_SHEET
            gen = int(ctrl.get("messages_generation", "1") or 1)
            eff_threshold = (
                int(threshold_rows)
                if threshold_rows is not None
                else int(ctrl.get("rotate_threshold_rows", DEFAULT_ROTATE_THRESHOLD_ROWS) or DEFAULT_ROTATE_THRESHOLD_ROWS)
            )
            rows = _rows_to_dicts(self._read_sheet(active_tab, "L"), MESSAGES_HEADERS)
            row_count = len(rows)
            if not force and row_count < eff_threshold:
                return {
                    "rotated": False,
                    "active_tab": active_tab,
                    "row_count": row_count,
                    "threshold": eff_threshold,
                    "generation": gen,
                }

            seqs = []
            for r in rows:
                try:
                    seqs.append(int(r.get("seq") or 0))
                except ValueError:
                    pass
            from_seq = min(seqs) if seqs else 0
            to_seq = max(seqs) if seqs else int(ctrl.get("last_seq", "0") or 0)
            high_water = max(to_seq, int(ctrl.get("last_seq", "0") or 0))

            new_gen = gen + 1
            new_tab = f"messages_r{new_gen}"
            self._ensure_sheet_tab(ARCHIVES_SHEET, ARCHIVES_HEADERS)
            self._ensure_sheet_tab(new_tab, MESSAGES_HEADERS)

            now = utc_now_iso()
            archive_id = generate_ulid("ARC-")
            arc_row = [
                sanitize_sheet_cell(archive_id),
                sanitize_sheet_cell(active_tab),
                str(from_seq),
                str(to_seq),
                str(row_count),
                "FROZEN",
                now,
                sanitize_sheet_cell(note or f"Non-destructive rotation gen {gen} -> {new_gen}"),
            ]
            self._batch_raw(
                [{"op": "append", "range": f"{ARCHIVES_SHEET}!A1", "data": [arc_row], "value_input": "RAW"}]
            )
            self._set_control_keys_unlocked(
                {
                    "active_messages_tab": new_tab,
                    "messages_generation": str(new_gen),
                    "last_seq": str(high_water),
                },
                note=f"Rotated from {active_tab}",
            )
            return {
                "rotated": True,
                "archive_id": archive_id,
                "archived_tab": active_tab,
                "new_active_tab": new_tab,
                "from_seq": from_seq,
                "to_seq": to_seq,
                "row_count": row_count,
                "generation": new_gen,
                "last_seq": high_water,
            }

    def list_archives(self) -> List[Dict[str, Any]]:
        if ARCHIVES_SHEET not in self._list_sheet_titles():
            return []
        rows = _rows_to_dicts(self._read_sheet(ARCHIVES_SHEET, "H"), ARCHIVES_HEADERS)
        for r in rows:
            r.pop("_row_num", None)
        return rows

    def spawn_project_doc(
        self,
        project: str,
        title: Optional[str] = None,
        tabs: Optional[List[str]] = None,
        created_by: str = "",
        note: str = "",
    ) -> Dict[str, Any]:
        """Create a dedicated multi-tab Google Doc for a project & register in `docs_registry`."""
        doc_title = title or f"SheetDoc Mesh — {project}"
        tab_names = tabs or [
            "00 Brief",
            "01 Gemini Neon (Architect)",
            "02 Claude Fable 5.2 (Spec & Build)",
            "03 GPT-6.3 Astra (Systems & Audit)",
            "04 Final Consensus",
        ]
        with self._mutex():
            self._assert_not_paused()
            doc_out = self._cli(["gdocs", "mutate", "create", "--title", doc_title, "--json"])
            new_doc_id = ""
            new_doc_url = ""
            try:
                dj = json.loads(doc_out)
                new_doc_id = dj.get("documentId") or dj.get("id") or ""
                new_doc_url = dj.get("url") or dj.get("link") or ""
            except json.JSONDecodeError:
                pass
            if not new_doc_id:
                m = re.search(r"/document/d/([a-zA-Z0-9_-]+)", doc_out)
                if m:
                    new_doc_id = m.group(1)
            if not new_doc_id:
                raise TransportError(f"Could not parse documentId from gdocs create: {doc_out}")
            if not new_doc_url:
                new_doc_url = f"https://docs.google.com/document/d/{new_doc_id}/edit"

            existing_tabs = self._parse_tabs_json(
                self._cli(["gdocs", "readonly", "list-tabs", new_doc_id, "--json"])
            )
            if existing_tabs and tab_names:
                self._cli(["gdocs", "mutate", "rename-tab", new_doc_id, existing_tabs[0]["tab_id"], tab_names[0]])
                for idx, tname in enumerate(tab_names[1:], start=1):
                    self._cli(["gdocs", "mutate", "create-tab", new_doc_id, "--title", tname, "--index", str(idx)])
            refreshed_tabs = self._parse_tabs_json(
                self._cli(["gdocs", "readonly", "list-tabs", new_doc_id, "--json"])
            )

            self._ensure_sheet_tab(DOCS_REGISTRY_SHEET, DOCS_REGISTRY_HEADERS)
            now = utc_now_iso()
            reg_row = [
                sanitize_sheet_cell(new_doc_id),
                sanitize_sheet_cell(project),
                sanitize_sheet_cell(doc_title),
                sanitize_sheet_cell(new_doc_url),
                sanitize_sheet_cell(self.google_account or "default"),
                sanitize_sheet_cell(created_by),
                "ACTIVE",
                now,
                sanitize_sheet_cell(note),
            ]
            self._batch_raw(
                [{"op": "append", "range": f"{DOCS_REGISTRY_SHEET}!A1", "data": [reg_row], "value_input": "RAW"}]
            )
            self.allowed_doc_ids.add(new_doc_id)
            return {
                "doc_id": new_doc_id,
                "project": project,
                "title": doc_title,
                "doc_url": new_doc_url,
                "owner_account": self.google_account or "default",
                "tabs": refreshed_tabs,
                "created_at": now,
            }

    def list_project_docs(self) -> List[Dict[str, Any]]:
        if DOCS_REGISTRY_SHEET not in self._list_sheet_titles():
            return []
        rows = _rows_to_dicts(self._read_sheet(DOCS_REGISTRY_SHEET, "I"), DOCS_REGISTRY_HEADERS)
        for r in rows:
            r.pop("_row_num", None)
        return rows

    def capacity_status(self) -> Dict[str, Any]:
        ctrl = self.get_control()
        active_tab = ctrl.get("active_messages_tab", MESSAGES_SHEET) or MESSAGES_SHEET
        threshold = int(ctrl.get("rotate_threshold_rows", DEFAULT_ROTATE_THRESHOLD_ROWS) or DEFAULT_ROTATE_THRESHOLD_ROWS)
        active_rows = len(_rows_to_dicts(self._read_sheet(active_tab, "L"), MESSAGES_HEADERS))
        archives = self.list_archives()
        archived_rows = sum(int(a.get("row_count") or 0) for a in archives)
        docs = self.list_project_docs()
        tasks = self.list_tasks()
        open_tasks = sum(1 for t in tasks if str(t.get("state", "")).upper() not in ("DONE", "DEAD"))
        return {
            "backend": "google_cli",
            "google_account": self.google_account or "default",
            "sheet_id": self.sheet_id,
            "paused": str(ctrl.get("PAUSE", "FALSE")).upper() == "TRUE",
            "active_messages_tab": active_tab,
            "active_messages_rows": active_rows,
            "total_messages_rows": active_rows + archived_rows,
            "rotate_threshold_rows": threshold,
            "messages_generation": int(ctrl.get("messages_generation", "1") or 1),
            "last_seq": int(ctrl.get("last_seq", "0") or 0),
            "archives_count": len(archives),
            "open_tasks": open_tasks,
            "project_docs_count": len(docs),
            "recommend_rotate": active_rows >= threshold,
            "recommend_overflow": (active_rows + archived_rows) >= threshold * 20,
        }

    def doc_list_tabs(self, doc_id: Optional[str] = None) -> List[Dict[str, Any]]:
        target_doc = self._check_doc_whitelist(doc_id) if (doc_id or self.doc_id) else ""
        if not target_doc:
            return []
        raw = self._cli(["gdocs", "readonly", "list-tabs", target_doc, "--json"])
        return self._parse_tabs_json(raw)

    def _resolve_tab(
        self,
        target_doc: str,
        tab_id: Optional[str],
        tab_title: Optional[str],
        create_if_missing: bool = False,
    ) -> Dict[str, str]:
        tabs = self.doc_list_tabs(target_doc)
        if tab_id:
            for t in tabs:
                if t["tab_id"] == tab_id:
                    return t
        if tab_title:
            for t in tabs:
                if t["title"].strip().lower() == tab_title.strip().lower():
                    return t
            if create_if_missing:
                self._cli(["gdocs", "mutate", "create-tab", target_doc, "--title", tab_title])
                for t in self.doc_list_tabs(target_doc):
                    if t["title"].strip().lower() == tab_title.strip().lower():
                        return t
        if tabs:
            return tabs[0]
        raise TransportError(f"No tabs found in Google Doc {target_doc}")

    def _check_doc_whitelist(self, doc_id: Optional[str]) -> str:
        req = (doc_id or "").strip()
        if self.allowed_doc_ids and req and req not in self.allowed_doc_ids:
            raise FencingError(
                f"doc_id '{req}' is outside configured workspace whitelist ({sorted(self.allowed_doc_ids)})"
            )
        target_doc = req or self.doc_id
        if not target_doc:
            raise TransportError("doc_id is not configured.")
        return target_doc

    def doc_read(
        self,
        tab_id: Optional[str] = None,
        tab_title: Optional[str] = None,
        doc_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        target_doc = self._check_doc_whitelist(doc_id)
        tab = self._resolve_tab(target_doc, tab_id, tab_title, create_if_missing=False)
        content = self._cli(["gdocs", "readonly", "read", target_doc, "--tab", tab["tab_id"]])
        url = ""
        try:
            url = self._cli(["gdocs", "readonly", "get-url", target_doc, "--tab", tab["tab_id"]]).strip()
        except Exception:
            url = f"https://docs.google.com/document/d/{target_doc}/edit"
        return {
            "doc_id": target_doc,
            "tab_id": tab["tab_id"],
            "title": tab["title"],
            "url": url,
            "content": content,
        }

    def doc_write(
        self,
        content_markdown: str,
        agent_id: str,
        tab_id: Optional[str] = None,
        tab_title: Optional[str] = None,
        doc_id: Optional[str] = None,
        task_id: Optional[str] = None,
        epoch: Optional[int] = None,
        mode: str = "replace",
    ) -> Dict[str, Any]:
        target_doc = self._check_doc_whitelist(doc_id)
        with self._mutex():
            self._assert_not_paused()
            if task_id and epoch is not None:
                rows = _rows_to_dicts(self._read_sheet(TASKS_SHEET, "P"), TASKS_HEADERS)
                trow = next((r for r in rows if r.get("task_id") == task_id), None)
                if trow:
                    holder = trow["reviewer"] if trow["state"] == "REVIEW" else trow["owner"]
                    if int(trow.get("epoch") or 0) != int(epoch) or holder != agent_id:
                        raise FencingError(f"Doc write rejected: stale fencing token for {task_id}")

            tab = self._resolve_tab(target_doc, tab_id, tab_title, create_if_missing=True)
            if mode == "append":
                self._cli(["gdocs", "mutate", "append", target_doc, content_markdown, "--tab", tab["tab_id"]])
            else:
                with tempfile.NamedTemporaryFile("w", suffix=".md", delete=False, encoding="utf-8") as tf:
                    tf.write(content_markdown)
                    md_path = tf.name
                try:
                    self._cli(
                        [
                            "gdocs",
                            "mutate",
                            "import-md",
                            md_path,
                            "--update",
                            target_doc,
                            "--tab",
                            tab["tab_id"],
                            "--auto-fit-tables",
                            "--render-diagrams=false",
                            "--render-math=false",
                        ],
                        timeout=120,
                    )
                finally:
                    try:
                        os.remove(md_path)
                    except OSError:
                        pass

            url = ""
            try:
                url = self._cli(["gdocs", "readonly", "get-url", target_doc, "--tab", tab["tab_id"]]).strip()
            except Exception:
                url = f"https://docs.google.com/document/d/{target_doc}/edit"
            return {
                "doc_id": target_doc,
                "tab_id": tab["tab_id"],
                "title": tab["title"],
                "url": url,
                "written_by": agent_id,
                "bytes": len(content_markdown.encode("utf-8")),
            }
