"""Local ACID SQLite transport for deterministic testing, offline dev, and CI.

Uses `BEGIN IMMEDIATE` transactions so concurrent threads/processes race cleanly
with real SQLite write locks — validating CAS claim, fencing epoch rejection,
lease expiry takeover, anti-ping-pong hop ceilings, and formula sanitization.
"""

from __future__ import annotations

import os
import sqlite3
from typing import Any, Dict, List, Optional

from ..protocol import (
    DEFAULT_CONTROL_ROWS,
    DEFAULT_MAX_HOPS,
    TASK_STATES,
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


class LocalSqliteTransport(MeshTransport):
    def __init__(self, db_path: str, mirror_gdoc_id: str = "") -> None:
        self.db_path = os.path.abspath(db_path)
        self.mirror_gdoc_id = mirror_gdoc_id
        parent = os.path.dirname(self.db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=15000;")
        return conn

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS control (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    note TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS agents (
                    agent_id TEXT PRIMARY KEY,
                    display_name TEXT NOT NULL,
                    model TEXT NOT NULL,
                    host_machine TEXT NOT NULL,
                    capabilities TEXT NOT NULL,
                    status TEXT NOT NULL,
                    last_heartbeat TEXT NOT NULL,
                    cursor_seq INTEGER NOT NULL DEFAULT 0,
                    active_task TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    state TEXT NOT NULL,
                    owner TEXT NOT NULL DEFAULT '',
                    reviewer TEXT NOT NULL DEFAULT '',
                    lease_until TEXT NOT NULL DEFAULT '',
                    epoch INTEGER NOT NULL DEFAULT 0,
                    attempt INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL DEFAULT 3,
                    depends_on TEXT NOT NULL DEFAULT '',
                    doc_id TEXT NOT NULL DEFAULT '',
                    doc_tab_id TEXT NOT NULL DEFAULT '',
                    doc_tab_title TEXT NOT NULL DEFAULT '',
                    doc_url TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL,
                    summary TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS messages (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    msg_id TEXT UNIQUE NOT NULL,
                    ts TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    task_id TEXT NOT NULL DEFAULT '',
                    from_agent TEXT NOT NULL,
                    to_agent TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    hop INTEGER NOT NULL DEFAULT 0,
                    max_hops INTEGER NOT NULL DEFAULT 6,
                    doc_ref TEXT NOT NULL DEFAULT '',
                    body TEXT NOT NULL,
                    tab_name TEXT NOT NULL DEFAULT 'messages'
                );

                CREATE TABLE IF NOT EXISTS archives (
                    archive_id TEXT PRIMARY KEY,
                    tab_name TEXT NOT NULL,
                    from_seq INTEGER NOT NULL,
                    to_seq INTEGER NOT NULL,
                    row_count INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    archived_at TEXT NOT NULL,
                    note TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS docs_registry (
                    doc_id TEXT PRIMARY KEY,
                    project TEXT NOT NULL,
                    title TEXT NOT NULL,
                    doc_url TEXT NOT NULL DEFAULT '',
                    owner_account TEXT NOT NULL DEFAULT 'local',
                    created_by TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'ACTIVE',
                    created_at TEXT NOT NULL,
                    note TEXT NOT NULL DEFAULT ''
                );

                CREATE TABLE IF NOT EXISTS doc_tabs (
                    doc_id TEXT NOT NULL,
                    tab_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    owner_agent TEXT NOT NULL DEFAULT '',
                    content TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (doc_id, tab_id)
                );
                """
            )
            conn.execute("BEGIN IMMEDIATE")
            now = utc_now_iso()
            for key, val, _, note in DEFAULT_CONTROL_ROWS:
                conn.execute(
                    "INSERT OR IGNORE INTO control(key, value, updated_at, note) VALUES (?, ?, ?, ?)",
                    (key, val, now, note),
                )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def _assert_not_paused(self, conn: sqlite3.Connection) -> None:
        row = conn.execute("SELECT value FROM control WHERE key = 'PAUSE'").fetchone()
        if row and str(row["value"]).strip().upper() == "TRUE":
            raise MeshPausedError("Mesh is globally PAUSED via control.PAUSE=TRUE")

    def _get_max_hops(self, conn: sqlite3.Connection) -> int:
        row = conn.execute("SELECT value FROM control WHERE key = 'max_hops'").fetchone()
        try:
            return int(row["value"]) if row else DEFAULT_MAX_HOPS
        except (TypeError, ValueError):
            return DEFAULT_MAX_HOPS

    def doctor(self) -> Dict[str, Any]:
        ctrl = self.get_control()
        return {
            "backend": "local_sqlite",
            "db_path": self.db_path,
            "paused": ctrl.get("PAUSE", "FALSE").upper() == "TRUE",
            "agents": len(self.list_agents()),
            "tasks": len(self.list_tasks()),
            "ok": True,
        }

    def get_control(self) -> Dict[str, str]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT key, value FROM control").fetchall()
            return {r["key"]: r["value"] for r in rows}
        finally:
            conn.close()

    def set_pause(self, paused: bool, note: str = "") -> Dict[str, Any]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            val = "TRUE" if paused else "FALSE"
            now = utc_now_iso()
            conn.execute(
                """
                INSERT INTO control(key, value, updated_at, note)
                VALUES ('PAUSE', ?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at, note=excluded.note
                """,
                (val, now, sanitize_sheet_cell(note)),
            )
            conn.execute("COMMIT")
            return {"PAUSE": val, "updated_at": now}
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def register_agent(
        self,
        agent_id: str,
        display_name: str,
        model: str,
        host_machine: str,
        capabilities: str = "read,write,review",
    ) -> Dict[str, Any]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = utc_now_iso()
            conn.execute(
                """
                INSERT INTO agents(agent_id, display_name, model, host_machine, capabilities, status, last_heartbeat, cursor_seq, active_task)
                VALUES (?, ?, ?, ?, ?, 'ONLINE', ?, 0, '')
                ON CONFLICT(agent_id) DO UPDATE SET
                    display_name=excluded.display_name,
                    model=excluded.model,
                    host_machine=excluded.host_machine,
                    capabilities=excluded.capabilities,
                    status='ONLINE',
                    last_heartbeat=excluded.last_heartbeat
                """,
                (
                    sanitize_sheet_cell(agent_id),
                    sanitize_sheet_cell(display_name),
                    sanitize_sheet_cell(model),
                    sanitize_sheet_cell(host_machine),
                    sanitize_sheet_cell(capabilities),
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id,)).fetchone()
            conn.execute("COMMIT")
            return dict(row)
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def heartbeat(
        self,
        agent_id: str,
        status: str = "ONLINE",
        cursor_seq: Optional[int] = None,
        active_task: str = "",
    ) -> Dict[str, Any]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = utc_now_iso()
            existing = conn.execute(
                "SELECT * FROM agents WHERE agent_id = ?", (agent_id,)
            ).fetchone()
            if not existing:
                conn.execute(
                    """
                    INSERT INTO agents(agent_id, display_name, model, host_machine, capabilities, status, last_heartbeat, cursor_seq, active_task)
                    VALUES (?, ?, 'unknown', 'local', 'read,write', ?, ?, ?, ?)
                    """,
                    (
                        sanitize_sheet_cell(agent_id),
                        sanitize_sheet_cell(agent_id),
                        sanitize_sheet_cell(status),
                        now,
                        int(cursor_seq or 0),
                        sanitize_sheet_cell(active_task),
                    ),
                )
            else:
                new_cursor = int(cursor_seq) if cursor_seq is not None else int(existing["cursor_seq"])
                conn.execute(
                    """
                    UPDATE agents SET status=?, last_heartbeat=?, cursor_seq=?, active_task=?
                    WHERE agent_id=?
                    """,
                    (
                        sanitize_sheet_cell(status),
                        now,
                        new_cursor,
                        sanitize_sheet_cell(active_task),
                        agent_id,
                    ),
                )
            row = conn.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id,)).fetchone()
            conn.execute("COMMIT")
            return dict(row)
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def list_agents(self) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            return [dict(r) for r in conn.execute("SELECT * FROM agents ORDER BY agent_id").fetchall()]
        finally:
            conn.close()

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
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._assert_not_paused(conn)
            existing = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (tid,)).fetchone()
            if existing:
                conn.execute("COMMIT")
                return dict(existing)
            conn.execute(
                """
                INSERT INTO tasks(
                    task_id, title, state, owner, reviewer, lease_until, epoch, attempt,
                    max_attempts, depends_on, doc_id, doc_tab_id, doc_tab_title, doc_url,
                    updated_at, summary
                ) VALUES (?, ?, 'OPEN', ?, ?, '', 0, 0, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    sanitize_sheet_cell(tid),
                    sanitize_sheet_cell(title),
                    sanitize_sheet_cell(owner),
                    sanitize_sheet_cell(reviewer),
                    int(max_attempts),
                    sanitize_sheet_cell(depends_on),
                    sanitize_sheet_cell(doc_id or "local-doc"),
                    sanitize_sheet_cell(doc_tab_id),
                    sanitize_sheet_cell(doc_tab_title),
                    sanitize_sheet_cell(doc_url),
                    now,
                    sanitize_sheet_cell(summary),
                ),
            )
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (tid,)).fetchone()
            conn.execute("COMMIT")
            return dict(row)
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            if state:
                rows = conn.execute(
                    "SELECT * FROM tasks WHERE state = ? ORDER BY task_id", (state.upper(),)
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM tasks ORDER BY task_id").fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def claim_task(
        self,
        task_id: str,
        agent_id: str,
        lease_ttl_sec: int = 180,
    ) -> Dict[str, Any]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._assert_not_paused(conn)
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise ClaimConflictError(f"Task not found: {task_id}")
            task = dict(row)
            now_ts = utc_now_ts()

            # Check depends_on satisfaction
            dep_str = str(task.get("depends_on", "")).strip()
            if dep_str:
                deps = [d.strip() for d in dep_str.split(",") if d.strip()]
                for dep_id in deps:
                    dep_row = conn.execute(
                        "SELECT state FROM tasks WHERE task_id = ?", (dep_id,)
                    ).fetchone()
                    if not dep_row or dep_row["state"] != "DONE":
                        raise ClaimConflictError(f"Dependency {dep_id} is not DONE yet")

            ok, reason = is_task_claimable(task, agent_id, now_ts=now_ts)
            if not ok:
                # Auto-transition exhausted tasks to DEAD so they don't stall indefinitely
                if reason.startswith("max_attempts_exhausted") and task["state"] not in ("DONE", "DEAD"):
                    conn.execute(
                        "UPDATE tasks SET state='DEAD', lease_until='', updated_at=? WHERE task_id=?",
                        (format_ts_iso(now_ts), task_id),
                    )
                    conn.execute("COMMIT")
                raise ClaimConflictError(f"Cannot claim {task_id}: {reason}")

            new_epoch = int(task["epoch"]) + 1
            new_attempt = int(task["attempt"]) + (0 if task["state"] == "REVIEW" else 1)
            new_state = "REVIEW" if task["state"] == "REVIEW" else "CLAIMED"
            # When claiming for REVIEW, record reviewer; otherwise record owner
            new_owner = task["owner"] if task["state"] == "REVIEW" else agent_id
            new_reviewer = agent_id if task["state"] == "REVIEW" else task["reviewer"]
            # Prevent self-review collision if a reviewer takes over an expired owner lease
            if not (task["state"] == "REVIEW") and new_reviewer == new_owner:
                new_reviewer = ""
            lease_until = format_ts_iso(now_ts + max(1, int(lease_ttl_sec)))
            now_iso = format_ts_iso(now_ts)

            conn.execute(
                """
                UPDATE tasks
                SET state=?, owner=?, reviewer=?, lease_until=?, epoch=?, attempt=?, updated_at=?
                WHERE task_id=? AND epoch=?
                """,
                (
                    new_state,
                    sanitize_sheet_cell(new_owner),
                    sanitize_sheet_cell(new_reviewer),
                    lease_until,
                    new_epoch,
                    new_attempt,
                    now_iso,
                    task_id,
                    int(task["epoch"]),
                ),
            )
            updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            conn.execute("COMMIT")
            res = dict(updated)
            res["claim_reason"] = reason
            return res
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def renew_lease(
        self,
        task_id: str,
        agent_id: str,
        epoch: int,
        lease_ttl_sec: int = 180,
        state: Optional[str] = None,
    ) -> Dict[str, Any]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._assert_not_paused(conn)
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise FencingError(f"Task not found: {task_id}")
            task = dict(row)
            if str(task["state"]).upper() in ("DONE", "DEAD"):
                raise FencingError(f"Cannot renew terminal task {task_id} ({task['state']})")
            holder = task["reviewer"] if task["state"] == "REVIEW" else task["owner"]
            if int(task["epoch"]) != int(epoch) or holder != agent_id:
                raise FencingError(
                    f"Fencing token rejected for {task_id}: expected holder={holder} epoch={task['epoch']}, "
                    f"got agent={agent_id} epoch={epoch}"
                )
            now_ts = utc_now_ts()
            lease_until = format_ts_iso(now_ts + max(1, int(lease_ttl_sec)))
            next_state = state.upper() if state else task["state"]
            if next_state not in TASK_STATES:
                raise TransportError(f"Invalid task state: {next_state}")
            conn.execute(
                "UPDATE tasks SET state=?, lease_until=?, updated_at=? WHERE task_id=? AND epoch=?",
                (next_state, lease_until, format_ts_iso(now_ts), task_id, int(epoch)),
            )
            updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            conn.execute("COMMIT")
            return dict(updated)
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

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
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._assert_not_paused(conn)
            row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise FencingError(f"Task not found: {task_id}")
            task = dict(row)
            if str(task["state"]).upper() in ("DONE", "DEAD"):
                raise FencingError(f"Cannot commit terminal task {task_id} ({task['state']})")
            holder = task["reviewer"] if task["state"] == "REVIEW" else task["owner"]
            if int(task["epoch"]) != int(epoch) or holder != agent_id:
                raise FencingError(
                    f"Fencing token rejected on commit for {task_id}: expected holder={holder} epoch={task['epoch']}, "
                    f"got agent={agent_id} epoch={epoch}"
                )
            now_iso = utc_now_iso()
            owner_val = task["owner"] if next_owner is None else next_owner
            reviewer_val = task["reviewer"] if next_reviewer is None else next_reviewer
            tab_id_val = task["doc_tab_id"] if doc_tab_id is None else doc_tab_id
            tab_title_val = task["doc_tab_title"] if doc_tab_title is None else doc_tab_title
            url_val = task["doc_url"] if doc_url is None else doc_url
            # Release lease once committed to REVIEW / REWORK / DONE / DEAD / OPEN
            lease_val = "" if target_state in ("OPEN", "REVIEW", "REWORK", "DONE", "DEAD") else task["lease_until"]

            conn.execute(
                """
                UPDATE tasks
                SET state=?, owner=?, reviewer=?, lease_until=?, doc_tab_id=?, doc_tab_title=?, doc_url=?, updated_at=?, summary=?
                WHERE task_id=? AND epoch=?
                """,
                (
                    target_state,
                    sanitize_sheet_cell(owner_val),
                    sanitize_sheet_cell(reviewer_val),
                    lease_val,
                    sanitize_sheet_cell(tab_id_val),
                    sanitize_sheet_cell(tab_title_val),
                    sanitize_sheet_cell(url_val),
                    now_iso,
                    sanitize_sheet_cell(summary or task["summary"]),
                    task_id,
                    int(epoch),
                ),
            )
            updated = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            conn.execute("COMMIT")
            return dict(updated)
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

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
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._assert_not_paused(conn)
            existing = conn.execute(
                "SELECT * FROM messages WHERE msg_id = ?", (mid,)
            ).fetchone()
            if existing:
                conn.execute("COMMIT")
                return dict(existing)

            global_max = self._get_max_hops(conn)
            eff_max = min(int(max_hops), global_max)
            if int(hop) > eff_max:
                raise TransportError(f"Hop limit exceeded: hop={hop} > max_hops={eff_max}")

            now = utc_now_iso()
            tid = thread_id or task_id or generate_ulid("TH-")
            ctrl_tab = conn.execute("SELECT value FROM control WHERE key = 'active_messages_tab'").fetchone()
            active_tab = ctrl_tab["value"] if ctrl_tab else "messages"
            cur = conn.execute(
                """
                INSERT INTO messages(msg_id, ts, thread_id, task_id, from_agent, to_agent, kind, hop, max_hops, doc_ref, body, tab_name)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    sanitize_sheet_cell(mid),
                    now,
                    sanitize_sheet_cell(tid),
                    sanitize_sheet_cell(task_id),
                    sanitize_sheet_cell(from_agent),
                    sanitize_sheet_cell(to_agent),
                    sanitize_sheet_cell(kind.upper()),
                    int(hop),
                    eff_max,
                    sanitize_sheet_cell(doc_ref),
                    sanitize_sheet_cell(truncate_body(body)),
                    active_tab,
                ),
            )
            conn.execute(
                "INSERT INTO control(key, value, updated_at, note) VALUES ('last_seq', ?, ?, '') "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                (str(cur.lastrowid), now),
            )
            row = conn.execute("SELECT * FROM messages WHERE seq = ?", (cur.lastrowid,)).fetchone()
            conn.execute("COMMIT")
            return dict(row)
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def poll_messages(
        self,
        after_seq: int = 0,
        to_agent: Optional[str] = None,
        limit: int = 50,
        include_archives: bool = False,
    ) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            ctrl_tab = conn.execute("SELECT value FROM control WHERE key = 'active_messages_tab'").fetchone()
            active_tab = ctrl_tab["value"] if ctrl_tab else "messages"
            tab_clause = "" if include_archives else "AND tab_name = ?"
            params: List[Any] = [int(after_seq)]
            if not include_archives:
                params.append(active_tab)
            if to_agent:
                params.append(to_agent)
                params.append(int(limit))
                rows = conn.execute(
                    f"""
                    SELECT * FROM messages
                    WHERE seq > ? {tab_clause} AND (to_agent = ? OR to_agent = '*' OR to_agent = 'all')
                    ORDER BY seq ASC LIMIT ?
                    """,
                    tuple(params),
                ).fetchall()
            else:
                params.append(int(limit))
                rows = conn.execute(
                    f"SELECT * FROM messages WHERE seq > ? {tab_clause} ORDER BY seq ASC LIMIT ?",
                    tuple(params),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def rotate_messages(
        self,
        threshold_rows: Optional[int] = None,
        force: bool = False,
        note: str = "",
    ) -> Dict[str, Any]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._assert_not_paused(conn)
            ctrl_rows = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM control").fetchall()}
            active_tab = ctrl_rows.get("active_messages_tab", "messages")
            gen = int(ctrl_rows.get("messages_generation", "1") or 1)
            eff_threshold = (
                int(threshold_rows)
                if threshold_rows is not None
                else int(ctrl_rows.get("rotate_threshold_rows", "5000") or 5000)
            )
            stats = conn.execute(
                "SELECT COUNT(*) AS cnt, COALESCE(MIN(seq), 0) AS min_seq, COALESCE(MAX(seq), 0) AS max_seq "
                "FROM messages WHERE tab_name = ?",
                (active_tab,),
            ).fetchone()
            cnt = int(stats["cnt"])
            if not force and cnt < eff_threshold:
                conn.execute("COMMIT")
                return {
                    "rotated": False,
                    "active_tab": active_tab,
                    "row_count": cnt,
                    "threshold": eff_threshold,
                    "generation": gen,
                }

            now = utc_now_iso()
            new_gen = gen + 1
            new_tab = f"messages_r{new_gen}"
            archive_id = generate_ulid("ARC-")
            conn.execute(
                """
                INSERT INTO archives(archive_id, tab_name, from_seq, to_seq, row_count, status, archived_at, note)
                VALUES (?, ?, ?, ?, ?, 'FROZEN', ?, ?)
                """,
                (archive_id, active_tab, int(stats["min_seq"]), int(stats["max_seq"]), cnt, now, sanitize_sheet_cell(note)),
            )
            for k, v in (
                ("active_messages_tab", new_tab),
                ("messages_generation", str(new_gen)),
            ):
                conn.execute(
                    "INSERT INTO control(key, value, updated_at, note) VALUES (?, ?, ?, '') "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
                    (k, v, now),
                )
            conn.execute("COMMIT")
            return {
                "rotated": True,
                "archive_id": archive_id,
                "archived_tab": active_tab,
                "new_active_tab": new_tab,
                "from_seq": int(stats["min_seq"]),
                "to_seq": int(stats["max_seq"]),
                "row_count": cnt,
                "generation": new_gen,
            }
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def list_archives(self) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            return [dict(r) for r in conn.execute("SELECT * FROM archives ORDER BY archived_at ASC").fetchall()]
        finally:
            conn.close()

    def spawn_project_doc(
        self,
        project: str,
        title: Optional[str] = None,
        tabs: Optional[List[str]] = None,
        created_by: str = "",
        note: str = "",
    ) -> Dict[str, Any]:
        slug = "".join(c if c.isalnum() or c in "-_" else "-" for c in project.lower()).strip("-") or "proj"
        doc_id = generate_ulid(f"doc-{slug}-")
        doc_title = title or f"SheetDoc Mesh — {project}"
        tab_names = tabs or [
            "00 Brief",
            "01 Gemini Neon (Architect)",
            "02 Claude Fable 5.2 (Spec & Build)",
            "03 GPT-6.3 Astra (Systems & Audit)",
            "04 Final Consensus",
        ]
        now = utc_now_iso()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._assert_not_paused(conn)
            conn.execute(
                """
                INSERT INTO docs_registry(doc_id, project, title, doc_url, owner_account, created_by, status, created_at, note)
                VALUES (?, ?, ?, ?, 'local', ?, 'ACTIVE', ?, ?)
                """,
                (
                    doc_id,
                    sanitize_sheet_cell(project),
                    sanitize_sheet_cell(doc_title),
                    f"local://{doc_id}",
                    sanitize_sheet_cell(created_by),
                    now,
                    sanitize_sheet_cell(note),
                ),
            )
            created_tabs = []
            for idx, tname in enumerate(tab_names):
                tid = f"t.{idx}"
                conn.execute(
                    "INSERT INTO doc_tabs(doc_id, tab_id, title, owner_agent, content, updated_at) VALUES (?, ?, ?, '', '', ?)",
                    (doc_id, tid, tname, now),
                )
                created_tabs.append({"tab_id": tid, "title": tname})
            conn.execute("COMMIT")
            return {
                "doc_id": doc_id,
                "project": project,
                "title": doc_title,
                "doc_url": f"local://{doc_id}",
                "tabs": created_tabs,
                "created_at": now,
            }
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def list_project_docs(self) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            return [dict(r) for r in conn.execute("SELECT * FROM docs_registry ORDER BY created_at ASC").fetchall()]
        finally:
            conn.close()

    def capacity_status(self) -> Dict[str, Any]:
        ctrl = self.get_control()
        active_tab = ctrl.get("active_messages_tab", "messages")
        threshold = int(ctrl.get("rotate_threshold_rows", "5000") or 5000)
        conn = self._connect()
        try:
            cnt = int(
                conn.execute("SELECT COUNT(*) FROM messages WHERE tab_name = ?", (active_tab,)).fetchone()[0]
            )
            total_msgs = int(conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0])
            open_tasks = int(
                conn.execute("SELECT COUNT(*) FROM tasks WHERE state NOT IN ('DONE', 'DEAD')").fetchone()[0]
            )
        finally:
            conn.close()
        archives = self.list_archives()
        docs = self.list_project_docs()
        return {
            "backend": "local_sqlite",
            "paused": str(ctrl.get("PAUSE", "FALSE")).upper() == "TRUE",
            "active_messages_tab": active_tab,
            "active_messages_rows": cnt,
            "total_messages_rows": total_msgs,
            "rotate_threshold_rows": threshold,
            "messages_generation": int(ctrl.get("messages_generation", "1") or 1),
            "last_seq": int(ctrl.get("last_seq", "0") or 0),
            "archives_count": len(archives),
            "open_tasks": open_tasks,
            "project_docs_count": len(docs),
            "recommend_rotate": cnt >= threshold,
            "recommend_overflow": total_msgs >= threshold * 20,
        }

    def doc_list_tabs(self, doc_id: Optional[str] = None) -> List[Dict[str, Any]]:
        target_doc = doc_id or "local-doc"
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT doc_id, tab_id, title, owner_agent, updated_at FROM doc_tabs WHERE doc_id = ? ORDER BY title",
                (target_doc,),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def doc_read(
        self,
        tab_id: Optional[str] = None,
        tab_title: Optional[str] = None,
        doc_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        target_doc = doc_id or "local-doc"
        conn = self._connect()
        try:
            if tab_id:
                row = conn.execute(
                    "SELECT * FROM doc_tabs WHERE doc_id = ? AND tab_id = ?",
                    (target_doc, tab_id),
                ).fetchone()
            elif tab_title:
                row = conn.execute(
                    "SELECT * FROM doc_tabs WHERE doc_id = ? AND title = ?",
                    (target_doc, tab_title),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM doc_tabs WHERE doc_id = ? ORDER BY updated_at DESC LIMIT 1",
                    (target_doc,),
                ).fetchone()
            if not row:
                return {"doc_id": target_doc, "tab_id": tab_id or "", "title": tab_title or "", "content": ""}
            return dict(row)
        finally:
            conn.close()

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
        target_doc = doc_id or "local-doc"
        tid = tab_id or (tab_title or f"tab-{agent_id}")
        title = tab_title or tid
        now = utc_now_iso()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._assert_not_paused(conn)
            if task_id and epoch is not None:
                trow = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
                if trow:
                    holder = trow["reviewer"] if trow["state"] == "REVIEW" else trow["owner"]
                    if int(trow["epoch"]) != int(epoch) or holder != agent_id:
                        raise FencingError(
                            f"Doc write rejected: stale fencing token for {task_id}"
                        )
            existing = conn.execute(
                "SELECT * FROM doc_tabs WHERE doc_id = ? AND tab_id = ?",
                (target_doc, tid),
            ).fetchone()
            if existing and existing["owner_agent"] and existing["owner_agent"] != agent_id:
                raise FencingError(
                    f"Single-Writer-per-Tab violation: tab '{title}' is owned by {existing['owner_agent']}, not {agent_id}"
                )
            final_content = content_markdown
            if mode == "append" and existing:
                final_content = (existing["content"] or "") + "\n\n" + content_markdown
            conn.execute(
                """
                INSERT INTO doc_tabs(doc_id, tab_id, title, owner_agent, content, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(doc_id, tab_id) DO UPDATE SET
                    title=excluded.title,
                    content=excluded.content,
                    updated_at=excluded.updated_at
                """,
                (target_doc, tid, title, agent_id, final_content, now),
            )
            row = conn.execute(
                "SELECT * FROM doc_tabs WHERE doc_id = ? AND tab_id = ?",
                (target_doc, tid),
            ).fetchone()
            conn.execute("COMMIT")
            return dict(row)
        except Exception:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()
