"""Cross-machine Google Apps Script (GAS) Web App Relay transport.

Why GAS Relay is the Tri-Agent Council's #1 cross-machine transport:
- Remote machines need ZERO GCP setup, ZERO OAuth browser dance, ZERO service-account JSONs.
- Server-side `LockService.getScriptLock()` enforces true atomic CAS on task claims.
- Handles GAS quirks automatically:
  * Token placed inside JSON body (GAS Web Apps cannot read custom HTTP headers).
  * Properly follows GAS 302 POST->GET redirect to `script.googleusercontent.com`.
  * Detects accidental HTML login redirects when Web App access wasn't set to "Anyone".
  * Exponential backoff with random jitter on transient 429/5xx errors.
"""

from __future__ import annotations

import json
import random
import time
from typing import Any, Dict, List, Optional
import urllib.error
import urllib.request

from ..protocol import DEFAULT_MAX_HOPS, generate_ulid
from .base import (
    ClaimConflictError,
    FencingError,
    MeshPausedError,
    MeshTransport,
    TransportError,
)


class GasRelayTransport(MeshTransport):
    def __init__(
        self,
        relay_url: str,
        agent_token: str,
        default_doc_id: str = "",
        timeout_sec: float = 30.0,
        max_retries: int = 3,
    ) -> None:
        self.relay_url = (relay_url or "").strip()
        self.agent_token = (agent_token or "").strip()
        self.default_doc_id = (default_doc_id or "").strip()
        self.timeout_sec = timeout_sec
        self.max_retries = max_retries
        if not self.relay_url:
            raise TransportError("GAS Relay URL is empty. Run `mesh join --relay <URL> --token <TOKEN>`.")
        if not self.agent_token:
            raise TransportError("GAS agent_token is empty. Set it in config or MESH_AGENT_TOKEN env var.")

    def _rpc(self, action: str, payload: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        body_obj = {
            "action": action,
            "token": self.agent_token,
            "payload": payload or {},
        }
        raw = json.dumps(body_obj, ensure_ascii=False).encode("utf-8")

        last_err: Optional[Exception] = None
        for attempt in range(self.max_retries):
            req = urllib.request.Request(
                self.relay_url,
                data=raw,
                method="POST",
                headers={
                    "Content-Type": "application/json; charset=utf-8",
                    "Accept": "application/json",
                    "User-Agent": "sheetdoc-mesh/0.1.0",
                },
            )
            try:
                # urllib.request automatically follows 302 POST->GET redirects for GAS Web Apps!
                with urllib.request.urlopen(req, timeout=self.timeout_sec) as resp:
                    text = resp.read().decode("utf-8", errors="replace").strip()
            except urllib.error.HTTPError as e:
                code = e.code
                detail = e.read().decode("utf-8", errors="replace")[:400]
                if code in (429, 500, 502, 503, 504) and attempt + 1 < self.max_retries:
                    time.sleep((2 ** attempt) + random.uniform(0.2, 1.0))
                    last_err = TransportError(f"GAS HTTP {code}: {detail}")
                    continue
                raise TransportError(f"GAS Relay HTTP {code}: {detail}") from e
            except Exception as e:
                if attempt + 1 < self.max_retries:
                    time.sleep((2 ** attempt) + random.uniform(0.2, 1.0))
                    last_err = e
                    continue
                raise TransportError(f"GAS Relay network error: {e}") from e

            if text.startswith("<!DOCTYPE") or text.startswith("<html"):
                raise TransportError(
                    "GAS Relay returned HTML instead of JSON. Ensure Web App is deployed with "
                    "'Execute as: Me' and 'Who has access: Anyone', and use the '/exec' URL."
                )

            try:
                data = json.loads(text)
            except json.JSONDecodeError as e:
                raise TransportError(f"GAS Relay returned non-JSON: {text[:300]}") from e

            if not data.get("ok", False):
                err_code = str(data.get("code", "ERROR"))
                err_msg = str(data.get("error", "Unknown GAS Relay error"))
                if err_code == "PAUSED":
                    raise MeshPausedError(err_msg)
                if err_code == "CLAIM_CONFLICT":
                    raise ClaimConflictError(err_msg)
                if err_code == "FENCING_ERROR":
                    raise FencingError(err_msg)
                if err_code == "LOCK_TIMEOUT" and attempt + 1 < self.max_retries:
                    time.sleep(0.5 + random.uniform(0.1, 0.8))
                    last_err = TransportError(err_msg)
                    continue
                raise TransportError(f"GAS Relay [{err_code}]: {err_msg}")

            return data.get("result", {})

        raise TransportError(f"GAS Relay failed after {self.max_retries} retries: {last_err}")

    def doctor(self) -> Dict[str, Any]:
        return self._rpc("doctor", {})

    def get_control(self) -> Dict[str, str]:
        res = self._rpc("get_control", {})
        return {str(k): str(v) for k, v in res.items()}

    def set_pause(self, paused: bool, note: str = "") -> Dict[str, Any]:
        return self._rpc("set_pause", {"paused": bool(paused), "note": note})

    def register_agent(
        self,
        agent_id: str,
        display_name: str,
        model: str,
        host_machine: str,
        capabilities: str = "read,write,review",
    ) -> Dict[str, Any]:
        return self._rpc(
            "register_agent",
            {
                "agent_id": agent_id,
                "display_name": display_name,
                "model": model,
                "host_machine": host_machine,
                "capabilities": capabilities,
            },
        )

    def heartbeat(
        self,
        agent_id: str,
        status: str = "ONLINE",
        cursor_seq: Optional[int] = None,
        active_task: str = "",
    ) -> Dict[str, Any]:
        return self._rpc(
            "heartbeat",
            {
                "agent_id": agent_id,
                "status": status,
                "cursor_seq": cursor_seq,
                "active_task": active_task,
            },
        )

    def list_agents(self) -> List[Dict[str, Any]]:
        res = self._rpc("list_agents", {})
        return list(res.get("agents", []))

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
        return self._rpc(
            "create_task",
            {
                "task_id": task_id or generate_ulid("T-"),
                "title": title,
                "owner": owner,
                "reviewer": reviewer,
                "depends_on": depends_on,
                "doc_id": doc_id or self.default_doc_id,
                "doc_tab_id": doc_tab_id,
                "doc_tab_title": doc_tab_title,
                "doc_url": doc_url,
                "summary": summary,
                "max_attempts": max_attempts,
            },
        )

    def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        res = self._rpc("list_tasks", {"state": state or ""})
        return list(res.get("tasks", []))

    def claim_task(
        self,
        task_id: str,
        agent_id: str,
        lease_ttl_sec: int = 180,
    ) -> Dict[str, Any]:
        return self._rpc(
            "claim_task",
            {
                "task_id": task_id,
                "agent_id": agent_id,
                "lease_ttl_sec": lease_ttl_sec,
            },
        )

    def renew_lease(
        self,
        task_id: str,
        agent_id: str,
        epoch: int,
        lease_ttl_sec: int = 180,
        state: Optional[str] = None,
    ) -> Dict[str, Any]:
        return self._rpc(
            "renew_lease",
            {
                "task_id": task_id,
                "agent_id": agent_id,
                "epoch": int(epoch),
                "lease_ttl_sec": lease_ttl_sec,
                "state": state or "",
            },
        )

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
        return self._rpc(
            "commit_task",
            {
                "task_id": task_id,
                "agent_id": agent_id,
                "epoch": int(epoch),
                "new_state": new_state,
                "summary": summary,
                "doc_tab_id": doc_tab_id,
                "doc_tab_title": doc_tab_title,
                "doc_url": doc_url,
                "next_owner": next_owner,
                "next_reviewer": next_reviewer,
            },
        )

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
        return self._rpc(
            "send_message",
            {
                "msg_id": msg_id or generate_ulid("M-"),
                "from_agent": from_agent,
                "to_agent": to_agent,
                "kind": kind.upper(),
                "body": body,
                "thread_id": thread_id or task_id or generate_ulid("TH-"),
                "task_id": task_id,
                "hop": int(hop),
                "max_hops": int(max_hops),
                "doc_ref": doc_ref,
            },
        )

    def poll_messages(
        self,
        after_seq: int = 0,
        to_agent: Optional[str] = None,
        limit: int = 50,
        include_archives: bool = False,
    ) -> List[Dict[str, Any]]:
        res = self._rpc(
            "poll_messages",
            {
                "after_seq": int(after_seq),
                "to_agent": to_agent or "",
                "limit": int(limit),
                "include_archives": bool(include_archives),
            },
        )
        return list(res.get("messages", []))

    def rotate_messages(
        self,
        threshold_rows: Optional[int] = None,
        force: bool = False,
        note: str = "",
    ) -> Dict[str, Any]:
        return self._rpc(
            "rotate_messages",
            {
                "threshold_rows": threshold_rows,
                "force": bool(force),
                "note": note,
            },
        )

    def list_archives(self) -> List[Dict[str, Any]]:
        res = self._rpc("list_archives", {})
        return list(res.get("archives", []))

    def spawn_project_doc(
        self,
        project: str,
        title: Optional[str] = None,
        tabs: Optional[List[str]] = None,
        created_by: str = "",
        note: str = "",
    ) -> Dict[str, Any]:
        return self._rpc(
            "spawn_project_doc",
            {
                "project": project,
                "title": title or f"SheetDoc Mesh — {project}",
                "tabs": tabs or [],
                "created_by": created_by,
                "note": note,
            },
        )

    def list_project_docs(self) -> List[Dict[str, Any]]:
        res = self._rpc("list_project_docs", {})
        return list(res.get("docs", []))

    def capacity_status(self) -> Dict[str, Any]:
        return self._rpc("capacity_status", {})

    def doc_list_tabs(self, doc_id: Optional[str] = None) -> List[Dict[str, Any]]:
        res = self._rpc("doc_list_tabs", {"doc_id": doc_id or self.default_doc_id})
        return list(res.get("tabs", []))

    def doc_read(
        self,
        tab_id: Optional[str] = None,
        tab_title: Optional[str] = None,
        doc_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        return self._rpc(
            "doc_read",
            {
                "doc_id": doc_id or self.default_doc_id,
                "tab_id": tab_id or "",
                "tab_title": tab_title or "",
            },
        )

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
        return self._rpc(
            "doc_write",
            {
                "doc_id": doc_id or self.default_doc_id,
                "tab_id": tab_id or "",
                "tab_title": tab_title or "",
                "agent_id": agent_id,
                "task_id": task_id or "",
                "epoch": epoch,
                "mode": mode,
                "content_markdown": content_markdown,
            },
        )
