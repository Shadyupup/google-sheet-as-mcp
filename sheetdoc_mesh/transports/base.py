"""Abstract base Transport interface (9 core primitives agreed by Tri-Agent Council)."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional


class TransportError(RuntimeError):
    """Base error for transport failures."""


class MeshPausedError(TransportError):
    """Raised when the global PAUSE kill-switch is enabled in the control sheet."""


class ClaimConflictError(TransportError):
    """Raised when an atomic task claim loses a race or task is not claimable."""


class FencingError(TransportError):
    """Raised when a stale owner/epoch attempts to renew, commit, or write a tab."""


class MeshTransport(ABC):
    """Unified interface hiding GAS Relay, Google Workspace CLIs, and local SQLite."""

    @abstractmethod
    def doctor(self) -> Dict[str, Any]:
        """Verify connectivity, auth, pause state, and workspace readiness."""

    @abstractmethod
    def get_control(self) -> Dict[str, str]:
        """Read the `control` key-value configuration (including `PAUSE`)."""

    @abstractmethod
    def set_pause(self, paused: bool, note: str = "") -> Dict[str, Any]:
        """Toggle the global `PAUSE` kill-switch."""

    @abstractmethod
    def register_agent(
        self,
        agent_id: str,
        display_name: str,
        model: str,
        host_machine: str,
        capabilities: str = "read,write,review",
    ) -> Dict[str, Any]:
        """Register or upsert this node in the `agents` table."""

    @abstractmethod
    def heartbeat(
        self,
        agent_id: str,
        status: str = "ONLINE",
        cursor_seq: Optional[int] = None,
        active_task: str = "",
    ) -> Dict[str, Any]:
        """Update agent heartbeat timestamp, status, and cursor."""

    @abstractmethod
    def list_agents(self) -> List[Dict[str, Any]]:
        """List all registered agents."""

    @abstractmethod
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
        """Create a new OPEN task in the `tasks` sheet."""

    @abstractmethod
    def list_tasks(self, state: Optional[str] = None) -> List[Dict[str, Any]]:
        """Return tasks (optionally filtered by state)."""

    @abstractmethod
    def claim_task(
        self,
        task_id: str,
        agent_id: str,
        lease_ttl_sec: int = 180,
    ) -> Dict[str, Any]:
        """Atomically claim a task (CAS). Returns updated task with new `epoch`.

        Raises ClaimConflictError if another agent holds a valid lease or state disallows claim.
        Raises MeshPausedError if global PAUSE is TRUE.
        """

    @abstractmethod
    def renew_lease(
        self,
        task_id: str,
        agent_id: str,
        epoch: int,
        lease_ttl_sec: int = 180,
        state: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Extend lease for `(task_id, agent_id, epoch)`. Raises FencingError on mismatch."""

    @abstractmethod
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
        """Atomically advance task state verifying `(agent_id, epoch)` fencing token."""

    @abstractmethod
    def send_message(
        self,
        from_agent: str,
        to_agent: str,
        kind: str,
        body: str,
        thread_id: str = "",
        task_id: str = "",
        hop: int = 0,
        max_hops: int = 6,
        doc_ref: str = "",
        msg_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Append a message to the `messages` log (idempotent by msg_id)."""

    @abstractmethod
    def poll_messages(
        self,
        after_seq: int = 0,
        to_agent: Optional[str] = None,
        limit: int = 50,
        include_archives: bool = False,
    ) -> List[Dict[str, Any]]:
        """Fetch messages with `seq > after_seq` (zero LLM cost)."""

    # ------------------------------------------------------------------
    # Layer 1 Extensions: Non-Destructive Rotation & Per-Project Doc Sharding
    # ------------------------------------------------------------------

    def rotate_messages(
        self,
        threshold_rows: Optional[int] = None,
        force: bool = False,
        note: str = "",
    ) -> Dict[str, Any]:
        """Non-destructively freeze the active messages tab and switch to `messages_r{N+1}`."""
        raise NotImplementedError(f"{self.__class__.__name__} does not implement rotate_messages")

    def list_archives(self) -> List[Dict[str, Any]]:
        """List frozen archived message generations."""
        return []

    def spawn_project_doc(
        self,
        project: str,
        title: Optional[str] = None,
        tabs: Optional[List[str]] = None,
        created_by: str = "",
        note: str = "",
    ) -> Dict[str, Any]:
        """Allocate a dedicated multi-tab Google Doc for a project and register it."""
        raise NotImplementedError(f"{self.__class__.__name__} does not implement spawn_project_doc")

    def list_project_docs(self) -> List[Dict[str, Any]]:
        """List registered per-project Google Docs."""
        return []

    def capacity_status(self) -> Dict[str, Any]:
        """Report control-plane and data-plane capacity signals for rotation & federation overflow."""
        ctrl = self.get_control()
        return {
            "paused": str(ctrl.get("PAUSE", "FALSE")).upper() == "TRUE",
            "active_messages_tab": ctrl.get("active_messages_tab", "messages"),
            "messages_generation": int(ctrl.get("messages_generation", "1") or 1),
            "last_seq": int(ctrl.get("last_seq", "0") or 0),
            "archives": len(self.list_archives()),
            "project_docs": len(self.list_project_docs()),
            "recommend_rotate": False,
            "recommend_overflow": False,
        }

    @abstractmethod
    def doc_list_tabs(self, doc_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """List tabs in the workspace Google Doc."""

    @abstractmethod
    def doc_read(
        self,
        tab_id: Optional[str] = None,
        tab_title: Optional[str] = None,
        doc_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Read content from a specific Doc tab."""

    @abstractmethod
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
        """Write long-form markdown/text into a dedicated Doc tab (Single-Writer enforced)."""
