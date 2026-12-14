"""Standard MCP Stdio JSON-RPC 2.0 Server for SheetDoc Mesh.

Allows ANY MCP-compatible agent (Antigravity, Claude Code, OpenAI Codex, Cursor, Claude Desktop)
to interactively read/send Sheets IM messages, atomically claim/commit tasks, and read/write
long-form Google Doc tabs without waiting for cron.
"""

from __future__ import annotations

import json
import sys
import threading
from typing import Any, Dict, List, Optional

from .config import NodeConfig
from .transports.base import MeshTransport

MCP_TOOLS: List[Dict[str, Any]] = [
    {
        "name": "mesh_status",
        "description": "Check SheetDoc Mesh connectivity, PAUSE state, agents, tasks, and recent IM messages.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "mesh_poll_messages",
        "description": "Poll IM messages from the shared Google Sheet queue after a given sequence number.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "after_seq": {"type": "integer", "description": "Fetch messages with seq > after_seq (default 0)."},
                "to_agent": {"type": "string", "description": "Optional recipient filter."},
                "limit": {"type": "integer", "description": "Max messages to return (default 20)."},
            },
        },
    },
    {
        "name": "mesh_send_message",
        "description": "Send an IM message into the Google Sheet queue (formula-injection protected, <=2KB body; put long text in Google Docs).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "to_agent": {"type": "string", "description": "Recipient agent_id (e.g. 'claude-fable', 'codex-astra', 'gemini-neon', or '*')."},
                "kind": {
                    "type": "string",
                    "enum": ["REQUEST", "ASSIGN", "REVIEW_REQ", "ARTIFACT_READY", "ACK", "FYI", "DONE", "ERROR", "CHAT"],
                    "description": "Message kind. Only REQUEST/ASSIGN/REVIEW_REQ wake remote LLMs.",
                },
                "body": {"type": "string", "description": "Short IM text (<=2KB)."},
                "task_id": {"type": "string", "description": "Optional related task_id."},
                "thread_id": {"type": "string", "description": "Optional thread_id."},
                "hop": {"type": "integer", "description": "Current hop count (default 0)."},
                "doc_ref": {"type": "string", "description": "Optional Google Doc URL or Tab ID pointer."},
            },
            "required": ["to_agent", "kind", "body"],
        },
    },
    {
        "name": "mesh_create_task",
        "description": "Create a new OPEN task in the Google Sheet `tasks` control table.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "title": {"type": "string"},
                "task_id": {"type": "string"},
                "owner": {"type": "string", "description": "Target owner agent_id or empty for competitive claim."},
                "reviewer": {"type": "string", "description": "Optional reviewer agent_id."},
                "depends_on": {"type": "string", "description": "Comma-separated prerequisite task_ids."},
                "doc_tab_title": {"type": "string", "description": "Dedicated Google Doc tab title for output."},
                "summary": {"type": "string"},
            },
            "required": ["title"],
        },
    },
    {
        "name": "mesh_claim_task",
        "description": "Atomically claim an OPEN/REWORK/REVIEW or lease-expired task, returning a fencing `epoch`.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "lease_ttl_sec": {"type": "integer"},
            },
            "required": ["task_id"],
        },
    },
    {
        "name": "mesh_commit_task",
        "description": "Commit a task state transition using your fencing `epoch`.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "task_id": {"type": "string"},
                "epoch": {"type": "integer"},
                "new_state": {"type": "string", "enum": ["RUNNING", "REVIEW", "REWORK", "DONE", "DEAD", "OPEN"]},
                "summary": {"type": "string"},
                "doc_tab_id": {"type": "string"},
                "doc_tab_title": {"type": "string"},
                "doc_url": {"type": "string"},
            },
            "required": ["task_id", "epoch", "new_state"],
        },
    },
    {
        "name": "mesh_doc_list_tabs",
        "description": "List all tabs in the shared long-form Google Doc workspace.",
        "inputSchema": {
            "type": "object",
            "properties": {"doc_id": {"type": "string"}},
        },
    },
    {
        "name": "mesh_doc_read",
        "description": "Read a specific tab from the shared Google Doc workspace.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "tab_id": {"type": "string"},
                "tab_title": {"type": "string"},
                "doc_id": {"type": "string"},
            },
        },
    },
    {
        "name": "mesh_doc_write",
        "description": "Write long-form Markdown into your dedicated Single-Writer Google Doc Tab.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "content_markdown": {"type": "string"},
                "tab_id": {"type": "string"},
                "tab_title": {"type": "string"},
                "doc_id": {"type": "string"},
                "task_id": {"type": "string"},
                "epoch": {"type": "integer"},
                "mode": {"type": "string", "enum": ["replace", "append"]},
            },
            "required": ["content_markdown"],
        },
    },
    {
        "name": "mesh_rotate_messages",
        "description": "Layer 1: Non-destructively freeze the active messages tab and rotate to messages_r{N+1} without breaking seq order.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "threshold_rows": {"type": "integer"},
                "force": {"type": "boolean"},
                "note": {"type": "string"},
                "shard_id": {"type": "string"},
            },
        },
    },
    {
        "name": "mesh_capacity_status",
        "description": "Layer 1/2: Inspect active message rows, rotation threshold, archives, project Docs, and overflow recommendation.",
        "inputSchema": {
            "type": "object",
            "properties": {"shard_id": {"type": "string"}},
        },
    },
    {
        "name": "mesh_doc_spawn",
        "description": "Layer 1: Create a dedicated multi-tab Google Doc for a project and register it in docs_registry.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "project": {"type": "string"},
                "title": {"type": "string"},
                "tabs": {"type": "array", "items": {"type": "string"}},
                "note": {"type": "string"},
                "shard_id": {"type": "string"},
            },
            "required": ["project"],
        },
    },
    {
        "name": "mesh_federation_status",
        "description": "Layer 2: Inspect all multi-account federation shards, their health, capacity, agents, and tasks.",
        "inputSchema": {
            "type": "object",
            "properties": {"limit": {"type": "integer"}},
        },
    },
]


class MeshMcpServer:
    def __init__(self, cfg: NodeConfig, transport: MeshTransport, router: Optional[Any] = None) -> None:
        self.cfg = cfg
        self.transport = transport
        self.router = router
        self._write_lock = threading.Lock()

    def _pick_transport(self, args: Dict[str, Any]) -> MeshTransport:
        sid = args.get("shard_id")
        if sid and self.router is not None:
            return self.router.get_transport(sid)
        return self.transport

    def _send_rpc(self, msg: Dict[str, Any]) -> None:
        with self._write_lock:
            sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
            sys.stdout.flush()

    def dispatch_tool(self, name: str, args: Dict[str, Any]) -> Any:
        t = self._pick_transport(args)
        if name == "mesh_status":
            return {
                "doctor": t.doctor(),
                "control": t.get_control(),
                "capacity": t.capacity_status(),
                "agents": t.list_agents(),
                "tasks": t.list_tasks(),
                "recent_messages": t.poll_messages(after_seq=0, limit=20),
            }
        if name == "mesh_poll_messages":
            return t.poll_messages(
                after_seq=int(args.get("after_seq", 0)),
                to_agent=args.get("to_agent") or None,
                limit=int(args.get("limit", 20)),
                include_archives=bool(args.get("include_archives", False)),
            )
        if name == "mesh_send_message":
            if self.router is not None and (args.get("shard_id") or args.get("topic") or "::" in str(args.get("to_agent", ""))):
                return self.router.route_send_message(
                    from_agent=self.cfg.agent_id,
                    to_agent=args["to_agent"],
                    kind=args["kind"],
                    body=args["body"],
                    target_shard=args.get("shard_id"),
                    topic=args.get("topic"),
                    thread_id=args.get("thread_id", ""),
                    task_id=args.get("task_id", ""),
                    hop=int(args.get("hop", 0)),
                    doc_ref=args.get("doc_ref", ""),
                )
            return t.send_message(
                from_agent=self.cfg.agent_id,
                to_agent=args["to_agent"],
                kind=args["kind"],
                body=args["body"],
                thread_id=args.get("thread_id", ""),
                task_id=args.get("task_id", ""),
                hop=int(args.get("hop", 0)),
                doc_ref=args.get("doc_ref", ""),
            )
        if name == "mesh_rotate_messages":
            return t.rotate_messages(
                threshold_rows=args.get("threshold_rows"),
                force=bool(args.get("force", False)),
                note=args.get("note", ""),
            )
        if name == "mesh_capacity_status":
            return t.capacity_status()
        if name == "mesh_doc_spawn":
            return t.spawn_project_doc(
                project=args["project"],
                title=args.get("title"),
                tabs=args.get("tabs"),
                created_by=self.cfg.agent_id,
                note=args.get("note", ""),
            )
        if name == "mesh_federation_status":
            if self.router is None:
                return {"federated": False, "capacity": t.capacity_status(), "doctor": t.doctor()}
            return self.router.federation_status(limit=int(args.get("limit", 10)))
        if name == "mesh_create_task":
            return t.create_task(
                title=args["title"],
                task_id=args.get("task_id"),
                owner=args.get("owner", ""),
                reviewer=args.get("reviewer", ""),
                depends_on=args.get("depends_on", ""),
                doc_tab_title=args.get("doc_tab_title", ""),
                summary=args.get("summary", ""),
            )
        if name == "mesh_claim_task":
            return t.claim_task(
                task_id=args["task_id"],
                agent_id=self.cfg.agent_id,
                lease_ttl_sec=int(args.get("lease_ttl_sec", self.cfg.lease_ttl_sec)),
            )
        if name == "mesh_commit_task":
            return t.commit_task(
                task_id=args["task_id"],
                agent_id=self.cfg.agent_id,
                epoch=int(args["epoch"]),
                new_state=args["new_state"],
                summary=args.get("summary", ""),
                doc_tab_id=args.get("doc_tab_id"),
                doc_tab_title=args.get("doc_tab_title"),
                doc_url=args.get("doc_url"),
            )
        if name == "mesh_doc_list_tabs":
            return t.doc_list_tabs(doc_id=args.get("doc_id"))
        if name == "mesh_doc_read":
            return t.doc_read(
                tab_id=args.get("tab_id"),
                tab_title=args.get("tab_title"),
                doc_id=args.get("doc_id"),
            )
        if name == "mesh_doc_write":
            return t.doc_write(
                content_markdown=args["content_markdown"],
                agent_id=self.cfg.agent_id,
                tab_id=args.get("tab_id"),
                tab_title=args.get("tab_title") or self.cfg.default_tab_title,
                doc_id=args.get("doc_id"),
                task_id=args.get("task_id"),
                epoch=args.get("epoch"),
                mode=args.get("mode", "replace"),
            )
        raise KeyError(f"Unknown MCP tool: {name}")

    def handle_request(self, req: Dict[str, Any]) -> None:
        method = req.get("method", "")
        msg_id = req.get("id")
        params = req.get("params") or {}
        if msg_id is None:
            return

        if method == "initialize":
            client_proto = params.get("protocolVersion", "2025-03-26")
            self._send_rpc(
                {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "protocolVersion": client_proto,
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "google-sheet-as-mcp", "version": "0.1.0"},
                    },
                }
            )
        elif method == "ping":
            self._send_rpc({"jsonrpc": "2.0", "id": msg_id, "result": {}})
        elif method == "tools/list":
            self._send_rpc({"jsonrpc": "2.0", "id": msg_id, "result": {"tools": MCP_TOOLS}})
        elif method == "tools/call":
            tname = params.get("name", "")
            args = params.get("arguments") or {}
            try:
                out = self.dispatch_tool(tname, args)
                self._send_rpc(
                    {
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "result": {
                            "content": [{"type": "text", "text": json.dumps(out, indent=2, ensure_ascii=False)}]
                        },
                    }
                )
            except KeyError as e:
                self._send_rpc(
                    {"jsonrpc": "2.0", "id": msg_id, "error": {"code": -32601, "message": str(e)}}
                )
            except Exception as e:
                self._send_rpc(
                    {
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "result": {"content": [{"type": "text", "text": f"Error: {e}"}], "isError": True},
                    }
                )
        else:
            self._send_rpc(
                {"jsonrpc": "2.0", "id": msg_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}
            )

    def serve_stdio(self) -> None:
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except json.JSONDecodeError:
                continue
            # Dispatch tools/call asynchronously so slow calls never block ping/status
            if req.get("method") == "tools/call":
                t = threading.Thread(target=self.handle_request, args=(req,), daemon=True)
                t.start()
            else:
                self.handle_request(req)
