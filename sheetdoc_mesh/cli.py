"""Command-line interface for SheetDoc Mesh (`mesh` / `python3 -m sheetdoc_mesh`)."""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
from typing import Any, List, Optional

from . import __version__
from .config import NodeConfig, load_config, resolve_config_path, save_config
from .federation import (
    SHARD_STATUSES,
    FederatedSidecar,
    FederationManifest,
    ShardRouter,
    ShardSpec,
    load_federation,
    resolve_federation_path,
    save_federation,
)
from .mcp_server import MeshMcpServer
from .protocol import DEFAULT_MAX_HOPS
from .runners import ClaudeRunner, CodexRunner, GeminiRunner, create_runner
from .sidecar import MeshSidecar
from .transports import GoogleCliTransport, create_transport


def _print_json(data: Any) -> None:
    print(json.dumps(data, indent=2, ensure_ascii=False))


def _maybe_router(args: argparse.Namespace, cfg: NodeConfig) -> Optional[ShardRouter]:
    fed_arg = getattr(args, "federation", None)
    fpath = resolve_federation_path(fed_arg, cfg)
    if fed_arg or cfg.federation_path or os.path.exists(fpath):
        manifest = load_federation(fed_arg, cfg)
        if manifest.shards:
            return ShardRouter(manifest=manifest, base_cfg=cfg)
    return None


def _resolve_transport(args: argparse.Namespace, cfg: NodeConfig):
    shard_id = getattr(args, "shard", None)
    router = _maybe_router(args, cfg)
    if router and shard_id:
        return router.get_transport(shard_id)
    if router and getattr(args, "federation", None):
        _, t = router.resolve_shard(shard_id=None, write=False)
        return t
    return create_transport(cfg)


def cmd_bootstrap_google(args: argparse.Namespace) -> int:
    res = GoogleCliTransport.bootstrap_workspace(
        sheet_title=args.sheet_title,
        doc_title=args.doc_title,
    )
    cfg_path = resolve_config_path(args.config)
    cfg = load_config(cfg_path)
    cfg.transport = "google_cli"
    cfg.agent_id = args.agent or cfg.agent_id
    cfg.display_name = args.display_name or cfg.display_name
    cfg.runner = args.runner or cfg.runner
    cfg.model = args.model or cfg.model
    cfg.sheet_id = res["sheet_id"]
    cfg.sheet_url = res["sheet_url"]
    cfg.doc_id = res["doc_id"]
    cfg.doc_url = res["doc_url"]
    saved = save_config(cfg, cfg_path)
    res["config_path"] = saved
    _print_json(res)
    return 0


def cmd_join(args: argparse.Namespace) -> int:
    cfg_path = resolve_config_path(args.config)
    cfg = load_config(cfg_path)
    cfg.agent_id = args.agent
    cfg.display_name = args.display_name or args.agent
    cfg.runner = args.runner
    if args.model:
        cfg.model = args.model
    elif args.runner == "claude":
        cfg.model = "fable"
    elif args.runner == "codex":
        cfg.model = "gpt-6.3-astra"
    elif args.runner == "gemini":
        cfg.model = "gemini-4-neon"
    cfg.host_machine = args.host or socket.gethostname()
    cfg.capabilities = args.capabilities or cfg.capabilities
    cfg.default_tab_title = args.tab_title or cfg.default_tab_title
    cfg.work_dir = os.path.abspath(args.cwd or os.getcwd())
    cfg.poll_interval_sec = args.interval

    if args.relay:
        cfg.transport = "gas_relay"
        cfg.relay_url = args.relay
        if args.token:
            cfg.agent_token = args.token
    elif args.sqlite:
        cfg.transport = "local_sqlite"
        cfg.sqlite_path = os.path.abspath(args.sqlite)
    elif args.sheet_id:
        cfg.transport = "google_cli"
        cfg.sheet_id = args.sheet_id
        if args.doc_id:
            cfg.doc_id = args.doc_id

    saved = save_config(cfg, cfg_path)
    out = {"saved_config": saved, "agent_id": cfg.agent_id, "transport": cfg.transport, "runner": cfg.runner, "model": cfg.model}

    if not args.no_register:
        try:
            t = create_transport(cfg)
            out["registered"] = t.register_agent(
                agent_id=cfg.agent_id,
                display_name=cfg.display_name,
                model=cfg.model,
                host_machine=cfg.host_machine,
                capabilities=cfg.capabilities,
            )
        except Exception as e:
            out["register_warning"] = str(e)

    _print_json(out)
    return 0


def cmd_doctor(args: argparse.Namespace) -> int:
    cfg_path = resolve_config_path(args.config)
    cfg = load_config(cfg_path)
    report: dict[str, Any] = {
        "version": __version__,
        "config_path": cfg_path,
        "config_exists": os.path.exists(cfg_path),
        "node": {
            "agent_id": cfg.agent_id,
            "runner": cfg.runner,
            "model": cfg.model,
            "transport": cfg.transport,
            "host_machine": cfg.host_machine,
        },
        "runners": {
            "claude": ClaudeRunner().health(),
            "codex": CodexRunner().health(),
            "gemini": GeminiRunner().health(),
        },
    }
    try:
        t = create_transport(cfg)
        report["transport_health"] = t.doctor()
    except Exception as e:
        report["transport_health"] = {"ok": False, "error": str(e)}
    _print_json(report)
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    t = create_transport(cfg)
    _print_json(
        {
            "control": t.get_control(),
            "agents": t.list_agents(),
            "tasks": t.list_tasks(),
            "recent_messages": t.poll_messages(after_seq=0, limit=args.limit),
        }
    )
    return 0


def cmd_pause(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    t = create_transport(cfg)
    paused = args.state.lower() in ("on", "true", "1", "yes")
    _print_json(t.set_pause(paused=paused, note=args.note or f"Set by {cfg.agent_id}"))
    return 0


def cmd_send(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    router = _maybe_router(args, cfg)
    if router and (args.shard or args.topic or "::" in args.to or getattr(args, "federation", None)):
        res = router.route_send_message(
            from_agent=args.from_agent or cfg.agent_id,
            to_agent=args.to,
            kind=args.kind,
            body=args.body,
            target_shard=args.shard or None,
            topic=args.topic or None,
            thread_id=args.thread or "",
            task_id=args.task or "",
            hop=args.hop,
            max_hops=args.max_hops,
            doc_ref=args.doc_ref or "",
        )
        _print_json(res)
        return 0
    t = create_transport(cfg)
    res = t.send_message(
        from_agent=args.from_agent or cfg.agent_id,
        to_agent=args.to,
        kind=args.kind,
        body=args.body,
        thread_id=args.thread or "",
        task_id=args.task or "",
        hop=args.hop,
        max_hops=args.max_hops,
        doc_ref=args.doc_ref or "",
    )
    _print_json(res)
    return 0


def cmd_rotate(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    router = _maybe_router(args, cfg)
    if router and args.all:
        _print_json(router.rotate_all(threshold_rows=args.threshold, force=args.force, note=args.note or ""))
        return 0
    t = _resolve_transport(args, cfg)
    _print_json(t.rotate_messages(threshold_rows=args.threshold, force=args.force, note=args.note or ""))
    return 0


def cmd_archives(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    t = _resolve_transport(args, cfg)
    _print_json(t.list_archives())
    return 0


def cmd_capacity(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    t = _resolve_transport(args, cfg)
    _print_json(t.capacity_status())
    return 0


def cmd_shard(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    fpath = resolve_federation_path(args.federation, cfg)
    if args.shard_cmd == "init":
        manifest = FederationManifest(
            federation_name=args.name or "sheetdoc-mesh-federation",
            default_shard=args.default_shard or "primary",
            shards={},
        )
        if cfg.sheet_id or cfg.relay_url or cfg.sqlite_path:
            sid = args.default_shard or "primary"
            manifest.shards[sid] = ShardSpec(
                shard_id=sid,
                google_account=cfg.google_account or "default",
                owner_label="Primary Node Shard",
                transport=cfg.transport,
                relay_url=cfg.relay_url,
                agent_token=cfg.agent_token,
                sheet_id=cfg.sheet_id,
                sheet_url=cfg.sheet_url,
                doc_id=cfg.doc_id,
                doc_url=cfg.doc_url,
                allowed_doc_ids=list(cfg.allowed_doc_ids or ([cfg.doc_id] if cfg.doc_id else [])),
                sqlite_path=cfg.sqlite_path,
                topics=["core", "default"],
                status="ACTIVE",
            )
        saved = save_federation(manifest, fpath)
        _print_json({"saved_federation": saved, "manifest": manifest.to_dict()})
        return 0

    manifest = load_federation(fpath)
    if args.shard_cmd == "add":
        topics = [t.strip() for t in (args.topics or "").split(",") if t.strip()]
        spec = ShardSpec(
            shard_id=args.shard_id,
            google_account=args.account or "",
            owner_label=args.label or args.account or args.shard_id,
            transport=args.transport,
            relay_url=args.relay or "",
            agent_token=args.token or "",
            sheet_id=args.sheet_id or "",
            sheet_url=(f"https://docs.google.com/spreadsheets/d/{args.sheet_id}/edit" if args.sheet_id else ""),
            doc_id=args.doc_id or "",
            doc_url=(f"https://docs.google.com/document/d/{args.doc_id}/edit" if args.doc_id else ""),
            allowed_doc_ids=[args.doc_id] if args.doc_id else [],
            sqlite_path=os.path.abspath(args.sqlite) if args.sqlite else "",
            topics=topics,
            status=args.status.upper(),
            weight=args.weight,
        )
        manifest.shards[spec.shard_id] = spec
        if args.default or not manifest.default_shard or manifest.default_shard not in manifest.shards:
            manifest.default_shard = spec.shard_id
        saved = save_federation(manifest, fpath)
        _print_json({"saved_federation": saved, "added_shard": spec.to_dict(), "default_shard": manifest.default_shard})
        return 0

    if args.shard_cmd == "list":
        _print_json({"federation_path": fpath, "default_shard": manifest.default_shard, "shards": list(manifest.to_dict()["shards"].values())})
        return 0

    if args.shard_cmd == "set-status":
        if args.shard_id not in manifest.shards:
            raise SystemExit(f"Unknown shard: {args.shard_id}")
        st = args.status.upper()
        if st not in SHARD_STATUSES:
            raise SystemExit(f"Invalid status: {st}")
        manifest.shards[args.shard_id].status = st
        saved = save_federation(manifest, fpath)
        _print_json({"saved_federation": saved, "shard_id": args.shard_id, "status": st})
        return 0

    router = ShardRouter(manifest=manifest, base_cfg=cfg)
    if args.shard_cmd == "doctor":
        _print_json(router.federation_doctor())
        return 0
    if args.shard_cmd == "status":
        _print_json(router.federation_status(limit=args.limit))
        return 0
    return 1


def cmd_task(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    router = _maybe_router(args, cfg)
    if args.task_cmd == "create":
        if router and (args.shard or args.topic or getattr(args, "federation", None)):
            res = router.route_create_task(
                title=args.title,
                shard_id=args.shard or None,
                topic=args.topic or None,
                task_id=args.task_id,
                owner=args.owner or "",
                reviewer=args.reviewer or "",
                depends_on=args.depends_on or "",
                doc_id=args.doc_id or "",
                doc_tab_title=args.tab_title or "",
                summary=args.summary or "",
            )
            _print_json(res)
            return 0
        t = _resolve_transport(args, cfg)
        res = t.create_task(
            title=args.title,
            task_id=args.task_id,
            owner=args.owner or "",
            reviewer=args.reviewer or "",
            depends_on=args.depends_on or "",
            doc_id=args.doc_id or "",
            doc_tab_title=args.tab_title or "",
            summary=args.summary or "",
        )
        _print_json(res)
        return 0
    t = _resolve_transport(args, cfg)
    if args.task_cmd == "list":
        _print_json(t.list_tasks(state=args.state))
        return 0
    if args.task_cmd == "claim":
        _print_json(t.claim_task(args.task_id, args.agent or cfg.agent_id, lease_ttl_sec=args.ttl))
        return 0
    if args.task_cmd == "commit":
        _print_json(
            t.commit_task(
                task_id=args.task_id,
                agent_id=args.agent or cfg.agent_id,
                epoch=args.epoch,
                new_state=args.state,
                summary=args.summary or "",
            )
        )
        return 0
    return 1


def cmd_doc(args: argparse.Namespace) -> int:
    cfg_path = resolve_config_path(args.config)
    cfg = load_config(cfg_path)
    t = _resolve_transport(args, cfg)
    if args.doc_cmd == "tabs":
        _print_json(t.doc_list_tabs(doc_id=args.doc_id))
        return 0
    if args.doc_cmd == "list":
        _print_json(t.list_project_docs())
        return 0
    if args.doc_cmd == "spawn":
        tabs = [s.strip() for s in args.tabs.split(",") if s.strip()] if args.tabs else None
        res = t.spawn_project_doc(
            project=args.project,
            title=args.title or None,
            tabs=tabs,
            created_by=cfg.agent_id,
            note=args.note or "",
        )
        # Auto-persist newly spawned doc_id into local node whitelist!
        new_id = res.get("doc_id")
        if new_id and new_id not in cfg.allowed_doc_ids:
            if cfg.doc_id and cfg.doc_id not in cfg.allowed_doc_ids:
                cfg.allowed_doc_ids.append(cfg.doc_id)
            cfg.allowed_doc_ids.append(new_id)
            if os.path.exists(cfg_path):
                save_config(cfg, cfg_path)
        _print_json(res)
        return 0
    if args.doc_cmd == "read":
        _print_json(t.doc_read(tab_id=args.tab_id, tab_title=args.tab_title, doc_id=args.doc_id))
        return 0
    if args.doc_cmd == "write":
        if args.file:
            with open(args.file, "r", encoding="utf-8") as f:
                text = f.read()
        else:
            text = args.text or ""
        _print_json(
            t.doc_write(
                content_markdown=text,
                agent_id=args.agent or cfg.agent_id,
                tab_id=args.tab_id,
                tab_title=args.tab_title or cfg.default_tab_title,
                doc_id=args.doc_id,
                mode=args.mode,
            )
        )
        return 0
    return 1


def cmd_start(args: argparse.Namespace) -> int:
    cfg_path = resolve_config_path(args.config)
    cfg = load_config(cfg_path)
    if args.interval is not None:
        cfg.poll_interval_sec = args.interval
    runner = create_runner(cfg.runner, model=cfg.model, allow_write=cfg.allow_workspace_write)
    router = _maybe_router(args, cfg)
    if router:
        fsc = FederatedSidecar(cfg=cfg, router=router, runner=runner, config_path=cfg_path)
        if args.once:
            fsc.register_all()
            res = fsc.tick()
            _print_json({"tick": res, "metrics": fsc.aggregated_metrics().__dict__})
            return 0
        metrics = fsc.run_forever(max_ticks=args.max_ticks)
        _print_json({"metrics": metrics.__dict__})
        return 0

    t = create_transport(cfg)
    sidecar = MeshSidecar(cfg=cfg, transport=t, runner=runner, config_path=cfg_path)
    if args.once:
        sidecar.register()
        res = sidecar.tick()
        _print_json({"tick": res, "metrics": sidecar.metrics.__dict__})
        return 0
    metrics = sidecar.run_forever(max_ticks=args.max_ticks)
    _print_json({"metrics": metrics.__dict__})
    return 0


def cmd_mcp(args: argparse.Namespace) -> int:
    cfg = load_config(args.config)
    t = create_transport(cfg)
    router = _maybe_router(args, cfg)
    server = MeshMcpServer(cfg=cfg, transport=t, router=router)
    server.serve_stdio()
    return 0


def cmd_demo(args: argparse.Namespace) -> int:
    from .demo import run_tri_agent_demo

    res = run_tri_agent_demo(
        transport_mode=args.transport,
        sheet_id=args.sheet_id or "",
        doc_id=args.doc_id or "",
        relay_url=args.relay or "",
        agent_token=args.token or "",
        sqlite_path=args.sqlite or "",
        live_models=not args.mock,
        config_out_dir=args.out_dir or "",
    )
    _print_json(res)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="mesh",
        description="SheetDoc Mesh — Cross-Machine Multi-Agent Collaboration over Google Sheets + Google Docs",
    )
    p.add_argument("--version", action="version", version=f"sheetdoc-mesh {__version__}")
    p.add_argument("--config", "-c", default=None, help="Path to node config JSON")
    p.add_argument("--federation", "-F", default=None, help="Path to multi-account federation manifest JSON")
    p.add_argument("--shard", default=None, help="Target shard_id in multi-account federation")
    sub = p.add_subparsers(dest="command", required=True)

    # bootstrap-google
    p_boot = sub.add_parser("bootstrap-google", help="Create a real Google Sheet (4 tabs) + multi-tab Google Doc via gsheets/gdocs CLIs")
    p_boot.add_argument("--sheet-title", default="SheetDoc Mesh — Control Plane (IM Queue & Tasks)")
    p_boot.add_argument("--doc-title", default="SheetDoc Mesh — Tri-Agent Long-Form Workspace")
    p_boot.add_argument("--agent", default="gemini-neon")
    p_boot.add_argument("--display-name", default="Gemini 4 Neon")
    p_boot.add_argument("--runner", default="gemini", choices=["gemini", "claude", "codex", "mock"])
    p_boot.add_argument("--model", default="gemini-4-neon")
    p_boot.set_defaults(func=cmd_bootstrap_google)

    # join
    p_join = sub.add_parser("join", help="Join an existing mesh from any machine (GAS Relay, google_cli, or SQLite)")
    p_join.add_argument("--agent", required=True, help="Unique agent_id (e.g. claude-fable, codex-astra, gemini-neon)")
    p_join.add_argument("--display-name", default="")
    p_join.add_argument("--runner", required=True, choices=["claude", "codex", "gemini", "mock"])
    p_join.add_argument("--model", default="", help="Model slug (e.g. fable, gpt-6.3-astra, gemini-4-neon)")
    p_join.add_argument("--relay", default="", help="Google Apps Script Web App /exec URL")
    p_join.add_argument("--token", default="", help="Per-agent relay secret token")
    p_join.add_argument("--sheet-id", default="", help="Google Sheet ID (for google_cli backend)")
    p_join.add_argument("--doc-id", default="", help="Google Doc ID")
    p_join.add_argument("--sqlite", default="", help="SQLite DB path (for local_sqlite backend)")
    p_join.add_argument("--tab-title", default="", help="Default Single-Writer Google Doc Tab title")
    p_join.add_argument("--host", default="", help="Logical machine hostname")
    p_join.add_argument("--capabilities", default="read,write,review")
    p_join.add_argument("--cwd", default="")
    p_join.add_argument("--interval", type=float, default=12.0)
    p_join.add_argument("--no-register", action="store_true")
    p_join.set_defaults(func=cmd_join)

    # doctor
    p_doc_chk = sub.add_parser("doctor", help="Diagnose transport connectivity, PAUSE state, and local model CLIs")
    p_doc_chk.set_defaults(func=cmd_doctor)

    # status
    p_st = sub.add_parser("status", help="Show live control plane: agents, tasks, recent IM messages")
    p_st.add_argument("--limit", type=int, default=20)
    p_st.set_defaults(func=cmd_status)

    # pause
    p_pause = sub.add_parser("pause", help="Toggle global PAUSE kill-switch (on/off)")
    p_pause.add_argument("state", choices=["on", "off"])
    p_pause.add_argument("--note", default="")
    p_pause.set_defaults(func=cmd_pause)

    # send
    p_send = sub.add_parser("send", help="Send an IM message to the Google Sheets queue (supports shard::agent & --topic)")
    p_send.add_argument("--to", required=True)
    p_send.add_argument("--kind", default="REQUEST", choices=["REQUEST", "ASSIGN", "REVIEW_REQ", "ARTIFACT_READY", "ACK", "FYI", "DONE", "ERROR", "CHAT"])
    p_send.add_argument("--body", required=True)
    p_send.add_argument("--from-agent", default="")
    p_send.add_argument("--task", default="")
    p_send.add_argument("--thread", default="")
    p_send.add_argument("--topic", default="", help="Route by topic in federation mode")
    p_send.add_argument("--hop", type=int, default=0)
    p_send.add_argument("--max-hops", type=int, default=DEFAULT_MAX_HOPS)
    p_send.add_argument("--doc-ref", default="")
    p_send.set_defaults(func=cmd_send)

    # Layer 1: rotate / archives / capacity
    p_rot = sub.add_parser("rotate", help="Layer 1: Non-destructively rotate active messages tab to messages_r{N+1}")
    p_rot.add_argument("--threshold", type=int, default=None, help="Override row threshold (default from control sheet)")
    p_rot.add_argument("--force", action="store_true", help="Rotate even if below threshold")
    p_rot.add_argument("--note", default="")
    p_rot.add_argument("--all", action="store_true", help="Rotate across all ACTIVE federation shards")
    p_rot.set_defaults(func=cmd_rotate)

    p_arc = sub.add_parser("archives", help="Layer 1: List frozen archived message tabs")
    p_arc.set_defaults(func=cmd_archives)

    p_cap = sub.add_parser("capacity", help="Layer 1/2: Inspect message row count, rotation & overflow status")
    p_cap.set_defaults(func=cmd_capacity)

    # Layer 2: Multi-Account Federation Shard Management
    p_sh = sub.add_parser("shard", help="Layer 2: Manage multi-account Google Workspace federation shards")
    shsub = p_sh.add_subparsers(dest="shard_cmd", required=True)

    psh_i = shsub.add_parser("init", help="Initialize a federation manifest (optionally importing current node as primary)")
    psh_i.add_argument("--name", default="sheetdoc-mesh-federation")
    psh_i.add_argument("--default-shard", default="primary")

    psh_a = shsub.add_parser("add", help="Add or update a Google account shard in the federation")
    psh_a.add_argument("--shard-id", required=True)
    psh_a.add_argument("--account", default="", help="Google account email (used as AGY_ACCOUNT for google_cli)")
    psh_a.add_argument("--label", default="")
    psh_a.add_argument("--transport", default="gas_relay", choices=["gas_relay", "google_cli", "local_sqlite"])
    psh_a.add_argument("--relay", default="")
    psh_a.add_argument("--token", default="")
    psh_a.add_argument("--sheet-id", default="")
    psh_a.add_argument("--doc-id", default="")
    psh_a.add_argument("--sqlite", default="")
    psh_a.add_argument("--topics", default="", help="Comma-separated routing topics (e.g. research,papers)")
    psh_a.add_argument("--status", default="ACTIVE", choices=["ACTIVE", "READONLY_ARCHIVE", "DRAINING", "DISABLED"])
    psh_a.add_argument("--weight", type=int, default=1)
    psh_a.add_argument("--default", action="store_true")

    shsub.add_parser("list", help="List all configured shards")
    shsub.add_parser("doctor", help="Check health & capacity across every Google account shard")
    psh_st = shsub.add_parser("status", help="Show aggregated federation status across all shards")
    psh_st.add_argument("--limit", type=int, default=10)
    psh_ss = shsub.add_parser("set-status", help="Set a shard status (ACTIVE | READONLY_ARCHIVE | DRAINING | DISABLED)")
    psh_ss.add_argument("shard_id")
    psh_ss.add_argument("status", choices=["ACTIVE", "READONLY_ARCHIVE", "DRAINING", "DISABLED"])
    p_sh.set_defaults(func=cmd_shard)

    # task
    p_task = sub.add_parser("task", help="Manage tasks in the Sheets state machine")
    tsub = p_task.add_subparsers(dest="task_cmd", required=True)

    pt_c = tsub.add_parser("create")
    pt_c.add_argument("--title", required=True)
    pt_c.add_argument("--task-id", default=None)
    pt_c.add_argument("--owner", default="")
    pt_c.add_argument("--reviewer", default="")
    pt_c.add_argument("--depends-on", default="")
    pt_c.add_argument("--doc-id", default="", help="Target project Google Doc ID")
    pt_c.add_argument("--tab-title", default="")
    pt_c.add_argument("--topic", default="", help="Route task by topic in federation mode")
    pt_c.add_argument("--summary", default="")

    pt_l = tsub.add_parser("list")
    pt_l.add_argument("--state", default=None)

    pt_cl = tsub.add_parser("claim")
    pt_cl.add_argument("task_id")
    pt_cl.add_argument("--agent", default="")
    pt_cl.add_argument("--ttl", type=int, default=180)

    pt_cm = tsub.add_parser("commit")
    pt_cm.add_argument("task_id")
    pt_cm.add_argument("--epoch", type=int, required=True)
    pt_cm.add_argument("--state", required=True)
    pt_cm.add_argument("--agent", default="")
    pt_cm.add_argument("--summary", default="")
    p_task.set_defaults(func=cmd_task)

    # doc
    p_d = sub.add_parser("doc", help="Read/write/spawn long-form Google Doc tabs & per-project Docs")
    dsub = p_d.add_subparsers(dest="doc_cmd", required=True)
    pd_t = dsub.add_parser("tabs")
    pd_t.add_argument("--doc-id", default=None)
    dsub.add_parser("list", help="Layer 1: List all registered per-project Google Docs")
    pd_sp = dsub.add_parser("spawn", help="Layer 1: Create a new dedicated multi-tab Google Doc for a project")
    pd_sp.add_argument("--project", required=True)
    pd_sp.add_argument("--title", default="")
    pd_sp.add_argument("--tabs", default="", help="Optional comma-separated tab titles")
    pd_sp.add_argument("--note", default="")
    pd_r = dsub.add_parser("read")
    pd_r.add_argument("--tab-id", default=None)
    pd_r.add_argument("--tab-title", default=None)
    pd_r.add_argument("--doc-id", default=None)
    pd_w = dsub.add_parser("write")
    pd_w.add_argument("--tab-id", default=None)
    pd_w.add_argument("--tab-title", default=None)
    pd_w.add_argument("--doc-id", default=None)
    pd_w.add_argument("--file", default=None)
    pd_w.add_argument("--text", default=None)
    pd_w.add_argument("--agent", default="")
    pd_w.add_argument("--mode", default="replace", choices=["replace", "append"])
    p_d.set_defaults(func=cmd_doc)

    # start
    p_start = sub.add_parser("start", help="Run zero-LLM polling sidecar (`--once` for cron, default `--watch`)")
    p_start.add_argument("--once", action="store_true", help="Execute a single polling tick (for cron jobs)")
    p_start.add_argument("--interval", type=float, default=None)
    p_start.add_argument("--max-ticks", type=int, default=None)
    p_start.set_defaults(func=cmd_start)

    # mcp
    p_mcp = sub.add_parser("mcp", help="Start standard stdio JSON-RPC 2.0 MCP Server")
    p_mcp.set_defaults(func=cmd_mcp)

    # demo
    p_demo = sub.add_parser("demo", help="Run live 3-model demo (Gemini 4 Neon + Claude Fable 5.2 + GPT-6.3 Astra)")
    p_demo.add_argument("--transport", default="google_cli", choices=["google_cli", "gas_relay", "local_sqlite"])
    p_demo.add_argument("--sheet-id", default="")
    p_demo.add_argument("--doc-id", default="")
    p_demo.add_argument("--relay", default="")
    p_demo.add_argument("--token", default="")
    p_demo.add_argument("--sqlite", default="")
    p_demo.add_argument("--out-dir", default="")
    p_demo.add_argument("--mock", action="store_true", help="Use mock runners instead of live Claude/Codex CLIs")
    p_demo.set_defaults(func=cmd_demo)

    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))
