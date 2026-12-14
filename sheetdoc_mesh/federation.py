"""Layer 2: Multi-Account Google Workspace Federation & ShardRouter.

Enables scaling SheetDoc Mesh horizontally across multiple Google accounts / workspaces
(e.g. Personal Account A + Teammate Account B + Research Account C):
- Each Shard owns an independent Google Sheet + Google Doc(s) + quota pool
  (15GB+ Drive, 20M cells/Sheet, independent 30-concurrency GAS Relay or `AGY_ACCOUNT`).
- Supports 4 routing modes:
  1. Explicit shard targeting (`--shard acct-b` or `acct-b::claude-fable`)
  2. Topic / channel affinity (`topics: ["research", "ml"]`)
  3. Consistent hashing by project/thread affinity key
  4. Automatic capacity/pause failover to the next healthy ACTIVE shard
- `FederatedSidecar` polls all mounted ACTIVE shards with independent per-shard cursors
  and zero-LLM idle polling!
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import hashlib
import json
import os
import random
import signal
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from .config import DEFAULT_FEDERATION_PATH, NodeConfig, save_config
from .runners import HostRunner
from .sidecar import MeshSidecar, SidecarMetrics
from .transports import create_transport
from .transports.base import MeshTransport, TransportError

SHARD_STATUSES = {"ACTIVE", "READONLY_ARCHIVE", "DRAINING", "DISABLED"}


def parse_qualified_target(raw: str) -> Tuple[Optional[str], str]:
    """Parse `shard_id::entity` into `(shard_id, entity)`. Plain `entity` returns `(None, entity)`."""
    s = (raw or "").strip()
    if "::" in s:
        shard, rest = s.split("::", 1)
        return (shard.strip() or None), rest.strip()
    return None, s


@dataclass
class ShardSpec:
    shard_id: str
    google_account: str = ""
    owner_label: str = ""
    transport: str = "gas_relay"  # gas_relay | google_cli | local_sqlite
    relay_url: str = ""
    agent_token: str = ""
    sheet_id: str = ""
    sheet_url: str = ""
    doc_id: str = ""
    doc_url: str = ""
    allowed_doc_ids: List[str] = field(default_factory=list)
    sqlite_path: str = ""
    topics: List[str] = field(default_factory=list)
    status: str = "ACTIVE"  # ACTIVE | READONLY_ARCHIVE | DRAINING | DISABLED
    weight: int = 1

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ShardSpec":
        valid = {k: v for k, v in data.items() if k in cls.__dataclass_fields__}
        return cls(**valid)

    def to_node_config(self, base_cfg: NodeConfig, cursor_seq: int = 0) -> NodeConfig:
        allowed = list(dict.fromkeys([d for d in ([self.doc_id] + list(self.allowed_doc_ids)) if d]))
        return NodeConfig(
            agent_id=base_cfg.agent_id,
            display_name=base_cfg.display_name,
            runner=base_cfg.runner,
            model=base_cfg.model,
            host_machine=base_cfg.host_machine,
            capabilities=base_cfg.capabilities,
            work_dir=base_cfg.work_dir,
            transport=self.transport,
            relay_url=self.relay_url,
            agent_token=self.agent_token or base_cfg.agent_token,
            google_account=self.google_account,
            sheet_id=self.sheet_id,
            sheet_url=self.sheet_url,
            doc_id=self.doc_id,
            doc_url=self.doc_url,
            allowed_doc_ids=allowed,
            default_tab_id=base_cfg.default_tab_id,
            default_tab_title=base_cfg.default_tab_title,
            rotate_threshold_rows=base_cfg.rotate_threshold_rows,
            sqlite_path=self.sqlite_path,
            poll_interval_sec=base_cfg.poll_interval_sec,
            max_backoff_sec=base_cfg.max_backoff_sec,
            lease_ttl_sec=base_cfg.lease_ttl_sec,
            runner_timeout_sec=base_cfg.runner_timeout_sec,
            allow_workspace_write=base_cfg.allow_workspace_write,
            cursor_seq=cursor_seq,
        )


@dataclass
class FederationManifest:
    federation_name: str = "sheetdoc-mesh-federation"
    default_shard: str = "primary"
    shards: Dict[str, ShardSpec] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "federation_name": self.federation_name,
            "default_shard": self.default_shard,
            "shards": {sid: spec.to_dict() for sid, spec in self.shards.items()},
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "FederationManifest":
        raw_shards = data.get("shards") or {}
        shards: Dict[str, ShardSpec] = {}
        for sid, sdata in raw_shards.items():
            merged = dict(sdata)
            merged.setdefault("shard_id", sid)
            shards[sid] = ShardSpec.from_dict(merged)
        return cls(
            federation_name=str(data.get("federation_name", "sheetdoc-mesh-federation")),
            default_shard=str(data.get("default_shard", next(iter(shards.keys()), "primary"))),
            shards=shards,
        )


def resolve_federation_path(explicit: Optional[str] = None, cfg: Optional[NodeConfig] = None) -> str:
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    if cfg and cfg.federation_path:
        return os.path.abspath(os.path.expanduser(cfg.federation_path))
    env_p = os.environ.get("SHEETDOC_MESH_FEDERATION")
    if env_p:
        return os.path.abspath(os.path.expanduser(env_p))
    local_f = os.path.join(os.getcwd(), ".sheetdoc-federation.json")
    if os.path.exists(local_f):
        return local_f
    return DEFAULT_FEDERATION_PATH


def load_federation(path: Optional[str] = None, cfg: Optional[NodeConfig] = None) -> FederationManifest:
    fpath = resolve_federation_path(path, cfg)
    if not os.path.exists(fpath):
        return FederationManifest()
    with open(fpath, "r", encoding="utf-8") as f:
        return FederationManifest.from_dict(json.load(f))


def save_federation(manifest: FederationManifest, path: Optional[str] = None, cfg: Optional[NodeConfig] = None) -> str:
    fpath = resolve_federation_path(path, cfg)
    parent = os.path.dirname(fpath)
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = fpath + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(manifest.to_dict(), f, indent=2, ensure_ascii=False)
        f.write("\n")
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, fpath)
    return fpath


class ShardRouter:
    """Routes SheetDoc Mesh operations across multiple Google accounts / shards."""

    def __init__(self, manifest: FederationManifest, base_cfg: NodeConfig) -> None:
        self.manifest = manifest
        self.base_cfg = base_cfg
        self._transports: Dict[str, MeshTransport] = {}

    def list_shards(self) -> List[Dict[str, Any]]:
        return [spec.to_dict() for spec in self.manifest.shards.values()]

    def get_spec(self, shard_id: str) -> ShardSpec:
        if shard_id not in self.manifest.shards:
            raise TransportError(f"Unknown shard_id: '{shard_id}'. Known shards: {sorted(self.manifest.shards.keys())}")
        return self.manifest.shards[shard_id]

    def get_transport(self, shard_id: str) -> MeshTransport:
        if shard_id not in self._transports:
            spec = self.get_spec(shard_id)
            ncfg = spec.to_node_config(self.base_cfg)
            self._transports[shard_id] = create_transport(ncfg)
        return self._transports[shard_id]

    def active_shard_ids(self) -> List[str]:
        return [
            sid
            for sid, spec in self.manifest.shards.items()
            if spec.status.upper() == "ACTIVE"
        ]

    def _is_shard_writable_healthy(self, shard_id: str) -> bool:
        spec = self.get_spec(shard_id)
        if spec.status.upper() != "ACTIVE":
            return False
        try:
            cap = self.get_transport(shard_id).capacity_status()
            if cap.get("paused") or cap.get("recommend_overflow"):
                return False
            return True
        except Exception:
            return False

    def resolve_shard(
        self,
        shard_id: Optional[str] = None,
        topic: Optional[str] = None,
        affinity_key: Optional[str] = None,
        write: bool = True,
        check_overflow: bool = False,
    ) -> Tuple[str, MeshTransport]:
        """Select the target shard by explicit ID, topic, consistent hash, or capacity failover."""
        if not self.manifest.shards:
            raise TransportError("Federation manifest has no configured shards.")

        # 1. Explicit shard targeting
        if shard_id:
            spec = self.get_spec(shard_id)
            if write and spec.status.upper() != "ACTIVE":
                raise TransportError(
                    f"Shard '{shard_id}' is not writable (status={spec.status}). Use an ACTIVE shard."
                )
            return shard_id, self.get_transport(shard_id)

        candidates = self.active_shard_ids() if write else list(self.manifest.shards.keys())
        if not candidates:
            raise TransportError("No ACTIVE shards available in federation.")

        # 2. Topic / channel affinity match
        if topic:
            t_norm = topic.strip().lower()
            topic_matches = [
                sid
                for sid in candidates
                if any(tp.strip().lower() == t_norm for tp in self.manifest.shards[sid].topics)
            ]
            if topic_matches:
                if check_overflow:
                    for sid in topic_matches:
                        if self._is_shard_writable_healthy(sid):
                            return sid, self.get_transport(sid)
                return topic_matches[0], self.get_transport(topic_matches[0])

        # 3. Consistent hash distribution across weighted ACTIVE shards when affinity_key is provided
        if affinity_key and len(candidates) > 1:
            healthy = [sid for sid in candidates if (not check_overflow or self._is_shard_writable_healthy(sid))]
            pool = healthy or candidates
            weighted: List[str] = []
            for sid in sorted(pool):
                w = max(1, int(self.manifest.shards[sid].weight or 1))
                weighted.extend([sid] * w)
            digest = int(hashlib.sha256(affinity_key.encode("utf-8")).hexdigest(), 16)
            chosen = weighted[digest % len(weighted)]
            return chosen, self.get_transport(chosen)

        # 4. Default shard with automatic overflow/pause failover to another Google account shard!
        default_sid = self.manifest.default_shard
        ordered = ([default_sid] if default_sid in candidates else []) + [
            sid for sid in candidates if sid != default_sid
        ]
        if check_overflow:
            for sid in ordered:
                if self._is_shard_writable_healthy(sid):
                    return sid, self.get_transport(sid)
        chosen = ordered[0]
        return chosen, self.get_transport(chosen)

    def route_send_message(
        self,
        from_agent: str,
        to_agent: str,
        kind: str,
        body: str,
        source_shard: Optional[str] = None,
        target_shard: Optional[str] = None,
        topic: Optional[str] = None,
        thread_id: str = "",
        task_id: str = "",
        hop: int = 0,
        max_hops: int = 6,
        doc_ref: str = "",
    ) -> Dict[str, Any]:
        """Deliver an IM message; supports cross-shard addressing (`shard_b::agent`) with audit receipt."""
        parsed_shard, clean_to = parse_qualified_target(to_agent)
        eff_target = target_shard or parsed_shard
        dst_sid, dst_transport = self.resolve_shard(
            shard_id=eff_target,
            topic=topic,
            affinity_key=thread_id or task_id or None,
            write=True,
            check_overflow=not bool(eff_target),
        )
        src_sid = source_shard or self.manifest.default_shard
        qualified_from = f"{src_sid}::{from_agent}" if src_sid != dst_sid else from_agent

        sent = dst_transport.send_message(
            from_agent=qualified_from,
            to_agent=clean_to,
            kind=kind,
            body=body,
            thread_id=thread_id,
            task_id=task_id,
            hop=hop,
            max_hops=max_hops,
            doc_ref=doc_ref,
        )
        result: Dict[str, Any] = {
            "target_shard": dst_sid,
            "target_account": self.manifest.shards[dst_sid].google_account,
            "cross_shard": src_sid != dst_sid,
            "message": sent,
        }

        # Leave a non-waking FYI audit trail on the source shard when bridging across Google accounts
        if src_sid != dst_sid and src_sid in self.manifest.shards and self.manifest.shards[src_sid].status.upper() == "ACTIVE":
            try:
                src_transport = self.get_transport(src_sid)
                receipt = src_transport.send_message(
                    from_agent=from_agent,
                    to_agent=f"{dst_sid}::{clean_to}",
                    kind="FYI",
                    thread_id=sent.get("thread_id", thread_id),
                    task_id=task_id,
                    hop=hop,
                    doc_ref=f"shard://{dst_sid}#seq={sent.get('seq')}",
                    body=f"[Cross-Shard Forwarded -> {dst_sid} ({self.manifest.shards[dst_sid].google_account})] {body[:200]}",
                )
                result["source_audit_receipt"] = receipt
            except Exception as e:
                result["source_audit_warning"] = str(e)
        return result

    def route_create_task(
        self,
        title: str,
        shard_id: Optional[str] = None,
        topic: Optional[str] = None,
        task_id: Optional[str] = None,
        owner: str = "",
        reviewer: str = "",
        depends_on: str = "",
        doc_id: str = "",
        doc_tab_title: str = "",
        summary: str = "",
    ) -> Dict[str, Any]:
        dst_sid, dst_transport = self.resolve_shard(
            shard_id=shard_id,
            topic=topic,
            affinity_key=task_id or title,
            write=True,
            check_overflow=not bool(shard_id),
        )
        created = dst_transport.create_task(
            title=title,
            task_id=task_id,
            owner=owner,
            reviewer=reviewer,
            depends_on=depends_on,
            doc_id=doc_id or self.manifest.shards[dst_sid].doc_id,
            doc_tab_title=doc_tab_title,
            summary=summary,
        )
        return {
            "shard_id": dst_sid,
            "google_account": self.manifest.shards[dst_sid].google_account,
            "qualified_task_id": f"{dst_sid}::{created['task_id']}",
            "task": created,
        }

    def rotate_all(self, threshold_rows: Optional[int] = None, force: bool = False, note: str = "") -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for sid in self.active_shard_ids():
            try:
                out[sid] = self.get_transport(sid).rotate_messages(
                    threshold_rows=threshold_rows, force=force, note=note
                )
            except Exception as e:
                out[sid] = {"rotated": False, "error": str(e)}
        return out

    def federation_doctor(self) -> Dict[str, Any]:
        report: Dict[str, Any] = {
            "federation_name": self.manifest.federation_name,
            "default_shard": self.manifest.default_shard,
            "total_shards": len(self.manifest.shards),
            "shards": {},
        }
        healthy = 0
        for sid, spec in self.manifest.shards.items():
            try:
                t = self.get_transport(sid)
                doc = t.doctor()
                cap = t.capacity_status()
                ok = bool(doc.get("ok", True))
                if ok and spec.status.upper() == "ACTIVE":
                    healthy += 1
                report["shards"][sid] = {
                    "google_account": spec.google_account,
                    "owner_label": spec.owner_label,
                    "transport": spec.transport,
                    "status": spec.status,
                    "topics": spec.topics,
                    "doctor": doc,
                    "capacity": cap,
                }
            except Exception as e:
                report["shards"][sid] = {
                    "google_account": spec.google_account,
                    "transport": spec.transport,
                    "status": spec.status,
                    "ok": False,
                    "error": str(e),
                }
        report["healthy_active_shards"] = healthy
        report["ok"] = healthy > 0
        return report

    def federation_status(self, limit: int = 10) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "federation_name": self.manifest.federation_name,
            "default_shard": self.manifest.default_shard,
            "shards": {},
        }
        for sid, spec in self.manifest.shards.items():
            try:
                t = self.get_transport(sid)
                out["shards"][sid] = {
                    "google_account": spec.google_account,
                    "status": spec.status,
                    "topics": spec.topics,
                    "capacity": t.capacity_status(),
                    "agents": t.list_agents(),
                    "tasks": t.list_tasks(),
                    "recent_messages": t.poll_messages(after_seq=0, limit=limit),
                }
            except Exception as e:
                out["shards"][sid] = {"google_account": spec.google_account, "error": str(e)}
        return out


class FederatedSidecar:
    """Multi-Account Sidecar polling all ACTIVE shards with independent per-shard cursors."""

    def __init__(
        self,
        cfg: NodeConfig,
        router: ShardRouter,
        runner: HostRunner,
        config_path: Optional[str] = None,
        log_fn: Optional[Callable[[str], None]] = None,
    ) -> None:
        self.cfg = cfg
        self.router = router
        self.runner = runner
        self.config_path = config_path
        self.log_fn = log_fn or (lambda msg: print(msg, file=sys.stderr, flush=True))
        self._stop = False
        self._sidecars: Dict[str, MeshSidecar] = {}

    def _sidecar_for(self, shard_id: str) -> MeshSidecar:
        if shard_id not in self._sidecars:
            spec = self.router.get_spec(shard_id)
            cursor = int(self.cfg.shard_cursors.get(shard_id, 0) or 0)
            sc_cfg = spec.to_node_config(self.cfg, cursor_seq=cursor)
            transport = self.router.get_transport(shard_id)
            def _reply_bridge(_src: str = shard_id, **kw: Any) -> Dict[str, Any]:
                return self.router.route_send_message(source_shard=_src, **kw)

            self._sidecars[shard_id] = MeshSidecar(
                cfg=sc_cfg,
                transport=transport,
                runner=self.runner,
                config_path=None,  # Persisted centrally in self.cfg.shard_cursors
                log_fn=lambda m, s=shard_id: self.log_fn(f"[shard:{s}] {m}"),
                reply_router=_reply_bridge,
            )
        return self._sidecars[shard_id]

    def register_all(self) -> Dict[str, Any]:
        res: Dict[str, Any] = {}
        for sid in self.router.active_shard_ids():
            res[sid] = self._sidecar_for(sid).register()
        return res

    def tick(self) -> Dict[str, Any]:
        """Run one deterministic zero-LLM polling round across every ACTIVE shard."""
        summary: Dict[str, Any] = {"did_work": False, "shards": {}}
        for sid in self.router.active_shard_ids():
            sc = self._sidecar_for(sid)
            res = sc.tick()
            # Persist per-shard cursor safely
            self.cfg.shard_cursors[sid] = sc.cfg.cursor_seq
            summary["shards"][sid] = res
            if res.get("did_work"):
                summary["did_work"] = True
        if self.config_path:
            try:
                save_config(self.cfg, self.config_path)
            except Exception:
                pass
        return summary

    def aggregated_metrics(self) -> SidecarMetrics:
        agg = SidecarMetrics()
        for sc in self._sidecars.values():
            m = sc.metrics
            agg.polls += m.polls
            agg.idle_polls += m.idle_polls
            agg.paused_polls += m.paused_polls
            agg.llm_invocations += m.llm_invocations
            agg.tasks_claimed += m.tasks_claimed
            agg.tasks_completed += m.tasks_completed
            agg.claim_conflicts += m.claim_conflicts
            agg.fencing_rejections += m.fencing_rejections
            agg.messages_seen += m.messages_seen
            agg.messages_replied += m.messages_replied
            agg.errors += m.errors
        return agg

    def run_forever(self, max_ticks: Optional[int] = None) -> SidecarMetrics:
        self.register_all()
        self._stop = False

        def _handle_sig(_signum: int, _frame: Any) -> None:
            self._stop = True

        try:
            signal.signal(signal.SIGINT, _handle_sig)
            signal.signal(signal.SIGTERM, _handle_sig)
        except ValueError:
            pass

        backoff = max(1.0, float(self.cfg.poll_interval_sec))
        max_backoff = max(backoff, float(self.cfg.max_backoff_sec))
        ticks = 0
        while not self._stop:
            if max_ticks is not None and ticks >= max_ticks:
                break
            ticks += 1
            res = self.tick()
            if res.get("did_work"):
                backoff = max(1.0, float(self.cfg.poll_interval_sec))
            else:
                backoff = min(max_backoff, backoff * 1.4)
            if self._stop or (max_ticks is not None and ticks >= max_ticks):
                break
            sleep_for = backoff * random.uniform(0.85, 1.15)
            end = time.time() + sleep_for
            while not self._stop and time.time() < end:
                time.sleep(min(0.25, max(0.0, end - time.time())))
        return self.aggregated_metrics()
