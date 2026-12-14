"""Configuration management for SheetDoc Mesh nodes across machines."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import json
import os
import socket
from typing import Any, Dict, List, Optional

DEFAULT_CONFIG_DIR = os.path.expanduser("~/.sheetdoc-mesh")
DEFAULT_CONFIG_PATH = os.path.join(DEFAULT_CONFIG_DIR, "config.json")
DEFAULT_FEDERATION_PATH = os.path.join(DEFAULT_CONFIG_DIR, "federation.json")


@dataclass
class NodeConfig:
    # Node identity
    agent_id: str = "gemini-neon"
    display_name: str = "Gemini 4 Neon"
    runner: str = "gemini"  # claude | codex | gemini | mock
    model: str = "gemini-4-neon"
    host_machine: str = field(default_factory=socket.gethostname)
    capabilities: str = "architect,research,review,synthesize"
    work_dir: str = field(default_factory=os.getcwd)

    # Transport backend: gas_relay | google_cli | local_sqlite
    transport: str = "gas_relay"

    # GAS Relay settings (cross-machine recommended)
    relay_url: str = ""
    agent_token: str = ""

    # Google Workspace native IDs (for google_cli and deep links)
    google_account: str = ""  # Optional AGY_ACCOUNT email for multi-account switching!
    sheet_id: str = ""
    sheet_url: str = ""
    doc_id: str = ""
    doc_url: str = ""
    allowed_doc_ids: List[str] = field(default_factory=list)
    default_tab_id: str = ""
    default_tab_title: str = ""

    # Layer 1: Log rotation threshold
    rotate_threshold_rows: int = 5000

    # Local SQLite backend path (for offline dev / CI)
    sqlite_path: str = ""
    # Optional: mirror Doc writes to a live Google Doc via `gdocs` CLI
    mirror_gdoc_id: str = ""

    # Polling & safety knobs
    poll_interval_sec: float = 10.0
    max_backoff_sec: float = 45.0
    lease_ttl_sec: int = 180
    runner_timeout_sec: int = 240
    allow_workspace_write: bool = False  # Security default: read-only sandbox!

    # Persisted cursor (single-shard) & per-shard cursors (federation mode)
    cursor_seq: int = 0
    shard_cursors: Dict[str, int] = field(default_factory=dict)

    # Layer 2: Optional multi-account federation manifest path
    federation_path: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "NodeConfig":
        valid = {k: v for k, v in data.items() if k in cls.__dataclass_fields__}
        return cls(**valid)


def resolve_config_path(explicit: Optional[str] = None) -> str:
    if explicit:
        return os.path.abspath(os.path.expanduser(explicit))
    env_path = os.environ.get("SHEETDOC_MESH_CONFIG")
    if env_path:
        return os.path.abspath(os.path.expanduser(env_path))
    local_cfg = os.path.join(os.getcwd(), ".sheetdoc-mesh.json")
    if os.path.exists(local_cfg):
        return local_cfg
    return DEFAULT_CONFIG_PATH


def load_config(path: Optional[str] = None) -> NodeConfig:
    cfg_path = resolve_config_path(path)
    if not os.path.exists(cfg_path):
        return NodeConfig()
    with open(cfg_path, "r", encoding="utf-8") as f:
        raw = json.load(f)
    cfg = NodeConfig.from_dict(raw)
    # Environment overrides (useful for cron / secrets injection without writing token to disk)
    if os.environ.get("MESH_AGENT_TOKEN"):
        cfg.agent_token = os.environ["MESH_AGENT_TOKEN"]
    if os.environ.get("MESH_RELAY_URL"):
        cfg.relay_url = os.environ["MESH_RELAY_URL"]
    return cfg


def save_config(cfg: NodeConfig, path: Optional[str] = None) -> str:
    cfg_path = resolve_config_path(path)
    parent = os.path.dirname(cfg_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    # Write atomically with restrictive permissions (0600) because config may hold agent_token
    tmp_path = cfg_path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(cfg.to_dict(), f, indent=2, ensure_ascii=False)
        f.write("\n")
    try:
        os.chmod(tmp_path, 0o600)
    except OSError:
        pass
    os.replace(tmp_path, cfg_path)
    return cfg_path
