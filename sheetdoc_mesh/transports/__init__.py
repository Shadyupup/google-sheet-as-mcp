"""Transport factory for SheetDoc Mesh."""

from __future__ import annotations

from ..config import NodeConfig
from .base import MeshTransport
from .gas_relay import GasRelayTransport
from .google_cli import GoogleCliTransport
from .local_sqlite import LocalSqliteTransport


def create_transport(cfg: NodeConfig) -> MeshTransport:
    kind = (cfg.transport or "gas_relay").strip().lower()
    if kind == "gas_relay":
        return GasRelayTransport(
            relay_url=cfg.relay_url,
            agent_token=cfg.agent_token,
            default_doc_id=cfg.doc_id,
        )
    if kind == "google_cli":
        return GoogleCliTransport(
            sheet_id=cfg.sheet_id,
            doc_id=cfg.doc_id,
            sheet_url=cfg.sheet_url,
            doc_url=cfg.doc_url,
            google_account=cfg.google_account,
            allowed_doc_ids=list(cfg.allowed_doc_ids or []),
        )
    if kind == "local_sqlite":
        db_path = cfg.sqlite_path or ".sheetdoc-mesh.db"
        return LocalSqliteTransport(
            db_path=db_path,
            mirror_gdoc_id=cfg.mirror_gdoc_id,
        )
    raise ValueError(f"Unsupported transport backend: {cfg.transport}")


__all__ = [
    "MeshTransport",
    "GasRelayTransport",
    "GoogleCliTransport",
    "LocalSqliteTransport",
    "create_transport",
]
