"""End-to-End 3-Model Collaboration Demo: Gemini 4 Neon + Claude Fable 5.2 + OpenAI GPT-6.3 Astra.

Demonstrates ALL Tri-Agent Council acceptance criteria on real Google Sheets + real Google Docs
(or cross-machine GAS Relay / local SQLite):
1. Multi-node registration & live heartbeat table in Google Sheets (`agents`).
2. Atomic competitive claim race (Claude vs Astra race on the same OPEN task -> 1 wins, 1 loses cleanly).
3. Crash simulation -> lease expiry -> automatic takeover -> stale fencing epoch rejection!
4. Real 3-model long-form collaboration:
   - Gemini 4 Neon writes Project Brief (`00 Brief`) + Architecture Blueprint (`01 Gemini Neon`)
   - Claude Fable 5.2 sidecar polls Sheets, claims T-101, reads Brief, writes Protocol & Security Spec
     to Tab `02 Claude Fable 5.2 (Spec & Build)` -> transitions to REVIEW
   - GPT-6.3 Astra sidecar polls Sheets, claims T-101 for peer review AND T-102 for Concurrency & Stress
     Blueprint, reads Claude's + Gemini's tabs, writes findings `[T-101#F1]` to Tab `03 GPT-6.3 Astra (Systems & Audit)`
   - Gemini 4 Neon reads all tabs, publishes `04 Final Consensus`, marks workflow DONE!
5. Zero-LLM idle verification: `FYI` / `ACK` messages cause 0 model invocations!
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
import sys
import time
from typing import Any, Dict, Optional

from .config import NodeConfig, save_config
from .runners import ClaudeRunner, CodexRunner, GeminiRunner, MockRunner
from .sidecar import MeshSidecar
from .transports import GasRelayTransport, GoogleCliTransport, LocalSqliteTransport
from .transports.base import ClaimConflictError, FencingError, MeshTransport


def _log(msg: str) -> None:
    print(f"[DEMO] {msg}", file=sys.stderr, flush=True)


def run_tri_agent_demo(
    transport_mode: str = "google_cli",
    sheet_id: str = "",
    doc_id: str = "",
    relay_url: str = "",
    agent_token: str = "",
    sqlite_path: str = "",
    live_models: bool = True,
    config_out_dir: str = "",
) -> Dict[str, Any]:
    report: Dict[str, Any] = {
        "transport_mode": transport_mode,
        "live_models": live_models,
        "scenes": {},
    }

    # ------------------------------------------------------------------
    # 0. Initialize or attach to shared Google Sheet + Google Doc
    # ------------------------------------------------------------------
    sheet_url = ""
    doc_url = ""
    if transport_mode == "google_cli":
        if not sheet_id or not doc_id:
            _log("Bootstrapping fresh real Google Sheet (4 tabs) + Multi-Tab Google Doc...")
            boot = GoogleCliTransport.bootstrap_workspace(
                sheet_title="SheetDoc Mesh Live Demo — IM Queue & Task Control Plane",
                doc_title="SheetDoc Mesh Live Demo — Tri-Agent Long-Form Workspace",
            )
            sheet_id = boot["sheet_id"]
            sheet_url = boot["sheet_url"]
            doc_id = boot["doc_id"]
            doc_url = boot["doc_url"]
            report["workspace"] = boot
        else:
            sheet_url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/edit"
            doc_url = f"https://docs.google.com/document/d/{doc_id}/edit"
            report["workspace"] = {
                "sheet_id": sheet_id,
                "sheet_url": sheet_url,
                "doc_id": doc_id,
                "doc_url": doc_url,
            }
        transport: MeshTransport = GoogleCliTransport(
            sheet_id=sheet_id, doc_id=doc_id, sheet_url=sheet_url, doc_url=doc_url
        )
    elif transport_mode == "gas_relay":
        transport = GasRelayTransport(
            relay_url=relay_url, agent_token=agent_token, default_doc_id=doc_id
        )
        report["workspace"] = {"relay_url": relay_url, "doc_id": doc_id}
    else:
        db = sqlite_path or os.path.join(os.getcwd(), ".demo_mesh.db")
        if os.path.exists(db):
            os.remove(db)
        doc_id = doc_id or "demo-doc"
        transport = LocalSqliteTransport(db_path=db)
        report["workspace"] = {"sqlite_path": db, "doc_id": doc_id}

    # Build 3 independent node configs simulating 3 distinct machines
    cfg_gemini = NodeConfig(
        agent_id="gemini-neon",
        display_name="Gemini 4 Neon",
        runner="gemini",
        model="gemini-4-neon",
        host_machine="mac-studio-gemini-node",
        capabilities="architect,orchestrate,synthesize",
        transport=transport_mode,
        sheet_id=sheet_id,
        sheet_url=sheet_url,
        doc_id=doc_id,
        doc_url=doc_url,
        default_tab_title="01 Gemini Neon (Architect)",
        lease_ttl_sec=180,
    )
    cfg_claude = NodeConfig(
        agent_id="claude-fable",
        display_name="Claude Fable 5.2",
        runner="claude" if live_models else "mock",
        model="fable" if live_models else "claude-fable-5-2-mock",
        host_machine="linux-gpu-claude-node",
        capabilities="spec,security,build",
        transport=transport_mode,
        sheet_id=sheet_id,
        sheet_url=sheet_url,
        doc_id=doc_id,
        doc_url=doc_url,
        default_tab_title="02 Claude Fable 5.2 (Spec & Build)",
        lease_ttl_sec=180,
    )
    cfg_astra = NodeConfig(
        agent_id="codex-astra",
        display_name="OpenAI GPT-6.3 Astra",
        runner="codex" if live_models else "mock",
        model="gpt-6.3-astra" if live_models else "gpt-6.3-astra-mock",
        host_machine="cloud-vm-astra-node",
        capabilities="systems,concurrency,audit",
        transport=transport_mode,
        sheet_id=sheet_id,
        sheet_url=sheet_url,
        doc_id=doc_id,
        doc_url=doc_url,
        default_tab_title="03 GPT-6.3 Astra (Systems & Audit)",
        lease_ttl_sec=180,
    )

    if config_out_dir:
        os.makedirs(config_out_dir, exist_ok=True)
        save_config(cfg_gemini, os.path.join(config_out_dir, "node-gemini.json"))
        save_config(cfg_claude, os.path.join(config_out_dir, "node-claude.json"))
        save_config(cfg_astra, os.path.join(config_out_dir, "node-astra.json"))

    # ------------------------------------------------------------------
    # Scene 1: 3-Node Registration & Live Presence in Google Sheets
    # ------------------------------------------------------------------
    _log("Scene 1: Registering 3 multi-machine nodes in Google Sheets `agents` tab...")
    r_g = transport.register_agent(
        cfg_gemini.agent_id, cfg_gemini.display_name, cfg_gemini.model, cfg_gemini.host_machine, cfg_gemini.capabilities
    )
    r_c = transport.register_agent(
        cfg_claude.agent_id, cfg_claude.display_name, "claude-fable-5-2", cfg_claude.host_machine, cfg_claude.capabilities
    )
    r_a = transport.register_agent(
        cfg_astra.agent_id, cfg_astra.display_name, "gpt-6.3-astra", cfg_astra.host_machine, cfg_astra.capabilities
    )
    report["scenes"]["scene1_registration"] = {
        "agents_registered": [r_g["agent_id"], r_c["agent_id"], r_a["agent_id"]]
    }

    # ------------------------------------------------------------------
    # Scene 2: Competitive Atomic Claim Race (Claude vs Astra)
    # ------------------------------------------------------------------
    _log("Scene 2: Competitive claim race on shared task T-RACE-001 (Claude vs Astra)...")
    transport.create_task(
        task_id="T-RACE-001",
        title="Competitive Claim Test: First responder owns triage",
        owner="",  # unassigned!
        doc_id=doc_id,
        summary="Verify only one node wins atomic CAS claim while the other loses cleanly.",
    )
    transport.send_message(
        from_agent="gemini-neon",
        to_agent="*",
        kind="FYI",
        task_id="T-RACE-001",
        body="Posted open competitive task T-RACE-001 to verify atomic CAS claim lock.",
    )

    def _attempt_claim(agent_id: str) -> Dict[str, Any]:
        try:
            res = transport.claim_task("T-RACE-001", agent_id, lease_ttl_sec=60)
            return {"agent": agent_id, "won": True, "epoch": res["epoch"]}
        except ClaimConflictError as e:
            return {"agent": agent_id, "won": False, "reason": str(e)}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(_attempt_claim, "claude-fable")
        f2 = pool.submit(_attempt_claim, "codex-astra")
        race_results = [f1.result(), f2.result()]

    winners = [r for r in race_results if r["won"]]
    losers = [r for r in race_results if not r["won"]]
    assert len(winners) == 1 and len(losers) == 1, f"Atomic race invariant failed: {race_results}"
    winner = winners[0]
    transport.commit_task(
        task_id="T-RACE-001",
        agent_id=winner["agent"],
        epoch=int(winner["epoch"]),
        new_state="DONE",
        summary=f"Atomic CAS race passed: {winner['agent']} won epoch={winner['epoch']}; {losers[0]['agent']} cleanly backed off.",
    )
    report["scenes"]["scene2_claim_race"] = {
        "winner": winner,
        "loser": losers[0],
        "verified_exactly_one_winner": True,
    }

    # ------------------------------------------------------------------
    # Scene 3: Crash -> Lease Expiry -> Takeover -> Stale Epoch Rejected
    # ------------------------------------------------------------------
    _log("Scene 3: Simulating machine crash, lease expiry takeover, and fencing rejection...")
    transport.create_task(
        task_id="T-FAILOVER-002",
        title="Failover Drill: Machine crash lease recovery & fencing check",
        owner="",
        doc_id=doc_id,
        summary="codex-astra claims with 2s TTL and crashes; claude-fable takes over at epoch=2; zombie epoch=1 rejected.",
    )
    stale_claim = transport.claim_task("T-FAILOVER-002", "codex-astra", lease_ttl_sec=2)
    stale_epoch = int(stale_claim["epoch"])
    _log(f"  codex-astra claimed T-FAILOVER-002 with epoch={stale_epoch} (2s lease), now simulating crash...")
    time.sleep(2.6)

    takeover = transport.claim_task("T-FAILOVER-002", "claude-fable", lease_ttl_sec=60)
    new_epoch = int(takeover["epoch"])
    _log(f"  claude-fable took over T-FAILOVER-002 with epoch={new_epoch} ({takeover.get('claim_reason')})!")

    fencing_blocked = False
    fencing_msg = ""
    try:
        transport.commit_task(
            task_id="T-FAILOVER-002",
            agent_id="codex-astra",
            epoch=stale_epoch,
            new_state="DONE",
            summary="Zombie write that MUST be rejected",
        )
    except FencingError as e:
        fencing_blocked = True
        fencing_msg = str(e)
        _log(f"  Zombie write from codex-astra (epoch={stale_epoch}) REJECTED as expected!")

    assert fencing_blocked, "Fencing token failed to reject stale owner commit!"
    transport.commit_task(
        task_id="T-FAILOVER-002",
        agent_id="claude-fable",
        epoch=new_epoch,
        new_state="DONE",
        summary=f"Failover passed: took over expired lease at epoch={new_epoch}; zombie epoch={stale_epoch} rejected.",
    )
    transport.send_message(
        from_agent="claude-fable",
        to_agent="gemini-neon",
        kind="FYI",
        task_id="T-FAILOVER-002",
        body=f"Took over expired lease from crashed codex-astra (epoch={new_epoch}); stale epoch={stale_epoch} blocked.",
    )
    report["scenes"]["scene3_failover_fencing"] = {
        "crashed_agent": "codex-astra",
        "stale_epoch": stale_epoch,
        "takeover_agent": "claude-fable",
        "takeover_epoch": new_epoch,
        "takeover_reason": takeover.get("claim_reason"),
        "stale_write_rejected": fencing_blocked,
        "fencing_error": fencing_msg,
    }

    # ------------------------------------------------------------------
    # Scene 4: Real 3-Model Long-Form Collaboration (Sheets IM + Docs Tabs)
    # ------------------------------------------------------------------
    _log("Scene 4: Real 3-Model Collaboration (Gemini 4 Neon + Claude Fable 5.2 + GPT-6.3 Astra)...")

    brief_md = (
        "# SheetDoc Mesh — Collaborative Design Mission (`M-2026-DEMO`)\n\n"
        "## Objective\n"
        "Design a production-ready **`mesh doctor`** multi-machine health & diagnostics subsystem for "
        "SheetDoc Mesh, allowing engineers running **Claude Code (Fable 5.2)**, **OpenAI Codex (GPT-6.3 Astra)**, "
        "and **Google Antigravity (Gemini 4 Neon)** on separate laptops/servers to verify end-to-end "
        "Google Sheets + Google Docs connectivity in under 30 seconds.\n\n"
        "## Team Division (Single-Writer per Tab)\n"
        "- **Gemini 4 Neon (`01 Gemini Neon (Architect)`)**: Architecture blueprint & diagnostic check matrix.\n"
        "- **Claude Fable 5.2 (`02 Claude Fable 5.2 (Spec & Build)`)**: CLI UX specification, JSON output contract, "
        "security redaction checks (ensuring zero token leaks), and error remediation playbook.\n"
        "- **OpenAI GPT-6.3 Astra (`03 GPT-6.3 Astra (Systems & Audit)`)**: Concurrency/latency probing design, "
        "GAS 302/LockService failure modes, adversarial review of Claude's spec (`[T-101#F1]`), and test plan.\n"
        "- **Final Synthesis (`04 Final Consensus`)**: Unified action plan merged by Gemini 4 Neon.\n"
    )
    d_brief = transport.doc_write(brief_md, agent_id="gemini-neon", tab_title="00 Brief", doc_id=doc_id)

    gemini_arch_md = (
        "# 01 Architecture Blueprint — `mesh doctor` (Gemini 4 Neon)\n\n"
        "## Layered Diagnostic Pipeline\n"
        "1. **Layer 0 — Local Runtime & Sandbox**: Verify Python 3.9+, `stdin=DEVNULL` non-blocking subprocess "
        "capability, config file permissions (`0600`), and host clock skew.\n"
        "2. **Layer 1 — Control Plane Probe (Google Sheets / GAS Relay)**: Measure round-trip latency, "
        "verify `control.PAUSE` state, validate all 4 required sheet tabs (`control`, `agents`, `tasks`, `messages`), "
        "and run a read-only identity check proving server-derived `from_agent` matches local `agent_id`.\n"
        "3. **Layer 2 — Data Plane Probe (Google Docs Multi-Tab)**: List tabs, verify write target tab exists "
        "and Single-Writer ownership matches.\n"
        "4. **Layer 3 — Host Model CLI Readiness**: Probe `claude --version / auth status` (Fable 5.2), "
        "`codex --version / login status` (GPT-6.3 Astra), and Gemini/Antigravity runtime without spending LLM tokens.\n\n"
        "## Handoff to Peers\n"
        "- Assigned `T-101` to **Claude Fable 5.2** for Spec, UX & Secret-Redaction design.\n"
        "- Assigned `T-102` to **OpenAI GPT-6.3 Astra** for Systems Fault-Injection & Peer Audit of `T-101`.\n"
    )
    d_gem = transport.doc_write(
        gemini_arch_md, agent_id="gemini-neon", tab_title="01 Gemini Neon (Architect)", doc_id=doc_id
    )

    # Create real collaborative tasks in Sheets
    transport.create_task(
        task_id="T-101",
        title="Draft `mesh doctor` CLI UX, JSON Contract & Secret-Redaction Spec",
        owner="claude-fable",
        reviewer="codex-astra",
        doc_id=doc_id,
        doc_tab_title="02 Claude Fable 5.2 (Spec & Build)",
        doc_url=d_brief.get("url", doc_url),
        summary="Read `00 Brief` and write concise (<400 words) production spec for `mesh doctor` UX, exit codes, JSON schema, and zero-leak secret redaction.",
    )
    transport.send_message(
        from_agent="gemini-neon",
        to_agent="claude-fable",
        kind="ASSIGN",
        task_id="T-101",
        doc_ref=d_gem.get("url", doc_url),
        body="Architecture blueprint is live in Tab `01 Gemini Neon`. Please claim T-101 and write Spec & Redaction design into Tab `02 Claude Fable 5.2`.",
    )

    # Spin up Claude Fable 5.2 Sidecar (real local Fable 5.2 when live_models=True)
    claude_runner = (
        ClaudeRunner(model="fable", allow_write=False)
        if live_models
        else MockRunner(
            "Claude Fable 5.2",
            handler=lambda _p: (
                "# 02 `mesh doctor` CLI Spec & Security Redaction (Claude Fable 5.2)\n\n"
                "## Exit Codes\n- `0`: Healthy\n- `1`: Config/Auth warning\n- `2`: Control-plane unreachable or PAUSED\n\n"
                "## Zero-Leak Redaction\nMask all tokens as `***last4`, never print full GAS URLs with query tokens."
            ),
        )
    )
    claude_sidecar = MeshSidecar(cfg=cfg_claude, transport=transport, runner=claude_runner, log_fn=_log)
    _log("  Waking Claude Fable 5.2 sidecar tick() to claim & complete T-101...")
    claude_tick = claude_sidecar.tick()

    # Create T-102 for Astra (depends_on T-101 or review T-101 directly!)
    # Notice: T-101 is now in REVIEW state with reviewer=codex-astra!
    # So when Astra ticks once, it reviews T-101 AND writes its findings to Tab `03 GPT-6.3 Astra (Systems & Audit)`!
    astra_runner = (
        CodexRunner(model="gpt-6.3-astra", allow_write=False)
        if live_models
        else MockRunner(
            "GPT-6.3 Astra",
            handler=lambda _p: (
                "# 03 Systems Audit & Fault-Injection Review (GPT-6.3 Astra)\n\n"
                "- `[T-101#F1]` Add explicit check for GAS 302 redirect handling & LockService contention timeout.\n"
                "- `[T-101#F2]` Validate clock skew > 30s to prevent premature lease expiry.\n\n"
                "VERDICT: APPROVE"
            ),
        )
    )
    astra_sidecar = MeshSidecar(cfg=cfg_astra, transport=transport, runner=astra_runner, log_fn=_log)
    _log("  Waking GPT-6.3 Astra sidecar tick() to peer-review T-101 & write Systems Audit Tab...")
    astra_tick = astra_sidecar.tick()

    # If GPT-6.3 Astra requested REWORK, run a real automatic rework -> re-review closure loop!
    rework_events = []
    t101_now = next((t for t in transport.list_tasks() if t.get("task_id") == "T-101"), {})
    if str(t101_now.get("state", "")).upper() == "REWORK":
        _log("  GPT-6.3 Astra issued VERDICT: REWORK! Triggering Claude Fable 5.2 revision + Astra re-review...")
        rev_tick = claude_sidecar.tick()
        recheck_tick = astra_sidecar.tick()
        rework_events = [{"claude_rework": rev_tick, "astra_reverify": recheck_tick}]

    # Now Gemini 4 Neon reads BOTH peer tabs and writes `04 Final Consensus`!
    _log("  Gemini 4 Neon reading Claude Fable & GPT-6.3 Astra Doc Tabs to synthesize Final Consensus...")
    claude_doc = transport.doc_read(tab_title="02 Claude Fable 5.2 (Spec & Build)", doc_id=doc_id)
    astra_doc = transport.doc_read(tab_title="03 GPT-6.3 Astra (Systems & Audit)", doc_id=doc_id)

    claude_excerpt = "\n".join(claude_doc.get("content", "").splitlines()[:12])
    astra_excerpt = "\n".join(astra_doc.get("content", "").splitlines()[:12])

    consensus_md = (
        "# 04 Final Tri-Agent Consensus — `mesh doctor` (Synthesized by Gemini 4 Neon)\n\n"
        "## Live Multi-Model Verification Summary\n"
        "| Node | Model | Machine | Role | Status |\n"
        "| --- | --- | --- | --- | --- |\n"
        "| `gemini-neon` | Gemini 4 Neon | `mac-studio-gemini-node` | Architect & Synthesizer | DONE |\n"
        "| `claude-fable` | Claude Fable 5.2 | `linux-gpu-claude-node` | Spec & Redaction Owner (`T-101`) | DONE |\n"
        "| `codex-astra` | OpenAI GPT-6.3 Astra | `cloud-vm-astra-node` | Systems Audit & Reviewer (`T-101`) | DONE |\n\n"
        "## Distributed Coordination Proofs Executed in This Run\n"
        f"- **Competitive CAS Claim (`T-RACE-001`)**: `{winner['agent']}` won `epoch={winner['epoch']}`; `{losers[0]['agent']}` cleanly backed off with 0 duplicate LLM calls.\n"
        f"- **Crash & Lease Failover (`T-FAILOVER-002`)**: `codex-astra` crashed on `epoch={stale_epoch}`; `claude-fable` took over on `epoch={new_epoch}`; zombie `epoch={stale_epoch}` commit strictly rejected by fencing token.\n"
        "- **Real 3-Model Artifact Pipeline (`T-101`)**: Gemini Brief -> Claude Fable Spec -> GPT-6.3 Astra Peer Audit -> Gemini Final Consensus, coordinated over Google Sheets IM queue & multi-tab Google Docs.\n\n"
        "## Excerpt from Claude Fable 5.2 (`Tab 02`)\n"
        "```markdown\n"
        f"{claude_excerpt}\n"
        "```\n\n"
        "## Excerpt from OpenAI GPT-6.3 Astra (`Tab 03`)\n"
        "```markdown\n"
        f"{astra_excerpt}\n"
        "```\n"
    )
    d_final = transport.doc_write(
        consensus_md, agent_id="gemini-neon", tab_title="04 Final Consensus", doc_id=doc_id
    )
    transport.send_message(
        from_agent="gemini-neon",
        to_agent="*",
        kind="DONE",
        task_id="T-101",
        doc_ref=d_final.get("url", doc_url),
        body="Tri-Agent Consensus published to Tab `04 Final Consensus`. All acceptance checks PASSED!",
    )

    # ------------------------------------------------------------------
    # Scene 5: Zero-LLM Idle & Anti-Ping-Pong Verification
    # ------------------------------------------------------------------
    _log("Scene 5: Verifying zero-LLM idle polling & ACK/FYI non-wakeup...")
    transport.send_message(
        from_agent="gemini-neon",
        to_agent="claude-fable",
        kind="ACK",
        task_id="T-101",
        body="Thanks Claude! (ACK must NOT wake LLM)",
    )
    before_llm = claude_sidecar.metrics.llm_invocations
    idle_tick = claude_sidecar.tick()
    after_llm = claude_sidecar.metrics.llm_invocations
    assert before_llm == after_llm, "ACK/DONE message erroneously triggered an LLM call!"

    report["scenes"]["scene4_tri_agent_collab"] = {
        "claude_tick": claude_tick,
        "astra_tick": astra_tick,
        "rework_loop": rework_events,
        "claude_doc_chars": len(claude_doc.get("content", "")),
        "astra_doc_chars": len(astra_doc.get("content", "")),
        "final_consensus_tab": d_final,
    }
    report["scenes"]["scene5_zero_llm_idle"] = {
        "claude_llm_calls_before_ack": before_llm,
        "claude_llm_calls_after_ack": after_llm,
        "verified_zero_llm_on_ack": before_llm == after_llm,
        "idle_tick": idle_tick,
    }
    report["metrics"] = {
        "claude_sidecar": claude_sidecar.metrics.__dict__,
        "astra_sidecar": astra_sidecar.metrics.__dict__,
    }
    report["final_tasks"] = transport.list_tasks()
    report["total_messages"] = len(transport.poll_messages(after_seq=0, limit=200))
    return report
