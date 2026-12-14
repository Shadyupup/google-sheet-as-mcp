"""Zero-LLM deterministic Sidecar poller (supports both single-tick `--once` cron mode
and long-running `--watch` daemon mode with jitter + exponential backoff).

Design invariants:
1. Idle polls consume ZERO LLM tokens (pure deterministic Sheet check).
2. Respects global `PAUSE=TRUE` kill-switch before touching any task or waking any model.
3. Only wakes the LLM on actionable tasks or `REQUEST / ASSIGN / REVIEW_REQ` messages
   below `max_hops` and not authored by self.
4. Wraps all Sheet/Doc inputs in cryptographic-nonce `<untrusted_mesh_data>` delimiters.
5. Writes long-form outputs to the agent's dedicated Doc Tab and commits Sheets state
   with `(agent_id, epoch)` fencing tokens.
"""

from __future__ import annotations

from dataclasses import dataclass
import random
import signal
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from .config import NodeConfig, save_config
from .protocol import (
    DEFAULT_MAX_HOPS,
    frame_untrusted_prompt,
    is_task_claimable,
    should_message_wake_agent,
    truncate_body,
)
from .runners import HostRunner
from .transports.base import (
    ClaimConflictError,
    FencingError,
    MeshPausedError,
    MeshTransport,
)


@dataclass
class SidecarMetrics:
    polls: int = 0
    idle_polls: int = 0
    paused_polls: int = 0
    llm_invocations: int = 0
    tasks_claimed: int = 0
    tasks_completed: int = 0
    claim_conflicts: int = 0
    fencing_rejections: int = 0
    messages_seen: int = 0
    messages_replied: int = 0
    errors: int = 0


class MeshSidecar:
    def __init__(
        self,
        cfg: NodeConfig,
        transport: MeshTransport,
        runner: HostRunner,
        config_path: Optional[str] = None,
        log_fn: Optional[Callable[[str], None]] = None,
        reply_router: Optional[Callable[..., Dict[str, Any]]] = None,
    ) -> None:
        self.cfg = cfg
        self.transport = transport
        self.runner = runner
        self.config_path = config_path
        self.log_fn = log_fn or (lambda msg: print(msg, file=sys.stderr, flush=True))
        self.reply_router = reply_router
        self.metrics = SidecarMetrics()
        self._stop = False

    def log(self, message: str) -> None:
        self.log_fn(f"[{self.cfg.agent_id}] {message}")

    def register(self) -> Dict[str, Any]:
        rec = self.transport.register_agent(
            agent_id=self.cfg.agent_id,
            display_name=self.cfg.display_name,
            model=self.cfg.model,
            host_machine=self.cfg.host_machine,
            capabilities=self.cfg.capabilities,
        )
        self.log(f"Registered ONLINE ({self.cfg.model} @ {self.cfg.host_machine})")
        return rec

    def _persist_cursor(self) -> None:
        if self.config_path:
            try:
                save_config(self.cfg, self.config_path)
            except Exception:
                pass

    def tick(self) -> Dict[str, Any]:
        """Run one deterministic polling cycle (ideal for cron `--once`)."""
        self.metrics.polls += 1
        summary: Dict[str, Any] = {"did_work": False, "paused": False, "events": []}

        # 1. Check global PAUSE kill-switch first (0 LLM cost)
        ctrl = self.transport.get_control()
        if str(ctrl.get("PAUSE", "FALSE")).strip().upper() == "TRUE":
            self.metrics.paused_polls += 1
            summary["paused"] = True
            self.transport.heartbeat(
                self.cfg.agent_id, status="PAUSED", cursor_seq=self.cfg.cursor_seq
            )
            self.log("PAUSE=TRUE detected in control sheet; idling.")
            return summary

        try:
            max_hops = int(ctrl.get("max_hops", DEFAULT_MAX_HOPS))
        except ValueError:
            max_hops = DEFAULT_MAX_HOPS

        # 2. Heartbeat ONLINE
        self.transport.heartbeat(
            self.cfg.agent_id,
            status="ONLINE",
            cursor_seq=self.cfg.cursor_seq,
            active_task="",
        )

        # 3. Check claimable tasks first (state machine priority)
        tasks = self.transport.list_tasks()
        by_id = {str(t.get("task_id")): t for t in tasks}
        for task in tasks:
            tid = str(task.get("task_id", ""))
            # Verify dependencies are DONE before attempting claim
            dep_str = str(task.get("depends_on", "")).strip()
            if dep_str:
                deps_ok = all(
                    str(by_id.get(d.strip(), {}).get("state", "")).upper() == "DONE"
                    for d in dep_str.split(",")
                    if d.strip()
                )
                if not deps_ok:
                    continue

            claimable, reason = is_task_claimable(task, self.cfg.agent_id)
            if not claimable:
                continue

            res = self._try_execute_task(task, reason)
            if res.get("executed"):
                summary["did_work"] = True
                summary["events"].append(res)
                # Process at most one heavy task per tick to keep heartbeats responsive
                return summary

        # 4. Poll incremental IM messages (`seq > cursor_seq`)
        msgs = self.transport.poll_messages(after_seq=self.cfg.cursor_seq, limit=30)
        for msg in msgs:
            seq = int(msg.get("seq", 0) or 0)
            self.metrics.messages_seen += 1

            # Avoid duplicate LLM wakeup: ASSIGN / REVIEW_REQ tied to an existing task_id
            # are already driven deterministically by the `tasks` state machine above!
            msg_tid = str(msg.get("task_id", "")).strip()
            msg_kind = str(msg.get("kind", "")).strip().upper()
            if msg_tid and msg_tid in by_id and msg_kind in ("ASSIGN", "REVIEW_REQ"):
                if seq > self.cfg.cursor_seq:
                    self.cfg.cursor_seq = seq
                    self._persist_cursor()
                continue

            wake, why = should_message_wake_agent(
                msg, self_agent_id=self.cfg.agent_id, max_hops_global=max_hops
            )
            if not wake:
                if seq > self.cfg.cursor_seq:
                    self.cfg.cursor_seq = seq
                    self._persist_cursor()
                continue

            # Advance cursor ONLY after successful handling so failed/timed-out messages retry safely!
            try:
                ev = self._handle_direct_message(msg, max_hops=max_hops)
            except Exception as e:
                self.metrics.errors += 1
                self.log(f"Direct message {msg.get('msg_id')} failed (cursor held at {self.cfg.cursor_seq}): {e}")
                break

            if seq > self.cfg.cursor_seq:
                self.cfg.cursor_seq = seq
                self._persist_cursor()
            summary["did_work"] = True
            summary["events"].append(ev)

        if not summary["did_work"]:
            self.metrics.idle_polls += 1
        return summary

    def _try_execute_task(self, task: Dict[str, Any], reason: str) -> Dict[str, Any]:
        task_id = str(task["task_id"])
        is_review = str(task.get("state", "")).upper() == "REVIEW"

        # Atomic CAS claim
        try:
            claimed = self.transport.claim_task(
                task_id=task_id,
                agent_id=self.cfg.agent_id,
                lease_ttl_sec=self.cfg.lease_ttl_sec,
            )
        except ClaimConflictError as e:
            self.metrics.claim_conflicts += 1
            self.log(f"Lost claim race on {task_id}: {e}")
            return {"executed": False, "task_id": task_id, "conflict": str(e)}
        except MeshPausedError:
            self.metrics.paused_polls += 1
            return {"executed": False, "task_id": task_id, "paused": True}

        epoch = int(claimed["epoch"])
        self.metrics.tasks_claimed += 1
        self.log(f"Claimed {task_id} (epoch={epoch}, reason={reason}, review={is_review})")

        self.transport.heartbeat(
            self.cfg.agent_id,
            status="BUSY",
            cursor_seq=self.cfg.cursor_seq,
            active_task=task_id,
        )

        committed_done = False
        try:
            if not is_review:
                self.transport.renew_lease(
                    task_id=task_id,
                    agent_id=self.cfg.agent_id,
                    epoch=epoch,
                    lease_ttl_sec=self.cfg.lease_ttl_sec,
                    state="RUNNING",
                )

            # Gather context from Google Doc (strictly enforcing configured doc_id whitelist!)
            untrusted: Dict[str, str] = {
                "task_metadata": (
                    f"task_id: {task_id}\n"
                    f"title: {claimed.get('title', '')}\n"
                    f"mode: {'PEER_REVIEW' if is_review else 'EXECUTE_DELIVERABLE'}\n"
                    f"owner: {claimed.get('owner', '')}\n"
                    f"reviewer: {claimed.get('reviewer', '')}\n"
                    f"summary_or_brief: {claimed.get('summary', '')}"
                )
            }
            claimed_doc_id = str(claimed.get("doc_id") or "").strip()
            allowed_docs = set(d.strip() for d in (self.cfg.allowed_doc_ids or []) if d and d.strip())
            if self.cfg.doc_id:
                allowed_docs.add(self.cfg.doc_id)
            if allowed_docs and claimed_doc_id and claimed_doc_id not in allowed_docs:
                raise FencingError(
                    f"Refusing to access foreign doc_id '{claimed_doc_id}' outside configured whitelist {sorted(allowed_docs)}"
                )
            doc_id = claimed_doc_id or self.cfg.doc_id
            if doc_id:
                try:
                    brief = self.transport.doc_read(tab_title="00 Brief", doc_id=doc_id)
                    if brief.get("content"):
                        untrusted["doc_00_brief"] = brief["content"][:6000]
                except Exception:
                    pass
                if is_review:
                    target = self.transport.doc_read(
                        tab_id=claimed.get("doc_tab_id") or None,
                        tab_title=claimed.get("doc_tab_title") or None,
                        doc_id=doc_id,
                    )
                    if not target.get("content", "").strip():
                        raise RuntimeError(
                            f"Cannot review {task_id}: artifact tab '{claimed.get('doc_tab_title') or claimed.get('doc_tab_id')}' is empty or unreadable"
                        )
                    untrusted["artifact_under_review"] = target["content"][:8000]
                elif str(task.get("state", "")).upper() == "REWORK":
                    # Load prior draft + reviewer comments from Doc tabs when addressing REWORK
                    try:
                        prior = self.transport.doc_read(
                            tab_id=claimed.get("doc_tab_id") or None,
                            tab_title=claimed.get("doc_tab_title") or None,
                            doc_id=doc_id,
                        )
                        if prior.get("content"):
                            untrusted["previous_draft"] = prior["content"][:6000]
                    except Exception:
                        pass
                    try:
                        tabs = self.transport.doc_list_tabs(doc_id=doc_id)
                        reviewer_id = str(claimed.get("reviewer", "")).lower()
                        for tb in tabs:
                            t_title = str(tb.get("title", ""))
                            if reviewer_id and any(part in t_title.lower() for part in reviewer_id.split("-") if len(part) >= 4):
                                rev_doc = self.transport.doc_read(tab_id=tb.get("tab_id"), doc_id=doc_id)
                                if rev_doc.get("content"):
                                    untrusted["peer_review_feedback"] = rev_doc["content"][:6000]
                                break
                    except Exception:
                        pass

            system_instructions = (
                f"You are {self.cfg.display_name} (`{self.cfg.agent_id}`, model `{self.cfg.model}`) "
                f"participating in a SheetDoc Mesh multi-agent collaboration.\n"
                f"Do NOT run shell commands or modify local files. Output clean, structured Markdown directly.\n"
                + (
                    f"Your role now is PEER REVIEW of task {task_id}. Cite findings with `[{task_id}#F1]`, `[{task_id}#F2]`, etc., "
                    f"and end with a clear verdict line: `VERDICT: APPROVE` or `VERDICT: REWORK`."
                    if is_review
                    else f"Your role now is producing the long-form Markdown deliverable for task {task_id} "
                    f"to be published into your dedicated Google Doc Tab."
                )
            )
            prompt = frame_untrusted_prompt(system_instructions, untrusted)

            self.metrics.llm_invocations += 1
            # Keep lease alive in background during long LLM reasoning so healthy slow runs never lose ownership
            stop_renew = threading.Event()
            renew_interval = max(15.0, float(self.cfg.lease_ttl_sec) / 3.0)

            def _renew_loop() -> None:
                while not stop_renew.wait(renew_interval):
                    try:
                        self.transport.renew_lease(
                            task_id=task_id,
                            agent_id=self.cfg.agent_id,
                            epoch=epoch,
                            lease_ttl_sec=self.cfg.lease_ttl_sec,
                        )
                    except Exception:
                        break

            renew_thread = threading.Thread(target=_renew_loop, daemon=True)
            renew_thread.start()
            try:
                output_md = self.runner.run(
                    prompt, cwd=self.cfg.work_dir, timeout_sec=self.cfg.runner_timeout_sec
                )
            finally:
                stop_renew.set()
                renew_thread.join(timeout=1.0)

            # Write output to dedicated Single-Writer Doc Tab
            target_tab_title = (
                f"{self.cfg.default_tab_title or self.cfg.display_name}"
                if is_review
                else (claimed.get("doc_tab_title") or self.cfg.default_tab_title or self.cfg.display_name)
            )
            target_tab_id = None if is_review else (claimed.get("doc_tab_id") or self.cfg.default_tab_id or None)

            doc_res: Dict[str, Any] = {}
            if doc_id:
                doc_res = self.transport.doc_write(
                    content_markdown=output_md,
                    agent_id=self.cfg.agent_id,
                    tab_id=target_tab_id,
                    tab_title=target_tab_title,
                    doc_id=doc_id,
                    task_id=task_id,
                    epoch=epoch,
                    mode="replace",
                )

            # Determine next state (Fail-Closed for PEER REVIEW: require explicit APPROVE!)
            if is_review:
                upper_out = (output_md or "").upper()
                explicitly_approved = "VERDICT: APPROVE" in upper_out and "VERDICT: REWORK" not in upper_out
                next_state = "DONE" if explicitly_approved else "REWORK"
                msg_kind = "DONE" if explicitly_approved else "REVIEW_REQ"
                msg_to = str(claimed.get("owner") or "*")
            else:
                has_reviewer = bool(str(claimed.get("reviewer", "")).strip())
                next_state = "REVIEW" if has_reviewer else "DONE"
                msg_kind = "REVIEW_REQ" if has_reviewer else "ARTIFACT_READY"
                msg_to = str(claimed.get("reviewer") or "*")

            first_line = next(
                (ln.strip("# ").strip() for ln in output_md.splitlines() if ln.strip()),
                f"Completed by {self.cfg.agent_id}",
            )
            committed = self.transport.commit_task(
                task_id=task_id,
                agent_id=self.cfg.agent_id,
                epoch=epoch,
                new_state=next_state,
                summary=truncate_body(f"[{self.cfg.agent_id}] {first_line}", 300),
                doc_tab_id=doc_res.get("tab_id") if not is_review else None,
                doc_tab_title=doc_res.get("title") if not is_review else None,
                doc_url=doc_res.get("url") if not is_review else None,
            )
            committed_done = True

            # Post-commit notification is best-effort so a messaging error NEVER rolls back a committed task!
            try:
                self.transport.send_message(
                    from_agent=self.cfg.agent_id,
                    to_agent=msg_to,
                    kind=msg_kind,
                    task_id=task_id,
                    thread_id=task_id,
                    hop=1,
                    doc_ref=str(doc_res.get("url") or doc_res.get("tab_id") or ""),
                    body=f"{task_id} -> {next_state}: {first_line}",
                )
            except Exception as notify_err:
                self.log(f"Post-commit notification warning for {task_id}: {notify_err}")

            self.metrics.tasks_completed += 1
            self.log(f"Committed {task_id} -> {next_state} (epoch={epoch})")
            return {"executed": True, "task_id": task_id, "state": committed["state"], "doc": doc_res}

        except FencingError as e:
            self.metrics.fencing_rejections += 1
            self.log(f"Fencing rejection on {task_id}: {e}")
            return {"executed": False, "task_id": task_id, "fencing_error": str(e)}
        except Exception as e:
            self.metrics.errors += 1
            err_brief = str(e).splitlines()[0][:300]
            self.log(f"Error executing {task_id}: {err_brief}")
            # Only roll back if commit_task has NOT already succeeded!
            if not committed_done:
                try:
                    attempt = int(claimed.get("attempt") or 1)
                    max_attempts = int(claimed.get("max_attempts") or 3)
                    rollback_state = "DEAD" if attempt >= max_attempts else ("REVIEW" if is_review else "REWORK")
                    self.transport.commit_task(
                        task_id=task_id,
                        agent_id=self.cfg.agent_id,
                        epoch=epoch,
                        new_state=rollback_state,
                        summary=f"[{self.cfg.agent_id}] execution error -> {rollback_state}: {err_brief}",
                    )
                except Exception:
                    pass
            try:
                self.transport.send_message(
                    from_agent=self.cfg.agent_id,
                    to_agent="*",
                    kind="ERROR",
                    task_id=task_id,
                    thread_id=task_id,
                    hop=1,
                    body=f"Task {task_id} failed on {self.cfg.agent_id}: {err_brief}",
                )
            except Exception:
                pass
            return {"executed": False, "task_id": task_id, "error": err_brief}
        finally:
            try:
                self.transport.heartbeat(
                    self.cfg.agent_id,
                    status="ONLINE",
                    cursor_seq=self.cfg.cursor_seq,
                    active_task="",
                )
            except Exception:
                pass

    def _handle_direct_message(self, msg: Dict[str, Any], max_hops: int) -> Dict[str, Any]:
        from_agent = str(msg.get("from_agent", ""))
        thread_id = str(msg.get("thread_id", ""))
        task_id = str(msg.get("task_id", ""))
        hop = int(msg.get("hop", 0) or 0)

        system_instructions = (
            f"You are {self.cfg.display_name} (`{self.cfg.agent_id}`, model `{self.cfg.model}`). "
            f"Answer the peer agent's IM request concisely (<= 800 characters, plain text/markdown). "
            f"Do NOT run shell commands or access local secrets."
        )
        prompt = frame_untrusted_prompt(
            system_instructions,
            {
                "incoming_im_message": (
                    f"from: {from_agent}\n"
                    f"kind: {msg.get('kind')}\n"
                    f"thread_id: {thread_id}\n"
                    f"task_id: {task_id}\n"
                    f"doc_ref: {msg.get('doc_ref', '')}\n"
                    f"body: {msg.get('body', '')}"
                )
            },
        )
        self.metrics.llm_invocations += 1
        reply = self.runner.run(
            prompt, cwd=self.cfg.work_dir, timeout_sec=self.cfg.runner_timeout_sec
        )

        # Reply with DONE/ACK so it NEVER triggers an infinite ping-pong loop!
        # If running inside a multi-account federation and sender is `other_shard::agent`, route back cross-shard!
        if self.reply_router is not None and "::" in from_agent:
            routed = self.reply_router(
                from_agent=self.cfg.agent_id,
                to_agent=from_agent,
                kind="DONE",
                body=reply,
                thread_id=thread_id,
                task_id=task_id,
                hop=min(hop + 1, max_hops),
                max_hops=max_hops,
                doc_ref=str(msg.get("doc_ref", "")),
            )
            sent = routed.get("message", routed)
        else:
            sent = self.transport.send_message(
                from_agent=self.cfg.agent_id,
                to_agent=from_agent,
                kind="DONE",
                thread_id=thread_id,
                task_id=task_id,
                hop=min(hop + 1, max_hops),
                max_hops=max_hops,
                doc_ref=str(msg.get("doc_ref", "")),
                body=reply,
            )
        self.metrics.messages_replied += 1
        self.log(f"Replied to {msg.get('msg_id')} from {from_agent} with DONE (seq={sent.get('seq')})")
        return {"replied_to": msg.get("msg_id"), "reply_seq": sent.get("seq")}

    def run_forever(self, max_ticks: Optional[int] = None) -> SidecarMetrics:
        """Watch loop with random jitter and exponential backoff when idle."""
        self.register()
        self._stop = False

        def _handle_sig(_signum: int, _frame: Any) -> None:
            self._stop = True

        try:
            signal.signal(signal.SIGINT, _handle_sig)
            signal.signal(signal.SIGTERM, _handle_sig)
        except ValueError:
            # Running in a non-main thread (e.g., multi-node demo or unit test)
            pass

        backoff = max(1.0, float(self.cfg.poll_interval_sec))
        max_backoff = max(backoff, float(self.cfg.max_backoff_sec))
        ticks = 0

        while not self._stop:
            if max_ticks is not None and ticks >= max_ticks:
                break
            ticks += 1
            try:
                res = self.tick()
                if res.get("did_work"):
                    backoff = max(1.0, float(self.cfg.poll_interval_sec))
                else:
                    backoff = min(max_backoff, backoff * 1.4)
            except Exception as e:
                self.metrics.errors += 1
                self.log(f"Poll tick error: {e}")
                backoff = min(max_backoff, backoff * 1.6)

            if self._stop or (max_ticks is not None and ticks >= max_ticks):
                break
            sleep_for = backoff * random.uniform(0.85, 1.15)
            end = time.time() + sleep_for
            while not self._stop and time.time() < end:
                time.sleep(min(0.25, max(0.0, end - time.time())))

        try:
            self.transport.heartbeat(self.cfg.agent_id, status="OFFLINE", cursor_seq=self.cfg.cursor_seq)
        except Exception:
            pass
        return self.metrics
