"""HostRunner adapters invoking real Claude Code (Fable 5.2), OpenAI Codex (GPT-6.3 Astra),
and Google Gemini 4 Neon / Antigravity safely across machines.

Key engineering guardrails:
- ALWAYS passes `stdin=subprocess.DEVNULL` so child CLIs never block waiting on stdin EOF
  under cron, launchd, or stdio MCP servers.
- Defaults to read-only sandbox (`plan` for Claude, `read-only` for Codex) so untrusted
  messages from shared Google Sheets/Docs cannot arbitrarily mutate local files or run shell commands.
- Zero external API keys required for Claude Code & Codex CLI (uses user subscriptions via official binaries).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
import glob
import json
import os
import re
import shutil
import subprocess
import tempfile
from typing import Any, Callable, Dict, List, Optional, Tuple
import urllib.request


def _version_key(path: str) -> Tuple[int, ...]:
    nums = [int(n) for n in re.findall(r"\d+", path)]
    return tuple(nums) if nums else (0,)


def expanded_path() -> str:
    home = os.path.expanduser("~")
    extras = [
        os.path.join(home, ".local/bin"),
        os.path.join(home, ".claude/local"),
        os.path.join(home, ".npm-global/bin"),
        os.path.join(home, ".bun/bin"),
        os.path.join(home, ".cargo/bin"),
        "/opt/homebrew/bin",
        "/usr/local/bin",
    ] + glob.glob(os.path.join(home, ".nvm/versions/node/*/bin"))
    current = os.environ.get("PATH", "")
    parts = [p for p in extras if os.path.exists(p)] + current.split(":")
    return ":".join(dict.fromkeys([p for p in parts if p]))


def clean_env() -> Dict[str, str]:
    env = dict(os.environ)
    env["PATH"] = expanded_path()
    for k in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY"):
        if k in env and not env[k].strip():
            del env[k]
    return env


def find_claude_bin() -> Optional[str]:
    direct = shutil.which("claude", path=expanded_path())
    if direct and os.access(direct, os.X_OK):
        return direct
    home = os.path.expanduser("~")
    desktop_bins = sorted(
        glob.glob(
            os.path.join(
                home,
                "Library/Application Support/Claude/claude-code/*/*/claude.app/Contents/MacOS/claude",
            )
        )
        + glob.glob(
            os.path.join(
                home,
                "Library/Application Support/Claude/claude-code/*/claude.app/Contents/MacOS/claude",
            )
        ),
        key=_version_key,
        reverse=True,
    )
    fallback = [os.path.join(home, ".claude/local/claude")]
    for c in desktop_bins + fallback:
        if os.path.isfile(c) and os.access(c, os.X_OK):
            return c
    return None


def find_codex_bin() -> Optional[str]:
    direct = shutil.which("codex", path=expanded_path())
    if direct and os.access(direct, os.X_OK):
        return direct
    home = os.path.expanduser("~")
    candidates = [
        "/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex",
        "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex",
    ]
    plugin_bins = sorted(
        glob.glob(os.path.join(home, ".codex/plugins/*/codex-cli/bin/codex"))
        + glob.glob(os.path.join(home, ".codex/plugins/.*/codex-cli/bin/codex")),
        key=_version_key,
        reverse=True,
    )
    for c in candidates + plugin_bins:
        if os.path.isfile(c) and os.access(c, os.X_OK):
            return c
    return None


def find_gemini_bin() -> Optional[str]:
    for name in ("gemini", "agy"):
        p = shutil.which(name, path=expanded_path())
        if p and os.access(p, os.X_OK):
            return p
    return None


class HostRunner(ABC):
    name: str = "base"

    @abstractmethod
    def health(self) -> Dict[str, Any]:
        """Check availability of this host runner."""

    @abstractmethod
    def run(self, prompt: str, cwd: Optional[str] = None, timeout_sec: int = 180) -> str:
        """Execute a bounded, non-interactive prompt and return the model response text."""


class ClaudeRunner(HostRunner):
    name = "claude"

    def __init__(self, model: str = "fable", allow_write: bool = False) -> None:
        self.model = model or "fable"
        self.allow_write = allow_write

    def health(self) -> Dict[str, Any]:
        bin_path = find_claude_bin()
        if not bin_path:
            return {"runner": "claude", "installed": False, "model": self.model}
        env = clean_env()
        logged_in = False
        version = ""
        try:
            v = subprocess.run([bin_path, "--version"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=6, env=env)
            version = v.stdout.strip()
            a = subprocess.run([bin_path, "auth", "status"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=6, env=env)
            if a.stdout.strip().startswith("{"):
                logged_in = bool(json.loads(a.stdout).get("loggedIn"))
            else:
                logged_in = a.returncode == 0
        except Exception:
            pass
        return {
            "runner": "claude",
            "installed": True,
            "binary": bin_path,
            "version": version,
            "logged_in": logged_in,
            "model": self.model,
        }

    def run(self, prompt: str, cwd: Optional[str] = None, timeout_sec: int = 180) -> str:
        bin_path = find_claude_bin()
        if not bin_path:
            raise RuntimeError("Claude Code CLI not found on this machine.")
        perm_mode = "acceptEdits" if self.allow_write else "plan"
        work_dir = cwd if (cwd and os.path.isdir(cwd)) else os.getcwd()
        cmd = [
            bin_path,
            "-p",
            "--no-session-persistence",
            "--permission-mode",
            perm_mode,
            "--permission-prompts",
            "none",
        ]
        if self.model:
            cmd.extend(["--model", self.model])
        cmd.append(prompt)

        try:
            res = subprocess.run(
                cmd,
                cwd=work_dir,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=timeout_sec,
                env=clean_env(),
            )
        except subprocess.TimeoutExpired as e:
            raise RuntimeError(f"ClaudeRunner ({self.model}) timed out after {timeout_sec}s") from e
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
        detail = (res.stdout + "\n" + res.stderr).strip()
        raise RuntimeError(f"ClaudeRunner failed (exit {res.returncode}): {detail[:500]}")


class CodexRunner(HostRunner):
    name = "codex"

    def __init__(self, model: str = "gpt-6.3-astra", allow_write: bool = False) -> None:
        self.model = model or "gpt-6.3-astra"
        self.allow_write = allow_write

    def health(self) -> Dict[str, Any]:
        bin_path = find_codex_bin()
        if not bin_path:
            return {"runner": "codex", "installed": False, "model": self.model}
        env = clean_env()
        logged_in = False
        version = ""
        try:
            v = subprocess.run([bin_path, "--version"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=6, env=env)
            version = v.stdout.strip()
            a = subprocess.run([bin_path, "login", "status"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=6, env=env)
            logged_in = a.returncode == 0
        except Exception:
            pass
        return {
            "runner": "codex",
            "installed": True,
            "binary": bin_path,
            "version": version,
            "logged_in": logged_in,
            "model": self.model,
        }

    def run(self, prompt: str, cwd: Optional[str] = None, timeout_sec: int = 180) -> str:
        bin_path = find_codex_bin()
        if not bin_path:
            raise RuntimeError("OpenAI Codex CLI not found on this machine.")
        sandbox = "workspace-write" if self.allow_write else "read-only"
        work_dir = cwd if (cwd and os.path.isdir(cwd)) else os.getcwd()
        with tempfile.NamedTemporaryFile(prefix="mesh_codex_", suffix=".txt", delete=False) as tf:
            out_path = tf.name

        cmd = [
            bin_path,
            "exec",
            "-s",
            sandbox,
            "--skip-git-repo-check",
            "--ephemeral",
            "--color",
            "never",
            "-C",
            work_dir,
            "-o",
            out_path,
        ]
        if self.model:
            cmd.extend(["-m", self.model])
        cmd.append(prompt)

        try:
            try:
                res = subprocess.run(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=timeout_sec,
                    env=clean_env(),
                )
            except subprocess.TimeoutExpired as e:
                raise RuntimeError(f"CodexRunner ({self.model}) timed out after {timeout_sec}s") from e
            reply = ""
            if os.path.exists(out_path):
                with open(out_path, "r", encoding="utf-8", errors="replace") as f:
                    reply = f.read().strip()
            if reply:
                return reply
            if res.returncode == 0 and res.stdout.strip():
                return res.stdout.strip()
            detail = (res.stderr or res.stdout).strip()
            raise RuntimeError(f"CodexRunner failed (exit {res.returncode}): {detail[:500]}")
        finally:
            try:
                if os.path.exists(out_path):
                    os.remove(out_path)
            except OSError:
                pass


class GeminiRunner(HostRunner):
    """Adaptive Gemini / Antigravity runner supporting:
    1. In-process callback (when Antigravity Gemini 4 Neon orchestrates directly)
    2. Local `gemini` CLI (headless `-p`)
    3. Antigravity Language Server `ConversationService/CreateConversation` HTTP API
    4. Direct Gemini REST API (`GEMINI_API_KEY`)
    """

    name = "gemini"

    def __init__(
        self,
        model: str = "gemini-4-neon",
        callback: Optional[Callable[[str], str]] = None,
    ) -> None:
        self.model = model or "gemini-4-neon"
        self.callback = callback

    def health(self) -> Dict[str, Any]:
        cli_bin = find_gemini_bin()
        has_ls = bool(os.environ.get("ANTIGRAVITY_LS_ADDRESS") and os.environ.get("ANTIGRAVITY_CSRF_TOKEN"))
        has_api = bool(os.environ.get("GEMINI_API_KEY"))
        return {
            "runner": "gemini",
            "model": self.model,
            "cli_binary": cli_bin,
            "antigravity_ls_available": has_ls,
            "gemini_api_key_set": has_api,
            "in_process_callback": self.callback is not None,
            "installed": bool(cli_bin or has_ls or has_api or self.callback),
        }

    def run(self, prompt: str, cwd: Optional[str] = None, timeout_sec: int = 180) -> str:
        if self.callback is not None:
            return self.callback(prompt)

        cli_bin = find_gemini_bin()
        if cli_bin and os.path.basename(cli_bin) == "gemini":
            work_dir = cwd if (cwd and os.path.isdir(cwd)) else os.getcwd()
            res = subprocess.run(
                [cli_bin, "-p", prompt],
                cwd=work_dir,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=timeout_sec,
                env=clean_env(),
            )
            if res.returncode == 0 and res.stdout.strip():
                return res.stdout.strip()
            raise RuntimeError(f"gemini CLI failed: {(res.stderr or res.stdout)[:800]}")

        api_key = os.environ.get("GEMINI_API_KEY", "").strip()
        if api_key:
            api_model = os.environ.get("GEMINI_API_MODEL", "gemini-2.5-pro")
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{api_model}:generateContent?key={api_key}"
            payload = json.dumps({"contents": [{"parts": [{"text": prompt}]}]}).encode("utf-8")
            req = urllib.request.Request(
                url,
                data=payload,
                method="POST",
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            parts = data["candidates"][0]["content"]["parts"]
            return "\n".join(p.get("text", "") for p in parts if p.get("text")).strip()

        ls_addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
        csrf = os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "").strip()
        if ls_addr and csrf:
            # Dispatch into Antigravity's native ConversationService
            url = f"http://{ls_addr}/product.v1.ConversationService/CreateConversation"
            body = json.dumps(
                {
                    "title": "SheetDoc Mesh Task Wakeup",
                    "model": "pro",
                    "tags": ["sheetdoc-mesh"],
                    "prompt": [{"text": prompt}],
                }
            ).encode("utf-8")
            req = urllib.request.Request(
                url,
                data=body,
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "Connect-Protocol-Version": "1",
                    "x-antigravity-csrf-token": csrf,
                },
            )
            with urllib.request.urlopen(req, timeout=15) as resp:
                conv = json.loads(resp.read().decode("utf-8"))
            cid = conv.get("conversation", {}).get("id", "unknown")
            return f"[Dispatched to Antigravity Conversation {cid}]"

        raise RuntimeError(
            "GeminiRunner has no active execution backend. Install `gemini` CLI, set GEMINI_API_KEY, "
            "run inside Antigravity, or use interactive MCP/SKILL mode."
        )


class MockRunner(HostRunner):
    name = "mock"

    def __init__(self, label: str = "MockAgent", handler: Optional[Callable[[str], str]] = None) -> None:
        self.label = label
        self.handler = handler
        self.calls: List[str] = []

    def health(self) -> Dict[str, Any]:
        return {"runner": "mock", "installed": True, "label": self.label}

    def run(self, prompt: str, cwd: Optional[str] = None, timeout_sec: int = 30) -> str:
        self.calls.append(prompt)
        if self.handler:
            return self.handler(prompt)
        return f"## Deliverable by {self.label}\n\nProcessed task cleanly (prompt chars: {len(prompt)})."


def create_runner(
    runner_name: str,
    model: str = "",
    allow_write: bool = False,
    callback: Optional[Callable[[str], str]] = None,
) -> HostRunner:
    kind = (runner_name or "mock").strip().lower()
    if kind == "claude":
        return ClaudeRunner(model=model or "fable", allow_write=allow_write)
    if kind == "codex":
        return CodexRunner(model=model or "gpt-6.3-astra", allow_write=allow_write)
    if kind == "gemini":
        return GeminiRunner(model=model or "gemini-4-neon", callback=callback)
    if kind == "mock":
        return MockRunner(label=model or "mock-agent", handler=callback)
    raise ValueError(f"Unknown runner: {runner_name}")
