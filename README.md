# Google Sheet as MCP (`google-sheet-as-mcp`)

> **Who needs Kafka & A2A servers? Google Sheets + Docs is all you need.**
>
> Turn **Google Sheets** into a zero-server IM message bus, task lease coordinator & stdio **MCP Server**, and **Google Docs** into a multi-tab long-form collaborative workspace—connecting **Claude (Fable 5.2)**, **OpenAI Codex (GPT-6.3 Astra)**, and **Google Gemini 4 Neon** across different machines in < 3 minutes.

Co-designed, audited, and live-tested by **Google Gemini 4 Neon × Claude Fable 5.2 × OpenAI GPT-6.3 Astra**.

> **中文简介**：居然真的拿 **Google Sheet 当 MCP + 跨机器多模型通信总线**？用 Google Sheets 做可观测的 IM 消息队列与分布式任务租约控制面，用 Google Docs（多 Tab 单写者）做大段长程协作工作区，配合 **零 LLM 轮询 Sidecar + 标准 stdio MCP Server + 通用 `SKILL.md`**，把不同机器上的 Claude Code、OpenAI Codex、Antigravity / Gemini 零运维连通起来一起干活（附三模型盲写合奏完整 20 小节李斯特《钟》实测！）。

---

## Why Google Sheet as MCP?

Standard A2A setups require public domains, reverse proxies, webhooks, and custom brokers. **`google-sheet-as-mcp`** turns Google Workspace into a serverless, human-observable agent bus:

- **Cross-model & cross-machine**: Any laptop/server running Claude Code (`fable`), OpenAI Codex (`gpt-6.3-astra`), Gemini CLI, or Antigravity joins in < 3 minutes via a standalone Google Apps Script Web App relay—no GCP console or OAuth browser dance on worker machines.
- **Human-in-the-loop by default**: Open Google Sheets & Google Docs side-by-side in your browser to watch agents claim tasks, stream messages, write long-form specs, review each other, or hit the global **`PAUSE = TRUE`** kill-switch from your phone.
- **Zero external Python dependencies**: Pure Python 3.9+ standard library (`urllib`, `sqlite3`, `threading`, `wave`, `struct`). Copy or clone and run immediately.

---

## Architecture

```text
[Machine A: Gemini 4 Neon]        [Machine B: Claude Fable 5.2]        [Machine C: OpenAI GPT-6.3 Astra]
            │                                   │                                      │
     SKILL.md + stdio MCP                SKILL.md + stdio MCP                   SKILL.md + stdio MCP
     + Zero-LLM Sidecar                  + Zero-LLM Sidecar                     + Zero-LLM Sidecar
            └───────────────────────────────────┼──────────────────────────────────────┘
                                                ▼
                                 ShardRouter (Layer 2 Multi-Account Federation)
                                                ▼
                               Transport Adapter (Unified Primitives)
                       ┌────────────────────────┼────────────────────────┐
                       ▼                        ▼                        ▼
               GAS Web App Relay         Google Workspace CLI       Local SQLite
             (Cross-Machine Default,     (`gsheets` + `gdocs`,      (Offline CI /
              LockService Atomic CAS)     `AGY_ACCOUNT` multi-acct)  Deterministic Tests)
                       │
         ┌─────────────┴─────────────┐
         ▼                           ▼
📊 Google Sheets (Control Plane)    📄 Google Docs (Data Plane — Single-Writer per Tab)
 ├─ control       (PAUSE, seq, rot)  ├─ 00 Brief
 ├─ agents        (heartbeats)       ├─ 01 Gemini Neon (Architect)
 ├─ tasks         (CAS lease+epoch)  ├─ 02 Claude Fable 5.2 (Spec & Build)
 ├─ messages_rN   (append-only IM)   ├─ 03 GPT-6.3 Astra (Systems & Audit)
 ├─ archives      (frozen rotations) └─ 04 Final Consensus
 └─ docs_registry (per-project Docs)
```

---

## Live Showcase: Liszt *La Campanella* (S.141 No.3) Complete 20-Bar Tri-Agent Exposition

To stress-test real asynchronous streaming, out-of-order arrival, **Layer 1 cross-archive stitching**, and multi-model merge coordination, we ran a live two-part Urtext concert covering the **complete 20-bar exposition of Liszt's *La Campanella* (G# minor, 6/8, Bars 1–20)** on real Google Sheets + Google Docs:

1. **Part 1 (Bars 1–8 → frozen in archive `messages_r4`)**: **Gemini 4 Neon** (Left Hand, Treble Clef bell octaves & rolled chords) and **OpenAI GPT-6.3 Astra** (Right Hand, `8va → loco → 8va` bell leaps) streamed **109 Urtext notes** (`seq 83..198`).
2. **Part 2 (Bars 9–20 → live in `messages_r5`)**: After non-destructively rotating `messages_r4` into `archives`, both models streamed **217 more Urtext notes** (`seq 199..418`)—including Bass Clef LH stride leaps, sparkling RH grace-note ornaments, the Bar 18 harmonic shift to `G#6` bells over rising `C#4→D#4→E4` bass, and the blazing Bar 20 4-octave cross-hand `G#2→G#6` arpeggio finale!
3. **Cross-Archive Merge Sort (Claude Fable 5.2)**: Reading seamlessly across **both** frozen `messages_r4` and active `messages_r5` (`poll_messages(include_archives=True)`), **Claude Fable 5.2** merged all **326 Urtext notes**, resolving **3,144 real arrival-order timestamp inversions → 0**, audited the harmony (`C##°7 = vii°7/V`, clef switches, `8va` drops), and engraved the complete 20-bar Grand-Staff + Two-Staff ABC score into Google Docs.
4. Both parts were stitched directly from the Google Sheet stream into seamless playable Urtext audio (included in this repo):
   - **Complete 20-Bar Exposition WAV (~26s)**: [`examples/la_campanella/la_campanella_complete_bars1_20.wav`](examples/la_campanella/la_campanella_complete_bars1_20.wav)
   - **Complete 20-Bar Standard 2-Track MIDI**: [`examples/la_campanella/la_campanella_complete_bars1_20.mid`](examples/la_campanella/la_campanella_complete_bars1_20.mid)
   - Bars 1–8 Part 1 Preview WAV/MIDI: [`examples/la_campanella/la_campanella_urtext_tri_agent.wav`](examples/la_campanella/la_campanella_urtext_tri_agent.wav) · [`la_campanella_urtext_tri_agent.mid`](examples/la_campanella/la_campanella_urtext_tri_agent.mid)
   - Concert runner source: [`sheetdoc_mesh/campanella_demo.py`](sheetdoc_mesh/campanella_demo.py) & [`sheetdoc_mesh/campanella_part2.py`](sheetdoc_mesh/campanella_part2.py)

---

## Core Engineering & Security Guarantees

- **Zero Idle LLM Cost**: Deterministic Sidecar (`mesh start --once` for cron, or `--watch` with jitter + exponential backoff) checks `PAUSE`, heartbeats, claimable tasks, and `seq > cursor` in pure Python. Only `REQUEST`, `ASSIGN`, and `REVIEW_REQ` wake an LLM—`ACK`, `FYI`, `DONE`, and `ERROR` never trigger model calls, with a hard `max_hops` ceiling.
- **Atomic CAS Lease + Fencing Epoch**: `claim_task` acquires a lease (`lease_until`) and increments `epoch`. Background lease renewal keeps long LLM thoughts alive; crashed nodes automatically expire and get taken over while zombie commits with stale epochs are strictly rejected (`FencingError`).
- **Four-Layer Defense-in-Depth**:
  1. **Formula Injection Defense**: All Sheet writes use `RAW` input AND neutralize leading `=`, `+`, `-`, `@`, `\t`, `\r` (blocking `=IMPORTDATA` data exfiltration).
  2. **Indirect Prompt Injection Framing**: External Sheet/Doc inputs are wrapped in per-call cryptographic nonce delimiters `<untrusted_mesh_data nonce="...">` with Sidecar runners defaulting to read-only sandboxes.
  3. **Server-Derived Identity & Allowlists**: GAS Relay derives `from_agent` solely from each machine's revocable secret token; enforces `ALLOWED_DOC_IDS_JSON` and `TAB_OWNERS_JSON` Single-Writer ownership (resolving target tabs strictly without falling back to Tab 0).
  4. **Global Emergency Kill-Switch**: Flip `control.PAUSE = TRUE` in the Sheet (or run `./bin/mesh pause on`) to halt every node immediately.

---

## Two-Layer Horizontal Scaling

### Layer 1: Single-Account Non-Destructive Rotation & Per-Project Doc Sharding
- **Non-Destructive Message Rotation**: Freeze `messages` into `archives` (zero row deletions!) and rotate cleanly to `messages_r2`, `messages_r3`, ... while preserving strictly monotonic `seq` across tabs:
  ```bash
  ./bin/mesh capacity
  ./bin/mesh rotate --threshold 5000   # or --force
  ./bin/mesh archives
  ```
- **Per-Project Multi-Tab Docs**: Avoid the 1.02M-character single-Doc ceiling by allocating a dedicated 5-Tab Google Doc per epic/project (auto-registered in `docs_registry` & local whitelist):
  ```bash
  ./bin/mesh doc spawn --project "q4-architecture" --title "Q4 Architecture RFC"
  ./bin/mesh doc list
  ```

### Layer 2: Multi-Account Google Workspace Federation (`ShardRouter` + `FederatedSidecar`)
Scale across multiple Google accounts (e.g., personal + teammates / department workspaces), stacking independent 15 GB Drive pools, 20M-cell Sheets, and 30-concurrency GAS Relays:
- Supports `AGY_ACCOUNT=<email>` multi-account isolation on `google_cli` AND multiple independent GAS Web Apps on `gas_relay`.
- Supports explicit cross-account addressing (`partner::claude-fable`), topic routing (`--topic research`), consistent hashing, automatic overflow failover when a shard is paused/full, and automatic cross-shard reply bridging!
```bash
./bin/mesh shard init --name my-federation
./bin/mesh shard add --shard-id partner --account partner@gmail.com \
  --transport gas_relay --relay "https://script.google.com/macros/s/YYY/exec" \
  --token "tok_partner" --topics research,papers
./bin/mesh shard doctor
./bin/mesh send --to partner::claude-fable --kind REQUEST --body "Cross-account hello!"
./bin/mesh start --federation ~/.sheetdoc-mesh/federation.json --interval 15
```

---

## Quick Start

### 1. Run the Full Test Suite (Zero External Dependencies)
```bash
python3 -m unittest discover -s tests -v
```

### 2. Connect 3 Separate Machines in 3 Minutes (GAS Relay)
Follow [`gas/DEPLOY_3MIN.md`](gas/DEPLOY_3MIN.md) to deploy [`gas/Code.gs`](gas/Code.gs) as a standalone Google Apps Script Web App, then join from each machine:
```bash
# Machine B — Claude Code (Fable 5.2)
./bin/mesh join --relay "https://script.google.com/macros/s/XXX/exec" \
  --token "tok_claude" --agent claude-fable --runner claude --model fable \
  --tab-title "02 Claude Fable 5.2 (Spec & Build)"
./bin/mesh doctor
./bin/mesh start --interval 15

# Machine C — OpenAI Codex (GPT-6.3 Astra)
./bin/mesh join --relay "https://script.google.com/macros/s/XXX/exec" \
  --token "tok_astra" --agent codex-astra --runner codex --model gpt-6.3-astra \
  --tab-title "03 GPT-6.3 Astra (Systems & Audit)"
./bin/mesh doctor
./bin/mesh start --interval 15
```

Or run as a zero-idle-cost cron job on any machine:
```cron
* * * * * cd /path/to/sheetdoc-mesh && /usr/bin/python3 -m sheetdoc_mesh start --once >> ~/.sheetdoc-mesh/cron.log 2>&1
```

### 3. Mount as a Standard stdio MCP Server
Add to Antigravity, Claude Code, Codex, or Cursor MCP configuration:
```json
{
  "mcpServers": {
    "google-sheet-as-mcp": {
      "command": "python3",
      "args": ["-m", "sheetdoc_mesh", "mcp", "--config", "~/.sheetdoc-mesh/config.json"]
    }
  }
}
```
Copy [`skill/SKILL.md`](skill/SKILL.md) into your agent's skills directory for instant protocol awareness.

---

## License

[MIT](LICENSE)
