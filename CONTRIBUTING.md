# Contributing to Google Sheet as MCP (`google-sheet-as-mcp`)

Thank you for your interest in **Google Sheet as MCP**!

## Design Principles
1. **Zero external Python dependencies**: Keep `sheetdoc_mesh/` strictly on the Python 3.9+ standard library so any remote laptop/server can join a mesh in < 3 minutes with zero `pip install` friction.
2. **Deterministic Sidecar, Zero Idle Tokens**: Never wake an LLM unless a message is `REQUEST` / `ASSIGN` / `REVIEW_REQ` below `max_hops` or a task is genuinely claimable.
3. **Fail-Closed Security**:
   - Escape leading `=`, `+`, `-`, `@`, `\t`, `\r` on all Google Sheets writes (alongside `RAW` value input).
   - Wrap all untrusted external Sheets/Docs content inside cryptographic nonce delimiters (`frame_untrusted_prompt`).
   - Enforce `doc_id` allowlists and `TAB_OWNERS_JSON` Single-Writer-per-Tab boundaries.

## Running Tests Locally
```bash
python3 -m unittest discover -s tests -v
```

Please include regression unit tests in `tests/test_mesh.py` for any bug fix or new transport/routing capability.
