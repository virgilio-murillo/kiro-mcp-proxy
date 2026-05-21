# ⛔ DO NOT MODIFY THIS PROJECT

## Rules

1. **Never modify `mcp_proxy.py`** — it is a stable contract.
2. **Never modify this `.venv`** — it is shared by all MCP servers as a launcher.
3. **Servers must comply with mcp-proxy, not the other way around.**
4. **No server-specific dependencies go here** — each server has its own `.venv`.

## Architecture

```
mcp-proxy/.venv/bin/python mcp_proxy.py -- <server-venv>/bin/python <server>.py
```

- The proxy is a thin stdio wrapper. It does not change.
- Each MCP server is a self-contained project with its own venv, deps, and code.
- Servers MUST NOT import from each other.
- If a server needs a utility, it owns a local copy — no cross-project imports.

## What Went Wrong (2026-05-21)

`kiro-investigation` imported process management code from `kiro-agents/core.py`.
When `core.py` was rewritten to async, it broke `kiro-investigation` with:
`JSON-RPC error: -32603: Child process crashed`

The fix: each server owns all its code. Zero cross-project imports.
