# kiro-mcp-proxy

Transparent JSON-RPC proxy with hot-reload for MCP servers. Cross-platform, zero dependencies (stdlib only).

Part of the [kiro-mcp-servers](https://github.com/virgilio-murillo/kiro-mcp-servers) collection.

## Features

- Proxies stdio-based MCP servers transparently
- Injects a `reload_server` tool that kills and respawns the child process
- Zero external dependencies — Python stdlib only

## Requirements

- Python 3.10+

## Install

```bash
pip install -e .
```

## Usage

```bash
mcp-proxy -- <command> [args...]
```
