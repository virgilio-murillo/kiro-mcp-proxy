# Push Rules

## Platforms
macOS (ARM64, Homebrew) + Arch Linux (x86_64, Wayland)

## Hard Rules
- NEVER hardcode /opt/homebrew — use `if platform.system() == "Darwin"` guard
- NEVER use absolute paths — use os.path.expanduser("~") or Path.home()
- ALL signal handling must work on both platforms (SIGUSR1, SIGTERM, SIGINT are POSIX-safe)
- asyncio APIs must be compatible with Python 3.11+ on both platforms

## Before Committing
```bash
python3 -c "import ast; ast.parse(open('mcp_proxy.py').read()); print('syntax OK')"
```

## Forbidden Patterns
- /opt/homebrew (without platform guard)
- /Users/ or /home/ (hardcoded absolute paths)
- subprocess.*osascript (this file should never need it)

## Cross-Machine Test
If the other machine is reachable, test there too. If not, the relay will queue it.
