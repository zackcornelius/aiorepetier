# aiorepetier

Asynchronous Python client for [Repetier-Server](https://www.repetier-server.com/) built on `aiohttp`, supporting real-time WebSocket push updates, printer and job controls, temperature/rate setters, and webcam snapshots.

Designed for clean integration with [Home Assistant](https://www.home-assistant.io/) (injectable `aiohttp.ClientSession`, strict typing, push-driven state updates).

## Features

- **Real-time WebSocket push**: Maintains a persistent `/socket/` connection with `callback_id` request multiplexing, 10-second `ping` keep-alive, and exponential-backoff reconnects.
- **Injectable `aiohttp.ClientSession`**: Reuse an application-managed session or let `RepetierClient` manage its own via `async with`.
- **Full typed models**: `ServerInfo`, `PrinterData`, `HeaterState`, `FanState`, `WebcamConfig`, `PrinterState`, and `RepetierEvent`.
- **Printer & job controls**: Pause, continue, stop, emergency stop, activate/deactivate printer, raw G-code, extruder/bed/chamber target temperatures, and speed/flow multipliers.
- **Webcam support**: Discovers configured printer webcams via `getPrinterConfig` and downloads snapshots asynchronously.

## Quick Start

```python
import asyncio
from aiorepetier import RepetierClient


async def main() -> None:
    async with RepetierClient(
        "192.168.1.50",
        api_key="YOUR_API_KEY",
        port=3344,
    ) as client:
        print("Server:", client.server_info)
        for slug, printer in client.printers.items():
            print(slug, printer.name, printer.state, printer.extruders)

        client.add_update_listener(
            lambda: print("Updated:", {k: v.state for k, v in client.printers.items()})
        )
        client.start_listening()
        await asyncio.sleep(30)


asyncio.run(main())
```

## Development

```bash
uv sync --dev
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests
uv build
```

## Automated Releases & PyPI Publishing

This repository uses **Conventional Commits** (`feat:`, `fix:`, `feat!:`) with `release-please` and **PyPI Trusted Publishing (OIDC)**:

1. On PyPI, register a pending Trusted Publisher for `aiorepetier` pointing to your GitHub repo, workflow `release-please.yml`, and environment `pypi`.
2. In GitHub repo settings, create an environment named `pypi` and enable **Allow GitHub Actions to create and approve pull requests** under **Settings → Actions → General**.
3. Merging conventional commits into `main` automatically opens/updates a Release PR; merging that PR tags the release, updates `CHANGELOG.md`, and publishes to PyPI.
