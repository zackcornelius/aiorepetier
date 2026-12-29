"""Tests for real-time WebSocket events, keep-alive pings, and reconnects."""

from __future__ import annotations

import asyncio

import pytest

from aiorepetier import (
    PrinterState,
    RepetierAuthenticationError,
    RepetierClient,
    RepetierEvent,
)

from .conftest import TEST_API_KEY, FakeRepetierServer


async def test_websocket_push_events_update_state(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    updates = 0
    events: list[RepetierEvent] = []
    updated_event = asyncio.Event()

    def _on_update() -> None:
        nonlocal updates
        updates += 1
        updated_event.set()

    async with RepetierClient(host, port=port, api_key=TEST_API_KEY) as client:
        unsub_update = client.add_update_listener(_on_update)
        unsub_event = client.add_event_listener(events.append)

        # Listeners that raise should not break dispatch to other listeners
        def _bad_update() -> None:
            raise RuntimeError("listener boom")

        def _bad_event(_event: RepetierEvent) -> None:
            raise RuntimeError("event boom")

        unsub_bad_update = client.add_update_listener(_bad_update)
        unsub_bad_event = client.add_event_listener(_bad_event)

        # Push incremental temp, move, layerChanged, and state events
        await harness.push_events(
            [
                {
                    "event": "temp",
                    "printer": "Cr10",
                    "data": {"id": 0, "T": 215.0, "S": 220.0, "O": 90.0},
                },
                {
                    "event": "move",
                    "printer": "Cr10",
                    "data": {"x": 10.0, "y": 20.0, "z": 5.5},
                },
                {
                    "event": "layerChanged",
                    "printer": "Cr10",
                    "data": {"layer": 55},
                },
                {
                    "event": "state",
                    "printer": "Cr10",
                    "data": {"Cr10": {"activeExtruder": 1, "speedMultiply": 115}},
                },
                {
                    "event": "temp",
                    "printer": "UnknownPrinter",
                    "data": {"id": 0, "T": 50.0},
                },
            ]
        )
        await asyncio.wait_for(updated_event.wait(), timeout=2.0)

        cr10 = client.printers["Cr10"]
        assert cr10.extruders[0].temp_read == 215.0
        assert cr10.extruders[0].temp_set == 220.0
        assert cr10.x == 10.0
        assert cr10.y == 20.0
        assert cr10.z == 5.5
        assert cr10.layer == 55
        assert cr10.active_extruder == 1
        assert cr10.speed_multiply == 115.0
        assert len(events) == 5

        # Single non-eventList event frame (and an unchanged event that is a no-op)
        updated_event.clear()
        await harness.push_raw(
            '{"callback_id": -1, "event": "layerChanged", "printer": "Cr10", '
            '"data": {"layer": 56}}'
        )
        await asyncio.wait_for(updated_event.wait(), timeout=2.0)
        assert client.printers["Cr10"].layer == 56

        await harness.push_raw(
            '{"callback_id": -1, "event": "layerChanged", "printer": "Cr10", '
            '"data": {"layer": 56}}'
        )
        await harness.push_raw(
            '{"callback_id": -1, "event": "state", "printer": "Cr10", '
            '"data": {"Cr10": "not-a-dict"}}'
        )
        await asyncio.sleep(0.05)

        # Ignore malformed non-JSON frame safely
        await harness.push_raw("not valid json")
        await harness.push_raw("[]")

        # Background refresh failure is logged and tolerated without crashing reader
        harness.command_errors["listPrinter"] = "temporary failure"
        await harness.push_events(
            [{"event": "printerListChanged", "printer": "", "data": {}}]
        )
        await asyncio.sleep(0.05)
        harness.command_errors.pop("listPrinter")

        # Push printerListChanged to trigger background refresh with a new printer
        updated_event.clear()
        harness.printers.append(
            {
                "slug": "Voron",
                "name": "Voron 2.4",
                "active": True,
                "online": 0,
                "paused": False,
                "job": "none",
            }
        )
        await harness.push_events(
            [
                {"event": "printerListChanged", "printer": "", "data": {}},
                {"event": "printerListChanged", "printer": "", "data": {}},
            ]
        )
        await asyncio.wait_for(updated_event.wait(), timeout=2.0)

        assert "Voron" in client.printers
        assert client.printers["Voron"].state is PrinterState.OFF

        # timer30 triggers a refresh while a printer is actively printing
        updated_event.clear()
        harness.printers[0]["done"] = 67.5
        await harness.push_events([{"event": "timer30", "printer": None, "data": {}}])
        await asyncio.wait_for(updated_event.wait(), timeout=2.0)
        assert client.printers["Cr10"].done == 67.5

        unsub_bad_update()
        unsub_bad_event()
        unsub_update()
        unsub_event()
        assert updates >= 3


async def test_ping_failure_triggers_reconnect(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    connected_count = 0
    reconnected = asyncio.Event()

    client = RepetierClient(
        host,
        port=port,
        api_key=TEST_API_KEY,
        ping_interval=0.05,
        request_timeout=0.1,
        reconnect_initial_delay=0.05,
        reconnect_max_delay=0.1,
    )

    def _on_update() -> None:
        nonlocal connected_count
        if client.connected:
            connected_count += 1
            if connected_count >= 2:
                reconnected.set()

    client.add_update_listener(_on_update)
    harness.command_errors["ping"] = "ping failed"
    client.start_listening()

    await asyncio.wait_for(reconnected.wait(), timeout=2.0)
    await client.async_close()


async def test_listener_retries_after_initial_connection_error(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    connected = asyncio.Event()
    harness.ws_handshake_status = 503

    client = RepetierClient(
        host,
        port=port,
        api_key=TEST_API_KEY,
        reconnect_initial_delay=0.05,
        reconnect_max_delay=0.1,
    )

    def _on_update() -> None:
        if client.connected:
            connected.set()

    client.add_update_listener(_on_update)
    client.start_listening()
    await asyncio.sleep(0.08)
    harness.ws_handshake_status = None

    await asyncio.wait_for(connected.wait(), timeout=2.0)
    assert client.connected
    await client.async_close()


async def test_keepalive_ping_and_auto_reconnect(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    reconnected = asyncio.Event()

    client = RepetierClient(
        host,
        port=port,
        api_key=TEST_API_KEY,
        ping_interval=0.05,
        reconnect_initial_delay=0.05,
        reconnect_max_delay=0.2,
    )

    def _on_update() -> None:
        if client.connected:
            reconnected.set()

    client.add_update_listener(_on_update)
    task = client.start_listening()
    assert client.start_listening() is task

    await asyncio.wait_for(reconnected.wait(), timeout=2.0)
    await asyncio.sleep(0.12)
    assert any(cmd["action"] == "ping" for cmd in harness.received_commands)

    # Drop server websocket and confirm automatic reconnect
    reconnected.clear()
    await harness.close_all_websockets()
    await asyncio.wait_for(reconnected.wait(), timeout=2.0)
    assert client.connected

    await client.async_close()


async def test_listener_stops_on_auth_failure(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    _, host, port = fake_server
    client = RepetierClient(
        host,
        port=port,
        api_key="invalid-key",
        reconnect_initial_delay=0.05,
    )
    task = client.start_listening()
    with pytest.raises(RepetierAuthenticationError):
        await asyncio.wait_for(task, timeout=2.0)
    await client.async_close()
