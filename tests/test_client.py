"""End-to-end HTTP and WebSocket tests for RepetierClient."""

from __future__ import annotations

import aiohttp
import pytest

from aiorepetier import (
    PrinterState,
    RepetierAuthenticationError,
    RepetierClient,
    RepetierCommandError,
    RepetierConnectionError,
    RepetierResponseError,
)
from aiorepetier.client import _extract_webcams, _sanitize_url

from .conftest import TEST_API_KEY, TEST_SERVER_UUID, FakeRepetierServer


async def test_connect_refresh_and_context_manager(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    async with RepetierClient(
        f"http://{host}/",
        port=port,
        api_key=TEST_API_KEY,
    ) as client:
        assert client.connected
        assert client.host == host
        assert client.port == port
        assert client.http_base_url == f"http://{host}:{port}"
        assert client.server_info is not None
        assert client.server_info.server_uuid == TEST_SERVER_UUID
        assert client.server_info.name == "Repetier-Server Pro"

        printers = client.printers
        assert set(printers) == {"Cr10", "Little_Brother"}

        cr10 = printers["Cr10"]
        assert cr10.state is PrinterState.PRINTING
        assert cr10.firmware == "Marlin"
        assert cr10.extruders[0].temp_read == 210.2
        assert cr10.heated_beds[0].temp_read == 60.1
        assert cr10.heated_chambers[0].temp_read == 35.0
        assert cr10.fans[0].on is True
        assert len(cr10.webcams) == 1
        assert cr10.webcams[0].static_url == "http://127.0.0.1/webcam/snapshot.jpg"

        lb = printers["Little_Brother"]
        assert lb.state is PrinterState.OFF
        assert len(lb.webcams) == 1
        assert lb.webcams[0].static_url == "http://127.0.0.1/webcam/lb.jpg"

        # Calling connect again while connected is a no-op
        await client.async_connect()
        assert harness.received_commands


async def test_injected_session_not_closed_and_closed_raises(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    _, host, port = fake_server
    async with aiohttp.ClientSession() as session:
        client = RepetierClient(
            host,
            port=port,
            api_key=TEST_API_KEY,
            session=session,
            verify_ssl=False,
        )
        await client.async_connect()
        assert client.server_info is not None
        await client.async_close()
        assert not client.connected
        assert not session.closed

    # After external session is closed, client refuses to create an unmanaged one
    with pytest.raises(RepetierConnectionError, match="closed"):
        await client.async_get_server_info()


async def test_control_commands_and_webcam_snapshot(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    async with RepetierClient(host, port=port, api_key=TEST_API_KEY) as client:
        harness.received_commands.clear()

        await client.async_pause_job("Cr10", message="Filament check")
        await client.async_continue_job("Cr10")
        await client.async_stop_job("Cr10")
        await client.async_emergency_stop("Cr10")
        await client.async_activate_printer("Cr10")
        await client.async_deactivate_printer("Cr10")
        await client.async_set_extruder_temperature("Cr10", 215.4, extruder=0)
        await client.async_set_bed_temperature("Cr10", 65.0, bed_id=0)
        await client.async_set_chamber_temperature("Cr10", 45.0, chamber_id=0)
        await client.async_send_gcode("Cr10", "G28")
        await client.async_set_speed_multiply("Cr10", 120)
        await client.async_set_flow_multiply("Cr10", 95)

        actions = [
            (c["action"], c["printer"], c["data"]) for c in harness.received_commands
        ]
        assert actions == [
            ("pauseJob", "Cr10", {"message": "Filament check"}),
            ("continueJob", "Cr10", {}),
            ("stopJob", "Cr10", {}),
            ("emergencyStop", "Cr10", {}),
            ("activate", "Cr10", {"printer": "Cr10"}),
            ("deactivate", "Cr10", {"printer": "Cr10"}),
            ("setExtruderTemperature", "Cr10", {"temperature": 215, "extruder": 0}),
            ("setBedTemperature", "Cr10", {"temperature": 65, "bedId": 0}),
            ("setChamberTemperature", "Cr10", {"temperature": 45, "chamberId": 0}),
            ("send", "Cr10", {"cmd": "G28"}),
            ("setSpeedMultiply", "Cr10", {"speed": 120}),
            ("setFlowMultiply", "Cr10", {"speed": 95}),
        ]

        assert client.get_webcam_stream_url("Cr10", cam_index=0) == (
            f"{client.http_base_url}/printer/cammjpg/Cr10?cam=0"
        )
        assert client.get_webcam_snapshot_url("My Printer", cam_index=1) == (
            f"{client.http_base_url}/printer/camjpg/My%20Printer?cam=1"
        )
        assert TEST_API_KEY not in client.get_webcam_stream_url("Cr10")
        assert client.auth_headers == {"x-api-key": TEST_API_KEY}
        image = await client.async_get_printer_webcam_snapshot("Cr10")
        assert image == harness.webcam_bytes
        assert harness.last_webcam_headers.get("x-api-key") == TEST_API_KEY


async def test_authentication_errors(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    client = RepetierClient(host, port=port, api_key="wrong-key")
    with pytest.raises(RepetierAuthenticationError):
        await client.async_connect()
    assert not client.connected
    await client.async_close()

    harness.ws_handshake_status = 401
    client2 = RepetierClient(host, port=port, api_key=TEST_API_KEY)
    with pytest.raises(RepetierAuthenticationError):
        await client2.async_connect()
    await client2.async_close()

    harness.ws_handshake_status = 500
    client3 = RepetierClient(host, port=port, api_key=TEST_API_KEY)
    with pytest.raises(RepetierConnectionError, match="HTTP 500"):
        await client3.async_connect()
    await client3.async_close()


async def test_edge_case_responses_and_config_parsing(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    harness.configs["Cr10"] = "not-json"
    harness.command_errors["getPrinterConfig"] = "unsupported"

    async with RepetierClient(host, port=port, api_key=TEST_API_KEY) as client:
        # getPrinterConfig error during refresh is tolerated gracefully
        assert client.printers["Cr10"].webcams == ()

        harness.command_errors.pop("getPrinterConfig")
        with pytest.raises(RepetierResponseError, match="Invalid JSON"):
            await client.async_get_printer_config("Cr10")

        harness.configs["Cr10"] = "[1, 2, 3]"
        assert await client.async_get_printer_config("Cr10") == {}

        harness.configs["Cr10"] = 42
        assert await client.async_get_printer_config("Cr10") == {}

        harness.states["Cr10"] = "bad-state"  # type: ignore[assignment]
        assert await client.async_get_state_list("Cr10") == {}

        harness.printers = "not-a-list"  # type: ignore[assignment]
        with pytest.raises(RepetierResponseError, match="Expected list"):
            await client.async_list_printers()


def test_extract_webcams_edge_cases() -> None:
    assert _extract_webcams("not-json") == ()
    assert _extract_webcams(["not-a-dict"]) == ()
    assert _extract_webcams('{"webcams": ["skip", {"staticUrl": ""}]}') == ()
    assert _extract_webcams({"webcam": {"staticUrl": "", "dynamicUrl": ""}}) == ()
    cams = _extract_webcams('{"webcam": {"dynamicUrl": "http://cam/stream"}}')
    assert len(cams) == 1
    assert cams[0].dynamic_url == "http://cam/stream"


async def test_http_and_command_error_handling(
    fake_server: tuple[FakeRepetierServer, str, int],
) -> None:
    harness, host, port = fake_server
    client = RepetierClient(
        host,
        port=port,
        api_key=TEST_API_KEY,
        request_timeout=0.3,
    )

    with pytest.raises(RepetierConnectionError):
        await client.async_send_command("ping")

    harness.info_status = 403
    with pytest.raises(RepetierAuthenticationError):
        await client.async_get_server_info()

    harness.info_status = 500
    with pytest.raises(RepetierResponseError):
        await client.async_get_server_info()

    harness.info_status = 200
    harness.info_payload = "not-json"
    with pytest.raises(RepetierResponseError):
        await client.async_get_server_info()

    harness.info_payload = {"name": "Missing UUID"}
    with pytest.raises(RepetierResponseError):
        await client.async_get_server_info()

    harness.webcam_status = 401
    with pytest.raises(RepetierAuthenticationError):
        await client.async_fetch_webcam_snapshot(
            f"{client.http_base_url}/webcam/snapshot.jpg"
        )

    harness.webcam_status = 404
    with pytest.raises(RepetierResponseError):
        await client.async_fetch_webcam_snapshot(
            f"{client.http_base_url}/webcam/snapshot.jpg"
        )

    # Restore valid info and test command error + timeout
    harness.info_payload = {
        "name": "Repetier-Server Pro",
        "servername": "Beacon",
        "serveruuid": TEST_SERVER_UUID,
        "version": "1.4.4",
    }
    await client.async_connect()

    harness.command_errors["stopJob"] = "No job running"
    with pytest.raises(RepetierCommandError, match="No job running"):
        await client.async_stop_job("Cr10")

    harness.drop_next_command = "ping"
    with pytest.raises(RepetierCommandError, match="Timed out"):
        await client.async_send_command("ping")

    await client.async_close()


async def test_connection_failure_on_unreachable_port() -> None:
    client = RepetierClient(
        "127.0.0.1", port=1, api_key=TEST_API_KEY, request_timeout=0.5
    )
    with pytest.raises(RepetierConnectionError):
        await client.async_get_server_info()
    with pytest.raises(RepetierConnectionError):
        await client.async_connect()
    with pytest.raises(RepetierConnectionError) as exc_info:
        await client.async_fetch_webcam_snapshot(
            f"http://user:pass@127.0.0.1:1/snap.jpg?apikey={TEST_API_KEY}"
        )
    assert TEST_API_KEY not in str(exc_info.value)
    assert "pass" not in str(exc_info.value)
    await client.async_close()


def test_ipv6_and_url_sanitization() -> None:
    client = RepetierClient("[2001:db8::1]", port=3344, api_key=TEST_API_KEY)
    assert client.host == "2001:db8::1"
    assert client.http_base_url == "http://[2001:db8::1]:3344"
    assert _sanitize_url("http://u:p@host:8080/cam?token=secret") == (
        "http://host:8080/cam"
    )
    assert _sanitize_url("http://[::1") == "<invalid-url>"
    assert not client._is_same_origin("http://other-host:8080/snap.jpg")
    assert not client._is_same_origin("http://[::1")
