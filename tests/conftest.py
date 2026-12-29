"""Shared fixtures and fake Repetier-Server aiohttp test harness."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest
from aiohttp import WSMsgType, web
from aiohttp.test_utils import TestServer

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

TEST_API_KEY = "test-api-key-12345"
TEST_SERVER_UUID = "f4e71ab7-8f29-41e4-8377-1b63f44c3eb2"


class FakeRepetierServer:
    """In-process aiohttp server emulating Repetier-Server HTTP + WebSocket API."""

    def __init__(self) -> None:
        """Initialize fake server state."""
        self.api_key = TEST_API_KEY
        self.info_status = 200
        self.info_payload: dict[str, Any] | str = {
            "name": "Repetier-Server Pro",
            "servername": "Beacon",
            "serveruuid": TEST_SERVER_UUID,
            "version": "1.4.4",
            "printers": [],
        }
        self.printers: list[dict[str, Any]] = [
            {
                "slug": "Cr10",
                "name": "Cr10",
                "active": True,
                "online": 1,
                "paused": False,
                "pauseState": 0,
                "job": "benchy.gcode",
                "jobid": 1,
                "done": 45.5,
                "start": 1700000000.0,
                "printTime": 3600.0,
                "printedTimeComp": 1638.0,
                "ofLayer": 120,
                "linesSend": 45000,
                "totalLines": 100000,
            },
            {
                "slug": "Little_Brother",
                "name": "Little Brother",
                "active": True,
                "online": 0,
                "paused": False,
                "pauseState": 0,
                "job": "none",
            },
        ]
        self.states: dict[str, dict[str, Any]] = {
            "Cr10": {
                "activeExtruder": 0,
                "firmware": "Marlin",
                "firmwareURL": "https://marlinfw.org/",
                "flowMultiply": 98,
                "speedMultiply": 105,
                "hasXHome": True,
                "hasYHome": True,
                "hasZHome": True,
                "layer": 52,
                "lights": 1,
                "powerOn": True,
                "sdcardMounted": False,
                "x": 120.5,
                "y": 75.25,
                "z": 40.1,
                "extruder": [
                    {"error": 0, "output": 62.5, "tempRead": 210.2, "tempSet": 210.0}
                ],
                "heatedBeds": [
                    {"error": 0, "output": 20.0, "tempRead": 60.1, "tempSet": 60.0}
                ],
                "heatedChambers": [
                    {"error": 0, "output": 10.0, "tempRead": 35.0, "tempSet": 40.0}
                ],
                "fans": [{"on": True, "voltage": 255}],
            }
        }
        self.configs: dict[str, Any] = {
            "Cr10": json.dumps(
                {
                    "webcams": [
                        {
                            "staticUrl": "http://127.0.0.1/webcam/snapshot.jpg",
                            "dynamicUrl": "http://127.0.0.1/webcam/stream.mjpg",
                            "reloadInterval": 5,
                            "method": 0,
                        }
                    ]
                }
            ),
            "Little_Brother": {
                "webcam": {
                    "staticUrl": "http://127.0.0.1/webcam/lb.jpg",
                    "dynamicUrl": "",
                }
            },
        }
        self.webcam_bytes = b"\xff\xd8\xff\xe0fake-jpeg-bytes"
        self.webcam_status = 200
        self.last_webcam_headers: dict[str, str] = {}
        self.ws_handshake_status: int | None = None
        self.received_commands: list[dict[str, Any]] = []
        self.active_websockets: list[web.WebSocketResponse] = []
        self.command_errors: dict[str, str] = {}
        self.drop_next_command: str | None = None

    def create_app(self) -> web.Application:
        """Build the aiohttp web application."""
        app = web.Application()
        app.router.add_get("/printer/info", self._handle_info)
        app.router.add_get("/printer/camjpg/{slug}", self._handle_webcam)
        app.router.add_get("/webcam/snapshot.jpg", self._handle_webcam)
        app.router.add_get("/socket/", self._handle_socket)
        return app

    async def _handle_info(self, request: web.Request) -> web.Response:
        if self.info_status != 200:
            return web.Response(status=self.info_status, text="error")
        if isinstance(self.info_payload, str):
            return web.Response(text=self.info_payload, content_type="application/json")
        return web.json_response(self.info_payload)

    async def _handle_webcam(self, request: web.Request) -> web.Response:
        self.last_webcam_headers = dict(request.headers)
        if self.webcam_status != 200:
            return web.Response(status=self.webcam_status, text="error")
        return web.Response(body=self.webcam_bytes, content_type="image/jpeg")

    async def _handle_socket(self, request: web.Request) -> web.StreamResponse:
        if self.ws_handshake_status is not None:
            return web.Response(status=self.ws_handshake_status, text="handshake error")

        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.active_websockets.append(ws)
        provided_key = request.query.get("apikey") or request.headers.get("x-api-key")

        try:
            async for msg in ws:
                if msg.type is not WSMsgType.TEXT:
                    continue
                frame = json.loads(msg.data)
                action = frame.get("action")
                callback_id = frame.get("callback_id", 0)
                printer = frame.get("printer", "")
                self.received_commands.append(frame)

                if provided_key != self.api_key:
                    await ws.send_json(
                        {
                            "callback_id": callback_id,
                            "data": {"error": "Authorization required"},
                        }
                    )
                    continue

                if self.drop_next_command == action:
                    self.drop_next_command = None
                    continue

                if action in self.command_errors:
                    await ws.send_json(
                        {
                            "callback_id": callback_id,
                            "data": {"error": self.command_errors[action]},
                        }
                    )
                    continue

                if action == "ping":
                    await ws.send_json({"callback_id": callback_id, "data": {}})
                elif action == "listPrinter":
                    await ws.send_json(
                        {"callback_id": callback_id, "data": self.printers}
                    )
                elif action == "stateList":
                    state = self.states.get(printer, {})
                    await ws.send_json(
                        {"callback_id": callback_id, "data": {printer: state}}
                    )
                elif action == "getPrinterConfig":
                    await ws.send_json(
                        {
                            "callback_id": callback_id,
                            "data": self.configs.get(printer, "{}"),
                        }
                    )
                else:
                    await ws.send_json({"callback_id": callback_id, "data": {}})
        finally:
            if ws in self.active_websockets:
                self.active_websockets.remove(ws)

        return ws

    async def push_events(self, events: list[dict[str, Any]]) -> None:
        """Push a Repetier-Server eventList frame to all connected WebSockets."""
        payload = {"callback_id": -1, "eventList": True, "data": events}
        for ws in list(self.active_websockets):
            await ws.send_json(payload)

    async def push_raw(self, text: str) -> None:
        """Push a raw text frame to all connected WebSockets."""
        for ws in list(self.active_websockets):
            await ws.send_str(text)

    async def close_all_websockets(self) -> None:
        """Force-close all active server WebSockets."""
        for ws in list(self.active_websockets):
            await ws.close()


@pytest.fixture
async def fake_server() -> AsyncIterator[tuple[FakeRepetierServer, str, int]]:
    """Start an in-process fake Repetier-Server instance."""
    harness = FakeRepetierServer()
    server = TestServer(harness.create_app())
    await server.start_server()
    assert server.port is not None
    try:
        yield harness, server.host, server.port
    finally:
        await harness.close_all_websockets()
        await server.close()
