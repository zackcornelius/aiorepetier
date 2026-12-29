"""Asynchronous aiohttp WebSocket and REST client for Repetier-Server."""

from __future__ import annotations

import asyncio
import json
import logging
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Self
from urllib.parse import quote

import aiohttp
from yarl import URL

from .exceptions import (
    RepetierAuthenticationError,
    RepetierCommandError,
    RepetierConnectionError,
    RepetierResponseError,
)
from .models import (
    PrinterData,
    PrinterState,
    RepetierEvent,
    ServerInfo,
    WebcamConfig,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

_LOGGER = logging.getLogger(__name__)

DEFAULT_PORT = 3344
DEFAULT_PING_INTERVAL = 10.0
DEFAULT_REQUEST_TIMEOUT = 10.0
DEFAULT_RECONNECT_INITIAL_DELAY = 1.0
DEFAULT_RECONNECT_MAX_DELAY = 60.0

AUTH_REQUIRED_ERROR = "Authorization required"

_REFRESH_TRIGGER_EVENTS = frozenset(
    {
        "activate",
        "deactivate",
        "jobContinued",
        "jobFinished",
        "jobKilled",
        "jobPaused",
        "jobStarted",
        "printerConditionChanged",
        "printerListChanged",
    }
)


def _normalize_host(host: str) -> str:
    """Strip scheme, brackets, and trailing slashes from a host string."""
    cleaned = host.strip().rstrip("/")
    for prefix in ("https://", "http://", "wss://", "ws://"):
        if cleaned.lower().startswith(prefix):
            cleaned = cleaned[len(prefix) :]
            break
    if cleaned.startswith("[") and cleaned.endswith("]"):
        return cleaned[1:-1]
    return cleaned


def _sanitize_url(url: str) -> str:
    """Remove credentials and query parameters from a URL for safe logging."""
    try:
        parsed = URL(url)
    except ValueError:
        return "<invalid-url>"
    return str(parsed.with_user(None).with_password(None).with_query(None))


def _extract_webcams(config_payload: Any) -> tuple[WebcamConfig, ...]:
    """Extract WebcamConfig items from a getPrinterConfig response."""
    data: Any = config_payload
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except ValueError:
            return ()
    if not isinstance(data, dict):
        return ()

    webcams: list[WebcamConfig] = []
    raw_webcams = data.get("webcams")
    if isinstance(raw_webcams, list):
        for entry in raw_webcams:
            if isinstance(entry, dict):
                cam = WebcamConfig.from_api(entry)
                if cam.static_url or cam.dynamic_url:
                    webcams.append(cam)
    elif isinstance(raw_single := data.get("webcam"), dict):
        cam = WebcamConfig.from_api(raw_single)
        if cam.static_url or cam.dynamic_url:
            webcams.append(cam)

    return tuple(webcams)


def _check_error_payload(payload: Any) -> None:
    """Raise a typed exception if a Repetier-Server response contains an error."""
    if not isinstance(payload, dict):
        return
    error = payload.get("error")
    if not error:
        return
    if error == AUTH_REQUIRED_ERROR:
        raise RepetierAuthenticationError("Repetier-Server rejected the API key")
    raise RepetierCommandError(f"Repetier-Server returned error: {error}")


class RepetierClient:
    """Async client for communicating with a Repetier-Server instance."""

    def __init__(
        self,
        host: str,
        *,
        api_key: str,
        port: int = DEFAULT_PORT,
        use_ssl: bool = False,
        verify_ssl: bool = True,
        session: aiohttp.ClientSession | None = None,
        request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
        ping_interval: float = DEFAULT_PING_INTERVAL,
        reconnect_initial_delay: float = DEFAULT_RECONNECT_INITIAL_DELAY,
        reconnect_max_delay: float = DEFAULT_RECONNECT_MAX_DELAY,
    ) -> None:
        """Initialize the Repetier-Server client."""
        self._host = _normalize_host(host)
        self._port = port
        self._api_key = api_key
        self._use_ssl = use_ssl
        self._verify_ssl = verify_ssl
        self._external_session = session is not None
        self._session = session
        self._request_timeout = request_timeout
        self._ping_interval = ping_interval
        self._reconnect_initial_delay = reconnect_initial_delay
        self._reconnect_max_delay = reconnect_max_delay

        http_scheme = "https" if use_ssl else "http"
        ws_scheme = "wss" if use_ssl else "ws"
        self._base_url = URL.build(scheme=http_scheme, host=self._host, port=self._port)
        self._http_base_url = str(self._base_url)
        self._ws_url = str(
            URL.build(
                scheme=ws_scheme, host=self._host, port=self._port, path="/socket/"
            )
        )

        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._connect_lock = asyncio.Lock()
        self._callback_id = 0
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._reader_task: asyncio.Task[None] | None = None
        self._ping_task: asyncio.Task[None] | None = None
        self._listen_task: asyncio.Task[None] | None = None
        self._refresh_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

        self._server_info: ServerInfo | None = None
        self._printers: dict[str, PrinterData] = {}
        self._update_listeners: set[Callable[[], None]] = set()
        self._event_listeners: set[Callable[[RepetierEvent], None]] = set()

    @property
    def host(self) -> str:
        """Return the normalized server host."""
        return self._host

    @property
    def port(self) -> int:
        """Return the server port."""
        return self._port

    @property
    def http_base_url(self) -> str:
        """Return the HTTP(S) base URL of the Repetier-Server instance."""
        return self._http_base_url

    @property
    def auth_headers(self) -> dict[str, str]:
        """Return authentication headers for Repetier-Server HTTP requests."""
        return {"x-api-key": self._api_key}

    @property
    def connected(self) -> bool:
        """Return True if the WebSocket connection is currently open."""
        return self._ws is not None and not self._ws.closed

    @property
    def server_info(self) -> ServerInfo | None:
        """Return the latest fetched server metadata."""
        return self._server_info

    @property
    def printers(self) -> dict[str, PrinterData]:
        """Return a shallow copy of the current printers keyed by slug."""
        return dict(self._printers)

    def _ssl_kwargs(self) -> dict[str, Any]:
        """Return ssl kwargs only for client-owned sessions so external TLS holds."""
        if self._external_session:
            return {}
        return {"ssl": self._verify_ssl}

    def _is_same_origin(self, url: str) -> bool:
        """Return True if the given URL targets this Repetier-Server origin."""
        try:
            parsed = URL(url)
        except ValueError:
            return False
        return (
            parsed.scheme == self._base_url.scheme
            and parsed.host == self._base_url.host
            and parsed.port == self._base_url.port
        )

    def _get_session(self) -> aiohttp.ClientSession:
        """Return the active aiohttp ClientSession, creating one if client-owned."""
        if self._external_session:
            if self._session is None or self._session.closed:
                raise RepetierConnectionError(
                    "Injected aiohttp ClientSession is closed"
                )
            return self._session
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def __aenter__(self) -> Self:
        """Connect to Repetier-Server when entering an async context manager."""
        await self.async_connect()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close the connection and owned session when exiting."""
        await self.async_close()

    def add_update_listener(self, callback: Callable[[], None]) -> Callable[[], None]:
        """Register a callback invoked whenever printer or server state changes."""
        self._update_listeners.add(callback)

        def _remove() -> None:
            self._update_listeners.discard(callback)

        return _remove

    def add_event_listener(
        self, callback: Callable[[RepetierEvent], None]
    ) -> Callable[[], None]:
        """Register a callback invoked for every raw Repetier-Server WebSocket event."""
        self._event_listeners.add(callback)

        def _remove() -> None:
            self._event_listeners.discard(callback)

        return _remove

    def _notify_update_listeners(self) -> None:
        """Invoke all registered update listeners."""
        for listener in tuple(self._update_listeners):
            try:
                listener()
            except Exception:
                _LOGGER.exception("Unhandled error in aiorepetier update listener")

    def _notify_event_listeners(self, event: RepetierEvent) -> None:
        """Invoke all registered raw event listeners."""
        for listener in tuple(self._event_listeners):
            try:
                listener(event)
            except Exception:
                _LOGGER.exception("Unhandled error in aiorepetier event listener")

    async def async_get_server_info(self) -> ServerInfo:
        """Fetch server metadata from the /printer/info HTTP endpoint."""
        session = self._get_session()
        url = f"{self._http_base_url}/printer/info"
        try:
            async with (
                asyncio.timeout(self._request_timeout),
                session.get(
                    url, headers=self.auth_headers, **self._ssl_kwargs()
                ) as response,
            ):
                if response.status in (401, 403):
                    raise RepetierAuthenticationError(
                        "Repetier-Server rejected the API key"
                    )
                if response.status != 200:
                    raise RepetierResponseError(
                        f"Unexpected HTTP {response.status} from /printer/info"
                    )
                payload = await response.json(content_type=None)
        except (aiohttp.ClientError, TimeoutError) as err:
            raise RepetierConnectionError(
                f"Failed to connect to Repetier-Server at {self._http_base_url}"
            ) from err
        except ValueError as err:
            raise RepetierResponseError(
                "Invalid JSON response from /printer/info"
            ) from err

        _check_error_payload(payload)
        if not isinstance(payload, dict) or "serveruuid" not in payload:
            raise RepetierResponseError("Missing serveruuid in /printer/info response")

        info = ServerInfo.from_api(payload)
        self._server_info = info
        return info

    def get_webcam_snapshot_url(self, slug: str, *, cam_index: int = 0) -> str:
        """Return Repetier-Server's proxied JPEG snapshot URL (header auth)."""
        encoded_slug = quote(slug, safe="")
        return f"{self._http_base_url}/printer/camjpg/{encoded_slug}?cam={cam_index}"

    def get_webcam_stream_url(self, slug: str, *, cam_index: int = 0) -> str:
        """Return Repetier-Server's proxied MJPEG stream URL (header auth)."""
        encoded_slug = quote(slug, safe="")
        return f"{self._http_base_url}/printer/cammjpg/{encoded_slug}?cam={cam_index}"

    async def async_get_printer_webcam_snapshot(
        self, slug: str, *, cam_index: int = 0
    ) -> bytes:
        """Fetch a JPEG snapshot via Repetier-Server's built-in webcam proxy."""
        return await self.async_fetch_webcam_snapshot(
            self.get_webcam_snapshot_url(slug, cam_index=cam_index)
        )

    async def async_fetch_webcam_snapshot(self, url: str) -> bytes:
        """Fetch raw image bytes from a printer webcam snapshot URL."""
        session = self._get_session()
        headers = self.auth_headers if self._is_same_origin(url) else None
        try:
            async with (
                asyncio.timeout(self._request_timeout),
                session.get(url, headers=headers, **self._ssl_kwargs()) as response,
            ):
                if response.status in (401, 403):
                    raise RepetierAuthenticationError(
                        "Repetier-Server rejected authentication for webcam snapshot"
                    )
                if response.status != 200:
                    raise RepetierResponseError(
                        f"Unexpected HTTP {response.status} fetching webcam snapshot"
                    )
                return await response.read()
        except (aiohttp.ClientError, TimeoutError) as err:
            raise RepetierConnectionError(
                f"Failed to fetch webcam snapshot from {_sanitize_url(url)}"
            ) from err

    async def async_connect(self) -> None:
        """Connect over WebSocket and load initial server and printer state."""
        async with self._connect_lock:
            if self.connected:
                return

            session = self._get_session()
            params = {"apikey": self._api_key}
            try:
                async with asyncio.timeout(self._request_timeout):
                    ws = await session.ws_connect(
                        self._ws_url,
                        params=params,
                        headers=self.auth_headers,
                        **self._ssl_kwargs(),
                    )
            except aiohttp.WSServerHandshakeError as err:
                if err.status in (401, 403):
                    raise RepetierAuthenticationError(
                        "Repetier-Server rejected WebSocket authentication"
                    ) from err
                raise RepetierConnectionError(
                    f"WebSocket handshake failed with HTTP {err.status}"
                ) from err
            except (aiohttp.ClientError, TimeoutError) as err:
                raise RepetierConnectionError(
                    f"Failed to open WebSocket connection to {self._ws_url}"
                ) from err

            self._ws = ws
            self._reader_task = asyncio.create_task(
                self._reader_loop(ws), name="aiorepetier-reader"
            )
            self._ping_task = asyncio.create_task(
                self._ping_loop(), name="aiorepetier-ping"
            )

            try:
                await self.async_refresh()
            except Exception:
                await self.async_disconnect()
                raise

    async def async_disconnect(self) -> None:
        """Close the active WebSocket connection and cancel background I/O tasks."""
        for task_attr in ("_ping_task", "_reader_task", "_refresh_task"):
            task = getattr(self, task_attr)
            setattr(self, task_attr, None)
            if task is not None and not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

        ws = self._ws
        self._ws = None
        if ws is not None and not ws.closed:
            await ws.close()

        self._fail_pending_requests(
            RepetierConnectionError("WebSocket connection closed")
        )

    async def async_close(self) -> None:
        """Stop listening, disconnect WebSocket, and close owned aiohttp session."""
        await self.stop_listening()
        await self.async_disconnect()
        if not self._external_session and self._session is not None:
            await self._session.close()
            self._session = None

    def start_listening(self) -> asyncio.Task[None]:
        """Start a background task maintaining the WebSocket with auto-reconnect."""
        if self._listen_task is not None and not self._listen_task.done():
            return self._listen_task
        self._stop_event.clear()
        self._listen_task = asyncio.create_task(
            self._listen_loop(), name="aiorepetier-listen"
        )
        return self._listen_task

    async def stop_listening(self) -> None:
        """Stop the background reconnect listener task."""
        self._stop_event.set()
        task = self._listen_task
        self._listen_task = None
        if task is not None and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    async def _listen_loop(self) -> None:
        """Keep the WebSocket connected, reconnecting with exponential backoff."""
        delay = self._reconnect_initial_delay
        while not self._stop_event.is_set():
            try:
                if not self.connected:
                    await self.async_connect()
                    delay = self._reconnect_initial_delay
                    self._notify_update_listeners()
                if self._reader_task is not None:
                    await self._reader_task
            except RepetierAuthenticationError:
                _LOGGER.error(
                    "Repetier-Server authentication failed; stopping listener"
                )
                raise
            except asyncio.CancelledError:
                raise
            except (
                RepetierConnectionError,
                RepetierResponseError,
                RepetierCommandError,
            ) as err:
                _LOGGER.debug("Repetier-Server connection error: %s", err)
            except Exception:
                _LOGGER.exception("Unexpected error in Repetier-Server listener")
            finally:
                await self.async_disconnect()
                self._notify_update_listeners()

            if self._stop_event.is_set():
                break

            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
            delay = min(delay * 2, self._reconnect_max_delay)

    async def _ping_loop(self) -> None:
        """Send periodic keep-alive ping commands over the WebSocket."""
        while True:
            await asyncio.sleep(self._ping_interval)
            if not self.connected:
                return
            try:
                await self.async_send_command("ping")
            except asyncio.CancelledError:
                raise
            except Exception as err:
                _LOGGER.debug("Keep-alive ping failed: %s", err)
                if self._ws is not None and not self._ws.closed:
                    await self._ws.close()
                return

    async def _reader_loop(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        """Read incoming JSON frames and dispatch command replies and push events."""
        try:
            async for msg in ws:
                if msg.type is aiohttp.WSMsgType.TEXT:
                    self._handle_raw_message(msg.data)
                elif msg.type in (
                    aiohttp.WSMsgType.CLOSE,
                    aiohttp.WSMsgType.CLOSING,
                    aiohttp.WSMsgType.CLOSED,
                ):
                    break
                elif msg.type is aiohttp.WSMsgType.ERROR:
                    _LOGGER.debug("WebSocket error frame: %s", ws.exception())
                    break
        finally:
            self._fail_pending_requests(
                RepetierConnectionError("WebSocket reader terminated")
            )

    def _fail_pending_requests(self, error: Exception) -> None:
        """Fail all in-flight command futures with the given exception."""
        for future in self._pending.values():
            if not future.done():
                future.set_exception(error)
        self._pending.clear()

    def _handle_raw_message(self, raw_data: str) -> None:
        """Parse and route a single incoming WebSocket JSON frame."""
        try:
            payload = json.loads(raw_data)
        except ValueError:
            _LOGGER.debug("Ignoring non-JSON WebSocket frame")
            return

        if not isinstance(payload, dict):
            return

        callback_id = payload.get("callback_id")
        if isinstance(callback_id, int) and callback_id > 0:
            future = self._pending.pop(callback_id, None)
            if future is not None and not future.done():
                future.set_result(payload)
            return

        if payload.get("eventList") and isinstance(payload.get("data"), list):
            changed = False
            for item in payload["data"]:
                if isinstance(item, dict):
                    changed |= self._process_event_dict(item)
            if changed:
                self._notify_update_listeners()
            return

        if "event" in payload and self._process_event_dict(payload):
            self._notify_update_listeners()

    def _process_event_dict(self, item: dict[str, Any]) -> bool:
        """Process one server-pushed event object and return True if state changed."""
        event_name = str(item.get("event", ""))
        printer_slug = item.get("printer") or item.get("slug")
        slug_str = str(printer_slug) if printer_slug else None
        event_data = item.get("data")

        event = RepetierEvent(event=event_name, printer=slug_str, data=event_data)
        self._notify_event_listeners(event)

        if event_name in _REFRESH_TRIGGER_EVENTS:
            self._schedule_background_refresh()
            return False

        if event_name == "timer30" and any(
            printer.state in (PrinterState.PRINTING, PrinterState.PAUSED)
            for printer in self._printers.values()
        ):
            self._schedule_background_refresh()
            return False

        if slug_str is None or slug_str not in self._printers:
            return False

        current = self._printers[slug_str]
        updated = current

        if event_name == "state" and isinstance(event_data, dict):
            nested = event_data.get(slug_str, event_data)
            if isinstance(nested, dict):
                updated = current.with_state_update(nested)
        elif event_name == "temp" and isinstance(event_data, dict):
            updated = current.with_temp_event(event_data)
        elif event_name == "move" and isinstance(event_data, dict):
            updated = current.with_state_update(
                {
                    "activeExtruder": current.active_extruder,
                    "x": event_data.get("x", current.x),
                    "y": event_data.get("y", current.y),
                    "z": event_data.get("z", current.z),
                }
            )
        elif (
            event_name == "layerChanged"
            and isinstance(event_data, dict)
            and "layer" in event_data
        ):
            updated = current.with_state_update(
                {
                    "activeExtruder": current.active_extruder,
                    "layer": event_data["layer"],
                }
            )

        if updated != current:
            self._printers[slug_str] = updated
            return True
        return False

    def _schedule_background_refresh(self) -> None:
        """Schedule a coalesced refresh of printer summaries and states."""
        if self._refresh_task is not None and not self._refresh_task.done():
            return
        self._refresh_task = asyncio.create_task(
            self._run_background_refresh(), name="aiorepetier-refresh"
        )

    async def _run_background_refresh(self) -> None:
        """Execute a background refresh triggered by a server push event."""
        try:
            await self.async_refresh(include_server_info=False)
            self._notify_update_listeners()
        except asyncio.CancelledError:
            raise
        except Exception as err:
            _LOGGER.debug("Background refresh failed: %s", err)

    async def async_send_command(
        self,
        action: str,
        data: dict[str, Any] | None = None,
        *,
        printer: str = "",
    ) -> Any:
        """Send a WebSocket command and return its 'data' response payload."""
        if not self.connected or self._ws is None:
            raise RepetierConnectionError("WebSocket is not connected")

        self._callback_id += 1
        callback_id = self._callback_id
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()
        self._pending[callback_id] = future

        frame = {
            "action": action,
            "data": data or {},
            "printer": printer,
            "callback_id": callback_id,
        }
        try:
            async with asyncio.timeout(self._request_timeout):
                await self._ws.send_json(frame)
                response = await future
        except TimeoutError as err:
            raise RepetierCommandError(
                f"Timed out waiting for response to action '{action}'"
            ) from err
        except aiohttp.ClientError as err:
            raise RepetierConnectionError(
                f"Failed to send action '{action}' over WebSocket"
            ) from err
        finally:
            self._pending.pop(callback_id, None)

        _check_error_payload(response)
        response_data = response.get("data")
        _check_error_payload(response_data)
        return response_data

    async def async_list_printers(self) -> list[dict[str, Any]]:
        """Query the list of configured printers via WebSocket."""
        response = await self.async_send_command("listPrinter")
        if not isinstance(response, list):
            raise RepetierResponseError(
                "Expected list response from listPrinter command"
            )
        return [item for item in response if isinstance(item, dict)]

    async def async_get_state_list(
        self, slug: str, *, include_history: bool = False
    ) -> dict[str, Any]:
        """Query detailed printer state via WebSocket."""
        response = await self.async_send_command(
            "stateList",
            {"includeHistory": include_history},
            printer=slug,
        )
        if not isinstance(response, dict):
            raise RepetierResponseError("Expected dict response from stateList command")
        printer_state = response.get(slug, response)
        if not isinstance(printer_state, dict):
            return {}
        return printer_state

    async def async_get_printer_config(self, slug: str) -> dict[str, Any]:
        """Query a printer's configuration JSON via WebSocket."""
        response = await self.async_send_command(
            "getPrinterConfig",
            {"printer": slug},
            printer=slug,
        )
        if isinstance(response, str):
            try:
                parsed = json.loads(response)
            except ValueError as err:
                raise RepetierResponseError(
                    "Invalid JSON string returned by getPrinterConfig"
                ) from err
            if isinstance(parsed, dict):
                return parsed
            return {}
        if isinstance(response, dict):
            return response
        return {}

    async def async_refresh(
        self, *, include_server_info: bool = True, include_configs: bool = True
    ) -> dict[str, PrinterData]:
        """Refresh server info, all printers, their detailed states, and webcams."""
        if include_server_info or self._server_info is None:
            await self.async_get_server_info()

        summaries = await self.async_list_printers()
        updated_printers: dict[str, PrinterData] = {}

        for summary in summaries:
            slug = str(summary["slug"])
            existing = self._printers.get(slug)
            webcams = existing.webcams if existing is not None else ()

            if include_configs:
                try:
                    config_data = await self.async_get_printer_config(slug)
                except (RepetierCommandError, RepetierResponseError):
                    _LOGGER.debug("Could not fetch printer config for %s", slug)
                else:
                    webcams = _extract_webcams(config_data)

            state_data: dict[str, Any] | None = None
            if bool(summary.get("online", 0)):
                state_data = await self.async_get_state_list(slug)

            updated_printers[slug] = PrinterData.from_list_entry(
                summary, state_data=state_data, webcams=webcams
            )

        self._printers = updated_printers
        return dict(self._printers)

    async def async_send_gcode(self, slug: str, gcode: str) -> None:
        """Send a raw G-code command to a printer."""
        await self.async_send_command("send", {"cmd": gcode}, printer=slug)

    async def async_pause_job(self, slug: str, *, message: str = "") -> None:
        """Pause the currently running print job on a printer."""
        payload: dict[str, Any] = {"message": message} if message else {}
        await self.async_send_command("pauseJob", payload, printer=slug)

    async def async_continue_job(self, slug: str) -> None:
        """Resume a paused print job on a printer."""
        await self.async_send_command("continueJob", printer=slug)

    async def async_stop_job(self, slug: str) -> None:
        """Stop/cancel the currently running print job on a printer."""
        await self.async_send_command("stopJob", printer=slug)

    async def async_emergency_stop(self, slug: str) -> None:
        """Trigger an immediate emergency stop on a printer."""
        await self.async_send_command("emergencyStop", printer=slug)

    async def async_activate_printer(self, slug: str) -> None:
        """Activate a printer connection on Repetier-Server."""
        await self.async_send_command("activate", {"printer": slug}, printer=slug)

    async def async_deactivate_printer(self, slug: str) -> None:
        """Deactivate a printer connection on Repetier-Server."""
        await self.async_send_command("deactivate", {"printer": slug}, printer=slug)

    async def async_set_extruder_temperature(
        self, slug: str, temperature: float, *, extruder: int = 0
    ) -> None:
        """Set target temperature (°C) for an extruder."""
        await self.async_send_command(
            "setExtruderTemperature",
            {"temperature": round(temperature), "extruder": extruder},
            printer=slug,
        )

    async def async_set_bed_temperature(
        self, slug: str, temperature: float, *, bed_id: int = 0
    ) -> None:
        """Set target temperature (°C) for a heated bed."""
        await self.async_send_command(
            "setBedTemperature",
            {"temperature": round(temperature), "bedId": bed_id},
            printer=slug,
        )

    async def async_set_chamber_temperature(
        self, slug: str, temperature: float, *, chamber_id: int = 0
    ) -> None:
        """Set target temperature (°C) for a heated chamber."""
        await self.async_send_command(
            "setChamberTemperature",
            {"temperature": round(temperature), "chamberId": chamber_id},
            printer=slug,
        )

    async def async_set_speed_multiply(self, slug: str, speed: int) -> None:
        """Set the print speed multiplier percentage."""
        await self.async_send_command(
            "setSpeedMultiply", {"speed": speed}, printer=slug
        )

    async def async_set_flow_multiply(self, slug: str, flow: int) -> None:
        """Set the extrusion flow multiplier percentage."""
        await self.async_send_command("setFlowMultiply", {"speed": flow}, printer=slug)
