"""Typed data models for Repetier-Server."""

from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import Any


class PrinterState(StrEnum):
    """Operational state of a Repetier-Server printer."""

    OFF = "off"
    IDLE = "idle"
    PRINTING = "printing"
    PAUSED = "paused"


@dataclass(frozen=True, slots=True)
class ServerInfo:
    """Metadata describing a Repetier-Server instance."""

    name: str
    server_name: str
    server_uuid: str
    version: str

    @classmethod
    def from_api(cls, data: dict[str, Any]) -> "ServerInfo":
        """Create a ServerInfo from a /printer/info payload."""
        return cls(
            name=str(data.get("name", "Repetier-Server")),
            server_name=str(data.get("servername", "")),
            server_uuid=str(data["serveruuid"]),
            version=str(data.get("version", "")),
        )


@dataclass(frozen=True, slots=True)
class HeaterState:
    """Telemetry for a single extruder, heated bed, or heated chamber."""

    temp_read: float
    temp_set: float
    output: float
    error: int = 0

    @classmethod
    def from_api(cls, data: dict[str, Any]) -> "HeaterState":
        """Create a HeaterState from a stateList heater entry."""
        return cls(
            temp_read=float(data.get("tempRead", 0.0)),
            temp_set=float(data.get("tempSet", 0.0)),
            output=float(data.get("output", 0.0)),
            error=int(data.get("error", 0)),
        )


@dataclass(frozen=True, slots=True)
class FanState:
    """Telemetry for a printer fan."""

    on: bool
    voltage: int

    @classmethod
    def from_api(cls, data: dict[str, Any]) -> "FanState":
        """Create a FanState from a stateList fan entry."""
        return cls(
            on=bool(data.get("on", False)),
            voltage=int(data.get("voltage", 0)),
        )


@dataclass(frozen=True, slots=True)
class WebcamConfig:
    """Webcam configuration for a Repetier-Server printer."""

    static_url: str | None = None
    dynamic_url: str | None = None
    reload_interval: int | None = None
    method: int | None = None

    @classmethod
    def from_api(cls, data: dict[str, Any]) -> "WebcamConfig":
        """Create a WebcamConfig from a Repetier-Server printer config block."""
        static_url = data.get("staticUrl") or None
        dynamic_url = data.get("dynamicUrl") or None
        reload_interval = data.get("reloadInterval")
        method = data.get("method")
        return cls(
            static_url=str(static_url) if static_url else None,
            dynamic_url=str(dynamic_url) if dynamic_url else None,
            reload_interval=(
                int(reload_interval) if reload_interval is not None else None
            ),
            method=int(method) if method is not None else None,
        )


@dataclass(frozen=True, slots=True)
class RepetierEvent:
    """An asynchronous event pushed by Repetier-Server over WebSocket."""

    event: str
    printer: str | None
    data: Any


def _compute_printer_state(
    *, online: bool, job: str | None, paused: bool
) -> PrinterState:
    """Compute the normalized operational state of a printer."""
    if not online:
        return PrinterState.OFF
    if job is None:
        return PrinterState.IDLE
    if paused:
        return PrinterState.PAUSED
    return PrinterState.PRINTING


def _normalize_job_name(raw_job: Any) -> str | None:
    """Normalize Repetier-Server's 'none' sentinel to None."""
    if raw_job in (None, "", "none"):
        return None
    return str(raw_job)


def _optional_float(value: Any) -> float | None:
    """Convert an optional numeric value to float."""
    return float(value) if value is not None else None


def _optional_int(value: Any) -> int | None:
    """Convert an optional numeric value to int."""
    return int(value) if value is not None else None


@dataclass(frozen=True, slots=True)
class PrinterData:
    """Normalized state and telemetry for a single Repetier-Server printer."""

    slug: str
    name: str
    active: bool = False
    online: bool = False
    state: PrinterState = PrinterState.OFF
    paused: bool = False
    pause_state: int | None = None
    firmware: str | None = None
    firmware_url: str | None = None
    active_extruder: int = 0
    has_x_home: bool = False
    has_y_home: bool = False
    has_z_home: bool = False
    x: float = 0.0
    y: float = 0.0
    z: float = 0.0
    speed_multiply: float = 100.0
    flow_multiply: float = 100.0
    power_on: bool = False
    lights: int = 0
    sdcard_mounted: bool = False
    job: str | None = None
    job_id: int | None = None
    done: float | None = None
    start: float | None = None
    print_time: float | None = None
    printed_time_comp: float | None = None
    layer: int = 0
    total_layers: int | None = None
    lines_sent: int | None = None
    total_lines: int | None = None
    extruders: tuple[HeaterState, ...] = ()
    heated_beds: tuple[HeaterState, ...] = ()
    heated_chambers: tuple[HeaterState, ...] = ()
    fans: tuple[FanState, ...] = ()
    webcams: tuple[WebcamConfig, ...] = field(default=())

    @classmethod
    def from_list_entry(
        cls,
        summary: dict[str, Any],
        state_data: dict[str, Any] | None = None,
        webcams: tuple[WebcamConfig, ...] = (),
    ) -> "PrinterData":
        """Build PrinterData from listPrinter summary and optional stateList data."""
        online = bool(summary.get("online", 0))
        job = _normalize_job_name(summary.get("job"))
        paused = bool(summary.get("paused", False))
        state = _compute_printer_state(online=online, job=job, paused=paused)

        base = cls(
            slug=str(summary["slug"]),
            name=str(summary.get("name", summary["slug"])),
            active=bool(summary.get("active", False)),
            online=online,
            state=state,
            paused=paused,
            pause_state=_optional_int(summary.get("pauseState")),
            job=job,
            job_id=_optional_int(summary.get("jobid")),
            done=_optional_float(summary.get("done")),
            start=_optional_float(summary.get("start")),
            print_time=_optional_float(summary.get("printTime")),
            printed_time_comp=_optional_float(summary.get("printedTimeComp")),
            total_layers=_optional_int(summary.get("ofLayer")),
            lines_sent=_optional_int(summary.get("linesSend")),
            total_lines=_optional_int(summary.get("totalLines")),
            webcams=webcams,
        )
        if state_data:
            return base.with_state_update(state_data)
        return base

    def with_summary_update(self, summary: dict[str, Any]) -> "PrinterData":
        """Return an updated copy applying fields from a listPrinter entry."""
        online = bool(summary.get("online", self.online))
        job = _normalize_job_name(summary["job"]) if "job" in summary else self.job
        paused = bool(summary.get("paused", self.paused))
        state = _compute_printer_state(online=online, job=job, paused=paused)

        has_job = job is not None
        return replace(
            self,
            name=str(summary.get("name", self.name)),
            active=bool(summary.get("active", self.active)),
            online=online,
            state=state,
            paused=paused,
            pause_state=_optional_int(summary.get("pauseState", self.pause_state)),
            job=job,
            job_id=_optional_int(summary.get("jobid")) if has_job else None,
            done=_optional_float(summary.get("done")) if has_job else None,
            start=_optional_float(summary.get("start")) if has_job else None,
            print_time=_optional_float(summary.get("printTime")) if has_job else None,
            printed_time_comp=(
                _optional_float(summary.get("printedTimeComp")) if has_job else None
            ),
            total_layers=_optional_int(summary.get("ofLayer")) if has_job else None,
            lines_sent=_optional_int(summary.get("linesSend")) if has_job else None,
            total_lines=_optional_int(summary.get("totalLines")) if has_job else None,
        )

    def with_state_update(self, data: dict[str, Any]) -> "PrinterData":
        """Return an updated copy applying a stateList or WebSocket state payload."""
        if "activeExtruder" not in data and "extruder" not in data:
            return self

        extruders = (
            tuple(HeaterState.from_api(item) for item in data["extruder"])
            if "extruder" in data
            else self.extruders
        )
        heated_beds = (
            tuple(HeaterState.from_api(item) for item in data["heatedBeds"])
            if "heatedBeds" in data
            else self.heated_beds
        )
        heated_chambers = (
            tuple(HeaterState.from_api(item) for item in data["heatedChambers"])
            if "heatedChambers" in data
            else self.heated_chambers
        )
        fans = (
            tuple(FanState.from_api(item) for item in data["fans"])
            if "fans" in data
            else self.fans
        )

        online = bool(data.get("online", self.online))
        job = _normalize_job_name(data["job"]) if "job" in data else self.job
        paused = bool(data.get("paused", self.paused))
        state = _compute_printer_state(online=online, job=job, paused=paused)

        return replace(
            self,
            online=online,
            state=state,
            paused=paused,
            job=job,
            firmware=data.get("firmware", self.firmware),
            firmware_url=data.get("firmwareURL", self.firmware_url),
            active_extruder=int(data.get("activeExtruder", self.active_extruder)),
            has_x_home=bool(data.get("hasXHome", self.has_x_home)),
            has_y_home=bool(data.get("hasYHome", self.has_y_home)),
            has_z_home=bool(data.get("hasZHome", self.has_z_home)),
            x=float(data.get("x", self.x)),
            y=float(data.get("y", self.y)),
            z=float(data.get("z", self.z)),
            speed_multiply=float(data.get("speedMultiply", self.speed_multiply)),
            flow_multiply=float(data.get("flowMultiply", self.flow_multiply)),
            power_on=bool(data.get("powerOn", self.power_on)),
            lights=int(data.get("lights", self.lights)),
            sdcard_mounted=bool(data.get("sdcardMounted", self.sdcard_mounted)),
            layer=int(data.get("layer", self.layer)),
            extruders=extruders,
            heated_beds=heated_beds,
            heated_chambers=heated_chambers,
            fans=fans,
        )

    def with_temp_event(self, data: dict[str, Any]) -> "PrinterData":
        """Apply an incremental WebSocket 'temp' event to the matching heater.

        Repetier-Server encodes heater IDs in temp events as:
        - 0 <= id < 1000: extruder index `id`
        - 1000 <= id < 2000: heated bed index `id - 1000`
        - 2000 <= id < 3000: heated chamber index `id - 2000`
        """
        if "id" not in data:
            return self
        heater_id = int(data["id"])
        temp_read = _optional_float(data.get("T"))
        temp_set = _optional_float(data.get("S"))
        output = _optional_float(data.get("O"))

        def _patch(
            heaters: tuple[HeaterState, ...], idx: int
        ) -> tuple[HeaterState, ...]:
            if idx < 0 or idx >= len(heaters):
                return heaters
            current = heaters[idx]
            updated = replace(
                current,
                temp_read=temp_read if temp_read is not None else current.temp_read,
                temp_set=temp_set if temp_set is not None else current.temp_set,
                output=output if output is not None else current.output,
            )
            return (*heaters[:idx], updated, *heaters[idx + 1 :])

        if 0 <= heater_id < 1000:
            return replace(self, extruders=_patch(self.extruders, heater_id))
        if 1000 <= heater_id < 2000:
            return replace(self, heated_beds=_patch(self.heated_beds, heater_id - 1000))
        if 2000 <= heater_id < 3000:
            return replace(
                self, heated_chambers=_patch(self.heated_chambers, heater_id - 2000)
            )
        return self
