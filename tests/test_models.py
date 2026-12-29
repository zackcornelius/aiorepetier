"""Tests for aiorepetier data models."""

from aiorepetier.models import (
    FanState,
    HeaterState,
    PrinterData,
    PrinterState,
    ServerInfo,
    WebcamConfig,
)


def test_server_info_from_api() -> None:
    info = ServerInfo.from_api(
        {
            "name": "Repetier-Server Pro",
            "servername": "Beacon",
            "serveruuid": "uuid-123",
            "version": "1.4.4",
        }
    )
    assert info.name == "Repetier-Server Pro"
    assert info.server_name == "Beacon"
    assert info.server_uuid == "uuid-123"
    assert info.version == "1.4.4"


def test_printer_state_computation_and_summary_update() -> None:
    printer = PrinterData.from_list_entry(
        {
            "slug": "mk4",
            "name": "Prusa MK4",
            "active": True,
            "online": 1,
            "paused": False,
            "job": "none",
        }
    )
    assert printer.state is PrinterState.IDLE
    assert printer.job is None

    printing = printer.with_summary_update(
        {
            "online": 1,
            "job": "benchy.gcode",
            "paused": False,
            "done": 12.5,
            "jobid": 7,
            "start": 1000.0,
            "printTime": 600.0,
            "printedTimeComp": 75.0,
            "ofLayer": 50,
            "linesSend": 100,
            "totalLines": 800,
        }
    )
    assert printing.state is PrinterState.PRINTING
    assert printing.done == 12.5
    assert printing.total_layers == 50

    paused = printing.with_summary_update({"paused": True})
    assert paused.state is PrinterState.PAUSED

    idle_again = paused.with_summary_update({"job": "none", "paused": False})
    assert idle_again.state is PrinterState.IDLE
    assert idle_again.done is None
    assert idle_again.job_id is None

    offline = idle_again.with_summary_update({"online": 0})
    assert offline.state is PrinterState.OFF


def test_printer_temp_events_extruder_bed_chamber() -> None:
    printer = PrinterData(
        slug="mk4",
        name="Prusa MK4",
        online=True,
        state=PrinterState.IDLE,
        extruders=(HeaterState(20.0, 0.0, 0.0), HeaterState(21.0, 0.0, 0.0)),
        heated_beds=(HeaterState(22.0, 0.0, 0.0),),
        heated_chambers=(HeaterState(25.0, 0.0, 0.0),),
        fans=(FanState(False, 0),),
    )

    updated = printer.with_temp_event({"id": 1, "T": 205.5, "S": 210.0, "O": 80.0})
    assert updated.extruders[1] == HeaterState(205.5, 210.0, 80.0)
    assert updated.extruders[0] == HeaterState(20.0, 0.0, 0.0)

    updated = updated.with_temp_event({"id": 1000, "T": 60.2, "S": 60.0, "O": 35.0})
    assert updated.heated_beds[0] == HeaterState(60.2, 60.0, 35.0)

    updated = updated.with_temp_event({"id": 2000, "T": 41.0, "S": 45.0, "O": 50.0})
    assert updated.heated_chambers[0] == HeaterState(41.0, 45.0, 50.0)

    # Out-of-bounds, unknown range, or missing id returns unchanged printer
    assert updated.with_temp_event({"id": 99, "T": 100.0}) == updated
    assert updated.with_temp_event({"id": 3000, "T": 100.0}) == updated
    assert updated.with_temp_event({"T": 100.0}) == updated


def test_state_update_ignores_empty_payload_and_webcam_config() -> None:
    printer = PrinterData(slug="mk4", name="Prusa MK4")
    assert printer.with_state_update({"unrelated": True}) == printer

    cam = WebcamConfig.from_api(
        {"staticUrl": "http://a/snap", "dynamicUrl": "", "reloadInterval": 5}
    )
    assert cam.static_url == "http://a/snap"
    assert cam.dynamic_url is None
    assert cam.reload_interval == 5
    assert cam.method is None
