from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient


def test_telemetry_junction_commands_and_controller_api(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "api.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        assert client.get("/health").json() == {"status": "ok"}
        junctions = client.get("/api/junctions")
        assert junctions.status_code == 200
        assert junctions.json()[0]["junction_id"] == "junction-a"

        payload = {
            "event_id": "truck-arrival-1",
            "junction_id": "junction-a",
            "vehicle_id": "truck-1",
            "vehicle_type": "TRUCK",
            "event_type": "VEHICLE_ARRIVED",
            "direction": "EAST",
            "sequence_no": 1,
            "timestamp": "2026-12-06T10:00:00Z",
        }
        first = client.post("/api/telemetry/events", json=payload)
        duplicate = client.post("/api/telemetry/events", json=payload)

        assert first.status_code == 200
        assert first.json()["junction"]["queues"]["EAST"]["TRUCK"] == 1
        assert duplicate.json()["disposition"] == "DUPLICATE"

        created = client.post(
            "/api/junctions",
            json={"junction_id": "junction-b", "name": "Junction B"},
        )
        assert created.status_code == 201

        command = client.post(
            "/api/junctions/junction-b/commands",
            json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "NORTH"},
        )
        assert command.status_code == 200
        assert command.json()["junction"]["mode"] == "MANUAL"

        response = client.post(
            "/api/controller/ack",
            json={
                "junction_id": "junction-b",
                "command_id": command.json()["junction"]["pending_command_id"],
                "response": "NACK",
            },
        )
        assert response.status_code == 200
        assert response.json()["junction"]["mode"] == "DEGRADED"

        safe_ack = client.post(
            "/api/controller/ack",
            json={
                "junction_id": "junction-b",
                "command_id": response.json()["junction"]["pending_command_id"],
                "response": "ACK",
            },
        )
        assert safe_ack.status_code == 200
        assert safe_ack.json()["junction"]["controller_status"] == "ONLINE"
        recovery = client.post(
            "/api/junctions/junction-b/commands",
            json={"command_type": "RETURN_TO_AUTOMATIC"},
        )
        assert recovery.status_code == 200
        assert recovery.json()["junction"]["mode"] == "AUTOMATIC"

        history = client.get("/api/junctions/junction-a/history?event_type=VEHICLE_ARRIVED")
        assert history.status_code == 200
        assert history.json()[0]["event_id"] == "truck-arrival-1"


def test_exhausted_fail_safe_recovery_requires_all_red_ack(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "recovery.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        created = client.post(
            "/api/junctions",
            json={"junction_id": "recovery-junction", "name": "Recovery Junction"},
        )
        assert created.status_code == 201
        assert (
            client.post("/api/junctions/recovery-junction/recovery").status_code == 409
        )
        initial = client.post(
            "/api/junctions/recovery-junction/commands",
            json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "NORTH"},
        )
        assert initial.status_code == 200
        response = client.post(
            "/api/controller/ack",
            json={
                "junction_id": "recovery-junction",
                "command_id": initial.json()["junction"]["pending_command_id"],
                "response": "NACK",
            },
        )
        assert response.status_code == 200
        assert client.post("/api/junctions/recovery-junction/recovery").status_code == 409

        for _ in range(4):
            response = client.post(
                "/api/controller/ack",
                json={
                    "junction_id": "recovery-junction",
                    "command_id": response.json()["junction"]["pending_command_id"],
                    "response": "NACK",
                },
            )
            assert response.status_code == 200

        exhausted = response.json()["junction"]
        assert exhausted["mode"] == "DEGRADED"
        assert exhausted["controller_status"] == "NACK"
        assert exhausted["pending_command_id"] is None
        assert exhausted["actual_signals_confirmed"] is False
        assert exhausted["fail_safe_retry_count"] == 3

        recovery = client.post("/api/junctions/recovery-junction/recovery")
        assert recovery.status_code == 200
        recovery_junction = recovery.json()["junction"]
        assert recovery_junction["mode"] == "DEGRADED"
        assert recovery_junction["controller_status"] == "PENDING"
        assert recovery_junction["actual_signals_confirmed"] is False
        assert set(recovery_junction["desired_signals"].values()) == {"RED"}
        assert (
            client.post(
                "/api/junctions/recovery-junction/commands",
                json={"command_type": "RETURN_TO_AUTOMATIC"},
            ).status_code
            == 409
        )

        acknowledged = client.post(
            "/api/controller/ack",
            json={
                "junction_id": "recovery-junction",
                "command_id": recovery_junction["pending_command_id"],
                "response": "ACK",
            },
        )
        assert acknowledged.status_code == 200
        recovered = acknowledged.json()["junction"]
        assert recovered["mode"] == "DEGRADED"
        assert recovered["controller_status"] == "ONLINE"
        assert recovered["actual_signals_confirmed"] is True
        assert set(recovered["actual_signals"].values()) == {"RED"}
        assert recovered["fail_safe_retry_count"] == 0

        automatic = client.post(
            "/api/junctions/recovery-junction/commands",
            json={"command_type": "RETURN_TO_AUTOMATIC"},
        )
        assert automatic.status_code == 200
        assert automatic.json()["junction"]["mode"] == "AUTOMATIC"
        events = client.get(
            "/api/junctions/recovery-junction/history"
            "?event_type=FAIL_SAFE_RECOVERY_REQUESTED"
        )
        assert events.status_code == 200
        assert len(events.json()) == 1


def test_concurrent_telemetry_events_preserve_all_queue_updates(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "concurrent-telemetry.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        created = client.post(
            "/api/junctions",
            json={"junction_id": "parallel-junction", "name": "Parallel Junction"},
        )
        assert created.status_code == 201

        payloads = [
            {
                "event_id": f"parallel-event-{index}",
                "junction_id": "parallel-junction",
                "vehicle_id": f"parallel-vehicle-{index}",
                "vehicle_type": "TRUCK",
                "event_type": "VEHICLE_ARRIVED",
                "direction": ("NORTH", "EAST", "SOUTH", "WEST", "NORTH")[index],
                "sequence_no": 1,
                "timestamp": "2026-12-06T10:00:00Z",
            }
            for index in range(5)
        ]
        with ThreadPoolExecutor(max_workers=5) as executor:
            responses = list(
                executor.map(
                    lambda payload: client.post("/api/telemetry/events", json=payload),
                    payloads,
                )
            )

        assert [response.status_code for response in responses] == [200] * 5
        assert [response.json()["disposition"] for response in responses] == [
            "ACCEPTED"
        ] * 5
        state = client.get("/api/junctions/parallel-junction").json()
        queued_vehicles = sum(
            sum(by_type.values()) for by_type in state["queues"].values()
        )
        assert queued_vehicles == 5
        history = client.get(
            "/api/junctions/parallel-junction/history"
            "?event_type=VEHICLE_ARRIVED"
        )
        assert len(history.json()) == 5


def test_emergency_preempts_manual_and_blocks_operator_override(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "arbitration.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        created = client.post(
            "/api/junctions",
            json={"junction_id": "arbitration-junction", "name": "Arbitration Junction"},
        )
        assert created.status_code == 201
        manual = client.post(
            "/api/junctions/arbitration-junction/commands",
            json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "NORTH"},
        )
        assert manual.status_code == 200
        previous_command = manual.json()["junction"]["pending_command_id"]

        emergency = client.post(
            "/api/telemetry/events",
            json={
                "event_id": "emergency-event-1",
                "junction_id": "arbitration-junction",
                "vehicle_id": "emergency-1",
                "vehicle_type": "EMERGENCY",
                "event_type": "VEHICLE_ARRIVED",
                "direction": "EAST",
                "sequence_no": 1,
                "timestamp": "2026-12-06T10:00:00Z",
            },
        )
        assert emergency.status_code == 200
        assert emergency.json()["junction"]["mode"] == "EMERGENCY"
        assert emergency.json()["junction"]["pending_command_id"] != previous_command

        manual_during_emergency = client.post(
            "/api/junctions/arbitration-junction/commands",
            json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "WEST"},
        )
        return_to_auto = client.post(
            "/api/junctions/arbitration-junction/commands",
            json={"command_type": "RETURN_TO_AUTOMATIC"},
        )
        assert manual_during_emergency.status_code == 409
        assert return_to_auto.status_code == 409


def test_telemetry_requires_an_explicit_junction_id(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "explicit-junction.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        response = client.post(
            "/api/telemetry/events",
            json={
                "event_id": "event-without-junction",
                "vehicle_id": "forklift-1",
                "vehicle_type": "FORKLIFT",
                "event_type": "VEHICLE_ARRIVED",
                "direction": "NORTH",
                "sequence_no": 1,
                "timestamp": "2026-12-06T10:00:00Z",
            },
        )

        assert response.status_code == 422
        assert any(
            issue["loc"][-1] == "junction_id"
            for issue in response.json()["detail"]
        )


@pytest.mark.parametrize("concurrent_state", ["EMERGENCY", "DEGRADED", "PENDING"])
def test_return_to_auto_arbitration_is_checked_with_store_write(
    tmp_path, monkeypatch, concurrent_state
) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / f"{concurrent_state}.sqlite3"))
    from backend.app import main as main_module
    from backend.app.domain import OperatingMode, Phase

    with TestClient(main_module.app) as client:
        junction_id = f"arbitration-{concurrent_state.lower()}"
        created = client.post(
            "/api/junctions",
            json={"junction_id": junction_id, "name": "Arbitration Junction"},
        )
        assert created.status_code == 201
        get_junction = main_module._get_junction

        def change_state_after_read(identifier):
            snapshot = get_junction(identifier)
            if identifier == junction_id:
                now = "2026-12-06T10:00:00+00:00"
                if concurrent_state == "EMERGENCY":
                    main_module.store.set_mode(
                        identifier, OperatingMode.EMERGENCY, now
                    )
                elif concurrent_state == "DEGRADED":
                    main_module.store.update_controller(
                        identifier, status="OFFLINE", mode=None, now=now
                    )
                else:
                    main_module.store.start_transition(
                        identifier,
                        Phase.NORTH_SOUTH,
                        OperatingMode.AUTOMATIC,
                        now,
                        "2026-12-06T10:00:10+00:00",
                    )
            return snapshot

        monkeypatch.setattr(main_module, "_get_junction", change_state_after_read)
        response = client.post(
            f"/api/junctions/{junction_id}/commands",
            json={"command_type": "RETURN_TO_AUTOMATIC"},
        )

        assert response.status_code == 409
        current = main_module.store.get_junction(junction_id)
        if concurrent_state != "PENDING":
            assert current["mode"] == concurrent_state
        else:
            assert current["pending_command_id"] is not None


def test_cors_allows_local_vite_origins(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "cors.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        response = client.options(
            "/api/junctions",
            headers={
                "Origin": "http://127.0.0.1:5173",
                "Access-Control-Request-Method": "GET",
            },
        )

        assert response.status_code == 200
        assert response.headers["access-control-allow-origin"] == "http://127.0.0.1:5173"


def test_manual_green_request_is_filterable_by_direction(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "manual-history.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        client.post(
            "/api/junctions",
            json={"junction_id": "manual-history-j", "name": "Manual History Junction"},
        )
        command = client.post(
            "/api/junctions/manual-history-j/commands",
            json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "NORTH"},
        )
        assert command.status_code == 200

        history = client.get(
            "/api/junctions/manual-history-j/history"
            "?event_type=MANUAL_GREEN_REQUEST&direction=NORTH"
        )
        assert history.status_code == 200
        assert len(history.json()) == 1
        assert history.json()[0]["direction"] == "NORTH"


def test_emergency_cleared_mid_transition_returns_to_automatic_after_completion(
    tmp_path, monkeypatch
) -> None:
    import time

    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "emergency-clear.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        client.post(
            "/api/junctions",
            json={"junction_id": "emergency-clear-j", "name": "Emergency Clear Junction"},
        )
        arrived = client.post(
            "/api/telemetry/events",
            json={
                "event_id": "em-arr-1",
                "junction_id": "emergency-clear-j",
                "vehicle_id": "amb-1",
                "vehicle_type": "EMERGENCY",
                "event_type": "VEHICLE_ARRIVED",
                "direction": "NORTH",
                "sequence_no": 1,
                "timestamp": "2026-12-06T10:00:00Z",
            },
        )
        assert arrived.json()["junction"]["mode"] == "EMERGENCY"

        cleared = client.post(
            "/api/telemetry/events",
            json={
                "event_id": "em-clr-1",
                "junction_id": "emergency-clear-j",
                "vehicle_id": "amb-1",
                "vehicle_type": "EMERGENCY",
                "event_type": "VEHICLE_CLEARED",
                "direction": "NORTH",
                "sequence_no": 2,
                "timestamp": "2026-12-06T10:00:01Z",
            },
        )
        cmd1 = cleared.json()["junction"]["pending_command_id"]
        client.post(
            "/api/controller/ack",
            json={"junction_id": "emergency-clear-j", "command_id": cmd1, "response": "ACK"},
        )
        time.sleep(2.3)
        green_pending = client.get("/api/junctions/emergency-clear-j").json()
        client.post(
            "/api/controller/ack",
            json={
                "junction_id": "emergency-clear-j",
                "command_id": green_pending["pending_command_id"],
                "response": "ACK",
            },
        )
        time.sleep(0.3)
        final_state = client.get("/api/junctions/emergency-clear-j").json()
        assert final_state["mode"] == "AUTOMATIC"


def test_delayed_ack_rejects_mismatched_or_missing_pending_command(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "delayed-ack-check.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        client.post(
            "/api/junctions",
            json={"junction_id": "delayed-ack-j", "name": "Delayed Ack Junction"},
        )
        no_pending = client.post(
            "/api/controller/ack",
            json={
                "junction_id": "delayed-ack-j",
                "command_id": "nonexistent",
                "response": "DELAYED_ACK",
                "delay_ms": 500,
            },
        )
        assert no_pending.status_code == 409

        cmd = client.post(
            "/api/junctions/delayed-ack-j/commands",
            json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "NORTH"},
        )
        assert cmd.status_code == 200
        wrong_id = client.post(
            "/api/controller/ack",
            json={
                "junction_id": "delayed-ack-j",
                "command_id": "wrong-command-id",
                "response": "DELAYED_ACK",
                "delay_ms": 500,
            },
        )
        assert wrong_id.status_code == 409


def test_return_to_auto_rejects_when_manual_queued_during_clearance(
    tmp_path, monkeypatch
) -> None:
    monkeypatch.setenv("TRAFFIC_DB_PATH", str(tmp_path / "return-auto-queued.sqlite3"))
    from backend.app.main import app

    with TestClient(app) as client:
        client.post(
            "/api/junctions",
            json={"junction_id": "queued-manual-j", "name": "Queued Manual Junction"},
        )
        cmd = client.post(
            "/api/junctions/queued-manual-j/commands",
            json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "NORTH"},
        ).json()
        client.post(
            "/api/controller/ack",
            json={
                "junction_id": "queued-manual-j",
                "command_id": cmd["junction"]["pending_command_id"],
                "response": "ACK",
            },
        )
        client.post(
            "/api/junctions/queued-manual-j/commands",
            json={"command_type": "MANUAL_GREEN_REQUEST", "direction": "EAST"},
        )
        ret = client.post(
            "/api/junctions/queued-manual-j/commands",
            json={"command_type": "RETURN_TO_AUTOMATIC"},
        )
        assert ret.status_code == 409
        assert client.get("/api/junctions/queued-manual-j").json()["mode"] == "MANUAL"
