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
            json={"junction_id": "junction-b", "response": "NACK"},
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
