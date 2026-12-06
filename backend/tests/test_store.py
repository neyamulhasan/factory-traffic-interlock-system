from datetime import datetime, timezone

import pytest

from backend.app.domain import (
    Direction,
    OperatingMode,
    Phase,
    SignalColor,
    TelemetryType,
    VehicleType,
    signals_for,
)
from backend.app.store import Store, StoreError


def make_store(tmp_path):
    store = Store(tmp_path / "traffic.sqlite3")
    store.create_junction(
        "junction-a",
        "Junction A",
        signals_for(None, SignalColor.RED),
        datetime.now(timezone.utc).isoformat(),
    )
    return store


def ingest(store, event_id, sequence_no, event_type, vehicle_id="forklift-1"):
    return store.ingest_event(
        event_id=event_id,
        junction_id="junction-a",
        event_type=event_type.value,
        vehicle_id=vehicle_id,
        vehicle_type=VehicleType.FORKLIFT,
        direction=Direction.NORTH,
        sequence_no=sequence_no,
        occurred_at=datetime.now(timezone.utc).isoformat(),
        now=datetime.now(timezone.utc).isoformat(),
    )


def test_duplicate_telemetry_does_not_change_queue_twice(tmp_path) -> None:
    store = make_store(tmp_path)
    try:
        first = ingest(store, "event-1", 1, TelemetryType.VEHICLE_ARRIVED)
        duplicate = ingest(store, "event-1", 1, TelemetryType.VEHICLE_ARRIVED)

        assert first["disposition"] == "ACCEPTED"
        assert duplicate["disposition"] == "DUPLICATE"
        assert duplicate["junction"]["queues"]["NORTH"]["FORKLIFT"] == 1
    finally:
        store.close()


def test_out_of_order_sequence_is_audited_but_not_applied(tmp_path) -> None:
    store = make_store(tmp_path)
    try:
        ingest(store, "event-2", 2, TelemetryType.VEHICLE_ARRIVED)
        stale = ingest(store, "event-1", 1, TelemetryType.VEHICLE_CLEARED)

        assert stale["disposition"] == "STALE_SEQUENCE"
        assert stale["junction"]["queues"]["NORTH"]["FORKLIFT"] == 1
        assert len(
            store.history(
                "junction-a",
                event_type=None,
                direction=None,
                mode=None,
                limit=10,
            )
        ) == 2
    finally:
        store.close()


def test_clear_never_makes_queue_negative(tmp_path) -> None:
    store = make_store(tmp_path)
    try:
        cleared = ingest(store, "event-clear", 1, TelemetryType.VEHICLE_CLEARED)

        assert cleared["junction"]["queues"]["NORTH"]["FORKLIFT"] == 0
    finally:
        store.close()


def test_clear_for_different_vehicle_does_not_reduce_queue(tmp_path) -> None:
    store = make_store(tmp_path)
    try:
        ingest(store, "arrival-1", 1, TelemetryType.VEHICLE_ARRIVED, "forklift-1")
        cleared = ingest(store, "clear-other", 1, TelemetryType.VEHICLE_CLEARED, "forklift-2")

        assert cleared["disposition"] == "CLEAR_WITHOUT_ARRIVAL"
        assert cleared["junction"]["queues"]["NORTH"]["FORKLIFT"] == 1
    finally:
        store.close()


def test_new_arrival_for_queued_vehicle_does_not_double_count(tmp_path) -> None:
    store = make_store(tmp_path)
    try:
        ingest(store, "arrival-1", 1, TelemetryType.VEHICLE_ARRIVED)
        again = ingest(store, "arrival-2", 2, TelemetryType.VEHICLE_ARRIVED)

        assert again["disposition"] == "ALREADY_QUEUED"
        assert again["junction"]["queues"]["NORTH"]["FORKLIFT"] == 1
    finally:
        store.close()


def test_junction_queue_persists_after_reopen(tmp_path) -> None:
    store = make_store(tmp_path)
    ingest(store, "event-1", 1, TelemetryType.VEHICLE_ARRIVED)
    store.close()

    reopened = Store(tmp_path / "traffic.sqlite3")
    try:
        junction = reopened.get_junction("junction-a")
        assert junction["queues"]["NORTH"]["FORKLIFT"] == 1
    finally:
        reopened.close()


def test_transition_requires_ack_and_nonblocking_clearance_intervals(tmp_path) -> None:
    store = make_store(tmp_path)
    start = "2026-12-06T10:00:00+00:00"
    try:
        initial = store.start_transition(
            "junction-a",
            target_phase=Phase.NORTH_SOUTH,
            mode=OperatingMode.AUTOMATIC,
            now=start,
            deadline="2026-12-06T10:00:10+00:00",
        )
        first_command = initial["pending_command_id"]
        assert initial["transition_stage"] == "ALL_RED"

        acknowledged = store.acknowledge_controller(
            "junction-a",
            "ACK",
            start,
            "2026-12-06T10:00:10+00:00",
            expected_command_id=first_command,
        )
        assert acknowledged["transition_due_at"] == "2026-12-06T10:00:02+00:00"
        assert acknowledged["actual_signals"]["NORTH"] == "RED"

        early = store.advance_due_transitions(
            "2026-12-06T10:00:01+00:00",
            "2026-12-06T10:00:11+00:00",
        )
        assert early == []

        due = store.advance_due_transitions(
            "2026-12-06T10:00:02+00:00",
            "2026-12-06T10:00:12+00:00",
        )
        assert due == [{"junction_id": "junction-a", "stage": "GREEN"}]
        green_command = store.get_junction("junction-a")["pending_command_id"]

        green = store.acknowledge_controller(
            "junction-a",
            "ACK",
            "2026-12-06T10:00:02+00:00",
            "2026-12-06T10:00:12+00:00",
            expected_command_id=green_command,
        )
        assert green["actual_signals"]["NORTH"] == "GREEN"
        assert green["actual_signals"]["SOUTH"] == "GREEN"
        assert green["actual_signals"]["EAST"] == "RED"
    finally:
        store.close()


def test_nack_enters_degraded_and_issues_all_red_command(tmp_path) -> None:
    store = make_store(tmp_path)
    try:
        junction = store.start_transition(
            "junction-a",
            Phase.NORTH_SOUTH,
            OperatingMode.AUTOMATIC,
            "2026-12-06T10:00:00+00:00",
            "2026-12-06T10:00:10+00:00",
        )
        failed = store.acknowledge_controller(
            "junction-a",
            "NACK",
            "2026-12-06T10:00:01+00:00",
            "2026-12-06T10:00:11+00:00",
            expected_command_id=junction["pending_command_id"],
        )

        assert failed["mode"] == OperatingMode.DEGRADED
        assert failed["desired_signals"] == {
            "NORTH": "RED",
            "SOUTH": "RED",
            "EAST": "RED",
            "WEST": "RED",
        }
        assert failed["pending_command_id"] is not None
    finally:
        store.close()


def test_phase_switch_acknowledges_yellow_then_all_red_before_green(tmp_path) -> None:
    store = make_store(tmp_path)
    try:
        first = store.start_transition(
            "junction-a",
            Phase.NORTH_SOUTH,
            OperatingMode.AUTOMATIC,
            "2026-12-06T10:00:00+00:00",
            "2026-12-06T10:00:10+00:00",
        )
        store.acknowledge_controller(
            "junction-a", "ACK", "2026-12-06T10:00:00+00:00",
            "2026-12-06T10:00:10+00:00",
            expected_command_id=first["pending_command_id"],
        )
        store.advance_due_transitions(
            "2026-12-06T10:00:02+00:00", "2026-12-06T10:00:12+00:00"
        )
        green = store.get_junction("junction-a")
        store.acknowledge_controller(
            "junction-a", "ACK", "2026-12-06T10:00:02+00:00",
            "2026-12-06T10:00:12+00:00",
            expected_command_id=green["pending_command_id"],
        )

        switch = store.start_transition(
            "junction-a",
            Phase.EAST_WEST,
            OperatingMode.AUTOMATIC,
            "2026-12-06T10:00:03+00:00",
            "2026-12-06T10:00:13+00:00",
        )
        assert switch["transition_stage"] == "YELLOW"
        assert switch["desired_signals"]["NORTH"] == "YELLOW"
        assert switch["desired_signals"]["EAST"] == "RED"

        yellow_ack = store.acknowledge_controller(
            "junction-a", "ACK", "2026-12-06T10:00:03+00:00",
            "2026-12-06T10:00:13+00:00",
            expected_command_id=switch["pending_command_id"],
        )
        assert yellow_ack["transition_due_at"] == "2026-12-06T10:00:08+00:00"
        with pytest.raises(StoreError, match="clearance interval"):
            store.start_transition(
                "junction-a",
                Phase.EAST_WEST,
                OperatingMode.MANUAL,
                "2026-12-06T10:00:04+00:00",
                "2026-12-06T10:00:14+00:00",
            )

        emergency = store.start_transition(
            "junction-a",
            Phase.EAST_WEST,
            OperatingMode.EMERGENCY,
            "2026-12-06T10:00:04+00:00",
            "2026-12-06T10:00:14+00:00",
            supersede_pending=True,
        )
        assert emergency["mode"] == OperatingMode.EMERGENCY
        assert emergency["transition_stage"] == "YELLOW"
        assert emergency["transition_due_at"] == "2026-12-06T10:00:08+00:00"
        assert emergency["pending_command_id"] is None

        assert store.advance_due_transitions(
            "2026-12-06T10:00:07+00:00", "2026-12-06T10:00:17+00:00"
        ) == []

        all_red_command = store.advance_due_transitions(
            "2026-12-06T10:00:08+00:00", "2026-12-06T10:00:18+00:00"
        )
        assert all_red_command == [{"junction_id": "junction-a", "stage": "ALL_RED"}]
        all_red = store.get_junction("junction-a")
        assert set(all_red["desired_signals"].values()) == {"RED"}
        all_red_ack = store.acknowledge_controller(
            "junction-a", "ACK", "2026-12-06T10:00:08+00:00",
            "2026-12-06T10:00:18+00:00",
            expected_command_id=all_red["pending_command_id"],
        )
        assert all_red_ack["transition_due_at"] == "2026-12-06T10:00:10+00:00"

        green_command = store.advance_due_transitions(
            "2026-12-06T10:00:10+00:00", "2026-12-06T10:00:20+00:00"
        )
        assert green_command == [{"junction_id": "junction-a", "stage": "GREEN"}]
        target = store.get_junction("junction-a")
        assert target["desired_signals"]["EAST"] == "GREEN"
        assert target["desired_signals"]["NORTH"] == "RED"
    finally:
        store.close()


def test_manual_transition_cannot_override_emergency_mode(tmp_path) -> None:
    store = make_store(tmp_path)
    now = "2026-12-06T10:00:00+00:00"
    try:
        store.set_mode("junction-a", OperatingMode.EMERGENCY, now)

        with pytest.raises(StoreError, match="EMERGENCY mode"):
            store.start_transition(
                "junction-a",
                Phase.EAST_WEST,
                OperatingMode.MANUAL,
                now,
                "2026-12-06T10:00:10+00:00",
            )

        assert store.get_junction("junction-a")["mode"] == OperatingMode.EMERGENCY
    finally:
        store.close()


def test_controller_timeout_enters_degraded_and_requests_all_red(tmp_path) -> None:
    store = make_store(tmp_path)
    try:
        pending = store.start_transition(
            "junction-a",
            Phase.NORTH_SOUTH,
            OperatingMode.AUTOMATIC,
            "2026-12-06T10:00:00+00:00",
            "2026-12-06T10:00:10+00:00",
        )
        failed = store.fail_expired_commands(
            "2026-12-06T10:00:11+00:00",
            "2026-12-06T10:00:21+00:00",
        )
        junction = store.get_junction("junction-a")

        assert failed == ["junction-a"]
        assert junction["pending_command_id"] != pending["pending_command_id"]
        assert junction["mode"] == OperatingMode.DEGRADED
        assert junction["controller_status"] == "TIMEOUT"
        assert set(junction["desired_signals"].values()) == {"RED"}
    finally:
        store.close()


def test_recovery_marks_interrupted_transition_degraded(tmp_path) -> None:
    store = make_store(tmp_path)
    store.start_transition(
        "junction-a",
        Phase.EAST_WEST,
        OperatingMode.MANUAL,
        "2026-12-06T10:00:00+00:00",
        "2026-12-06T10:00:10+00:00",
        manual_expires_at="2026-12-06T10:05:00+00:00",
    )
    store.close()

    reopened = Store(tmp_path / "traffic.sqlite3")
    try:
        recovered = reopened.recover_interrupted_transitions(
            "2026-12-06T10:00:01+00:00",
            "2026-12-06T10:00:11+00:00",
        )
        junction = reopened.get_junction("junction-a")

        assert recovered == ["junction-a"]
        assert junction["mode"] == OperatingMode.DEGRADED
        assert junction["desired_signals"]["EAST"] == "RED"
        assert junction["pending_command_id"] is not None
        history = reopened.history(
            "junction-a",
            event_type="TRANSITION_RECOVERY_REQUIRED",
            direction=None,
            mode=None,
            limit=10,
        )
        assert len(history) == 1
    finally:
        reopened.close()
