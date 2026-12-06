"""SQLite persistence for junction state, queues, and immutable audit events."""

from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from .domain import (
    Direction,
    OperatingMode,
    Phase,
    SignalColor,
    TransitionStage,
    VehicleType,
    assert_no_conflicting_greens,
    phase_for_direction,
    signals_for,
)

MAX_FAIL_SAFE_RETRIES = 3


class StoreError(Exception):
    pass


def datetime_from_iso(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("stored timestamps must include a timezone")
    return parsed


class Store:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._closed = False
        self._connection = self._connect()
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path,
            check_same_thread=False,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def reopen(self) -> None:
        with self._lock:
            if self._closed:
                self._connection = self._connect()
                self._closed = False
                self._initialize()

    def _initialize(self) -> None:
        with self._lock:
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS junctions (
                    junction_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    controller_status TEXT NOT NULL,
                    desired_signals TEXT NOT NULL,
                    actual_signals TEXT NOT NULL,
                    transition_stage TEXT NOT NULL DEFAULT 'ALL_RED',
                    target_phase TEXT,
                    queued_target TEXT,
                    queued_mode TEXT,
                    transition_due_at TEXT,
                    pending_command_id TEXT,
                    pending_deadline TEXT,
                    manual_expires_at TEXT,
                    actual_signals_confirmed INTEGER NOT NULL DEFAULT 1,
                    fail_safe_retry_count INTEGER NOT NULL DEFAULT 0,
                    fail_safe_exhausted_logged INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS queues (
                    junction_id TEXT NOT NULL REFERENCES junctions(junction_id),
                    direction TEXT NOT NULL,
                    vehicle_type TEXT NOT NULL,
                    count INTEGER NOT NULL CHECK (count >= 0),
                    wait_since TEXT,
                    PRIMARY KEY (junction_id, direction, vehicle_type)
                );
                CREATE TABLE IF NOT EXISTS vehicles (
                    junction_id TEXT NOT NULL REFERENCES junctions(junction_id),
                    vehicle_id TEXT NOT NULL,
                    last_sequence_no INTEGER NOT NULL,
                    queued INTEGER NOT NULL DEFAULT 0 CHECK (queued IN (0, 1)),
                    direction TEXT,
                    vehicle_type TEXT,
                    PRIMARY KEY (junction_id, vehicle_id)
                );
                CREATE TABLE IF NOT EXISTS audit_events (
                    event_id TEXT PRIMARY KEY,
                    junction_id TEXT NOT NULL REFERENCES junctions(junction_id),
                    event_type TEXT NOT NULL,
                    vehicle_id TEXT,
                    vehicle_type TEXT,
                    direction TEXT,
                    sequence_no INTEGER,
                    occurred_at TEXT NOT NULL,
                    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    mode TEXT NOT NULL,
                    disposition TEXT NOT NULL,
                    details TEXT NOT NULL DEFAULT '{}'
                );
                CREATE INDEX IF NOT EXISTS audit_junction_time
                    ON audit_events(junction_id, recorded_at DESC);
                CREATE TABLE IF NOT EXISTS controller_commands (
                    command_id TEXT PRIMARY KEY,
                    junction_id TEXT NOT NULL REFERENCES junctions(junction_id),
                    signals TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    state TEXT NOT NULL,
                    issued_at TEXT NOT NULL,
                    deadline TEXT NOT NULL,
                    responded_at TEXT
                );
                CREATE TRIGGER IF NOT EXISTS audit_events_no_update
                BEFORE UPDATE ON audit_events
                BEGIN
                    SELECT RAISE(ABORT, 'audit events are immutable');
                END;
                CREATE TRIGGER IF NOT EXISTS audit_events_no_delete
                BEFORE DELETE ON audit_events
                BEGIN
                    SELECT RAISE(ABORT, 'audit events are immutable');
                END;
                """
            )
            self._ensure_column("junctions", "target_phase", "TEXT")
            self._ensure_column("junctions", "queued_target", "TEXT")
            self._ensure_column("junctions", "queued_mode", "TEXT")
            self._ensure_column("junctions", "transition_due_at", "TEXT")
            self._ensure_column("junctions", "pending_command_id", "TEXT")
            self._ensure_column("junctions", "pending_deadline", "TEXT")
            self._ensure_column("junctions", "manual_expires_at", "TEXT")
            self._ensure_column(
                "junctions", "actual_signals_confirmed", "INTEGER NOT NULL DEFAULT 1"
            )
            self._ensure_column(
                "junctions", "fail_safe_retry_count", "INTEGER NOT NULL DEFAULT 0"
            )
            self._ensure_column(
                "junctions", "fail_safe_exhausted_logged", "INTEGER NOT NULL DEFAULT 0"
            )
            self._ensure_column("queues", "wait_since", "TEXT")
            self._ensure_column("vehicles", "queued", "INTEGER NOT NULL DEFAULT 0")
            self._ensure_column("vehicles", "direction", "TEXT")
            self._ensure_column("vehicles", "vehicle_type", "TEXT")

    def _ensure_column(self, table: str, column: str, definition: str) -> None:
        columns = {
            row["name"]
            for row in self._connection.execute(f"PRAGMA table_info({table})").fetchall()
        }
        if column not in columns:
            self._connection.execute(
                f"ALTER TABLE {table} ADD COLUMN {column} {definition}"
            )

    @staticmethod
    def _signal_json(values: dict[Direction, SignalColor]) -> str:
        assert_no_conflicting_greens(values)
        return json.dumps({direction.value: color.value for direction, color in values.items()})

    @staticmethod
    def _validated_signal_json(serialized: str) -> str:
        values = {
            Direction(direction): SignalColor(color)
            for direction, color in json.loads(serialized).items()
        }
        return Store._signal_json(values)

    def create_junction(
        self,
        junction_id: str,
        name: str,
        all_red: dict[Direction, SignalColor],
        now: str,
    ) -> dict[str, Any]:
        serialized = self._signal_json(all_red)
        try:
            with self._lock:
                self._connection.execute(
                    """
                    INSERT INTO junctions (
                        junction_id, name, mode, controller_status,
                        desired_signals, actual_signals, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        junction_id,
                        name,
                        OperatingMode.AUTOMATIC.value,
                        "ONLINE",
                        serialized,
                        serialized,
                        now,
                    ),
                )
        except sqlite3.IntegrityError as exc:
            raise StoreError(f"Junction '{junction_id}' already exists") from exc
        return self.get_junction(junction_id)

    def list_junctions(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT junction_id FROM junctions ORDER BY junction_id"
            ).fetchall()
        return [self.get_junction(row["junction_id"]) for row in rows]

    def get_junction(self, junction_id: str) -> dict[str, Any]:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM junctions WHERE junction_id = ?",
                (junction_id,),
            ).fetchone()
            if row is None:
                raise StoreError(f"Junction '{junction_id}' was not found")
            queue_rows = self._connection.execute(
                """
                SELECT direction, vehicle_type, count
                FROM queues WHERE junction_id = ?
                ORDER BY direction, vehicle_type
                """,
                (junction_id,),
            ).fetchall()
        queues = {
            direction.value: {vehicle_type.value: 0 for vehicle_type in VehicleType}
            for direction in Direction
        }
        for queue in queue_rows:
            queues[queue["direction"]][queue["vehicle_type"]] = queue["count"]
        return {
            "junction_id": row["junction_id"],
            "name": row["name"],
            "mode": row["mode"],
            "controller_status": row["controller_status"],
            "desired_signals": json.loads(row["desired_signals"]),
            "actual_signals": json.loads(row["actual_signals"]),
            "actual_signals_confirmed": bool(row["actual_signals_confirmed"]),
            "transition_stage": row["transition_stage"],
            "target_phase": row["target_phase"],
            "queued_target": row["queued_target"],
            "queued_mode": row["queued_mode"],
            "transition_due_at": row["transition_due_at"],
            "pending_command_id": row["pending_command_id"],
            "pending_deadline": row["pending_deadline"],
            "manual_expires_at": row["manual_expires_at"],
            "fail_safe_retry_count": row["fail_safe_retry_count"],
            "fail_safe_exhausted_logged": bool(row["fail_safe_exhausted_logged"]),
            "updated_at": row["updated_at"],
            "queues": queues,
        }

    def ingest_event(
        self,
        *,
        event_id: str,
        junction_id: str,
        event_type: str,
        vehicle_id: str,
        vehicle_type: VehicleType,
        direction: Direction,
        sequence_no: int,
        occurred_at: str,
        now: str,
    ) -> dict[str, Any]:
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                junction = connection.execute(
                    "SELECT mode FROM junctions WHERE junction_id = ?",
                    (junction_id,),
                ).fetchone()
                if junction is None:
                    raise StoreError(f"Junction '{junction_id}' was not found")

                existing = connection.execute(
                    "SELECT disposition FROM audit_events WHERE event_id = ?",
                    (event_id,),
                ).fetchone()
                if existing is not None:
                    connection.execute("COMMIT")
                    return {
                        "disposition": "DUPLICATE",
                        "queue_changed": False,
                        "junction": self.get_junction(junction_id),
                    }

                vehicle = connection.execute(
                    """
                    SELECT last_sequence_no, queued, direction, vehicle_type FROM vehicles
                    WHERE junction_id = ? AND vehicle_id = ?
                    """,
                    (junction_id, vehicle_id),
                ).fetchone()
                stale = vehicle is not None and sequence_no <= vehicle["last_sequence_no"]
                disposition = "STALE_SEQUENCE" if stale else "ACCEPTED"
                queue_changed = False

                if not stale:
                    is_arrival = event_type == "VEHICLE_ARRIVED"
                    same_queue = (
                        vehicle is not None
                        and bool(vehicle["queued"])
                        and vehicle["direction"] == direction.value
                        and vehicle["vehicle_type"] == vehicle_type.value
                    )
                    if is_arrival and vehicle is not None and vehicle["queued"]:
                        disposition = "ALREADY_QUEUED"
                    elif not is_arrival and not same_queue:
                        disposition = (
                            "CLEAR_WITHOUT_ARRIVAL"
                            if vehicle is None or not vehicle["queued"]
                            else "CLEAR_MISMATCH"
                        )
                    else:
                        queue_direction = (
                            Direction(vehicle["direction"])
                            if not is_arrival and vehicle is not None
                            else direction
                        )
                        queue_vehicle_type = (
                            VehicleType(vehicle["vehicle_type"])
                            if not is_arrival and vehicle is not None
                            else vehicle_type
                        )
                        current = connection.execute(
                            """
                            SELECT count, wait_since FROM queues
                            WHERE junction_id = ? AND direction = ? AND vehicle_type = ?
                            """,
                            (
                                junction_id,
                                queue_direction.value,
                                queue_vehicle_type.value,
                            ),
                        ).fetchone()
                        delta = 1 if is_arrival else -1
                        count = max(0, (current["count"] if current else 0) + delta)
                        wait_since = (
                            (current["wait_since"] if current and current["count"] > 0 else now)
                            if count > 0
                            else None
                        )
                        connection.execute(
                            """
                            INSERT INTO queues(
                                junction_id, direction, vehicle_type, count, wait_since
                            ) VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(junction_id, direction, vehicle_type)
                            DO UPDATE SET count = excluded.count,
                                          wait_since = excluded.wait_since
                            """,
                            (
                                junction_id,
                                queue_direction.value,
                                queue_vehicle_type.value,
                                count,
                                wait_since,
                            ),
                        )
                        queue_changed = True

                    connection.execute(
                        """
                        INSERT INTO vehicles(junction_id, vehicle_id, last_sequence_no)
                        VALUES (?, ?, ?)
                        ON CONFLICT(junction_id, vehicle_id)
                        DO UPDATE SET last_sequence_no = excluded.last_sequence_no
                        """,
                        (junction_id, vehicle_id, sequence_no),
                    )
                    applies_transition = disposition == "ACCEPTED"
                    queued = (
                        int(is_arrival)
                        if applies_transition
                        else vehicle["queued"]
                        if vehicle is not None
                        else 0
                    )
                    vehicle_direction = (
                        direction.value
                        if is_arrival and applies_transition
                        else vehicle["direction"]
                        if vehicle is not None
                        else direction.value
                    )
                    vehicle_kind = (
                        vehicle_type.value
                        if is_arrival and applies_transition
                        else vehicle["vehicle_type"]
                        if vehicle is not None
                        else vehicle_type.value
                    )
                    if vehicle is None:
                        connection.execute(
                            """
                            UPDATE vehicles SET queued = ?, direction = ?, vehicle_type = ?
                            WHERE junction_id = ? AND vehicle_id = ?
                            """,
                            (queued, vehicle_direction, vehicle_kind, junction_id, vehicle_id),
                        )
                    else:
                        connection.execute(
                            """
                            UPDATE vehicles SET queued = ?, direction = ?, vehicle_type = ?
                            WHERE junction_id = ? AND vehicle_id = ?
                            """,
                            (
                                queued,
                                vehicle_direction,
                                vehicle_kind,
                                junction_id,
                                vehicle_id,
                            ),
                        )

                connection.execute(
                    """
                    INSERT INTO audit_events (
                        event_id, junction_id, event_type, vehicle_id, vehicle_type,
                        direction, sequence_no, occurred_at, mode, disposition
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event_id,
                        junction_id,
                        event_type,
                        vehicle_id,
                        vehicle_type.value,
                        direction.value,
                        sequence_no,
                        occurred_at,
                        junction["mode"],
                        disposition,
                    ),
                )
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise

        return {
            "disposition": disposition,
            "queue_changed": queue_changed,
            "junction": self.get_junction(junction_id),
        }

    def update_controller(
        self,
        junction_id: str,
        *,
        status: str,
        mode: str | None,
        now: str,
    ) -> dict[str, Any]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT desired_signals, actual_signals, actual_signals_confirmed, mode
                FROM junctions WHERE junction_id = ?
                """,
                (junction_id,),
            ).fetchone()
            if row is None:
                raise StoreError(f"Junction '{junction_id}' was not found")
            actual = self._validated_signal_json(row["actual_signals"])
            confirmed = bool(row["actual_signals_confirmed"])
            if status == "ACK":
                actual = self._validated_signal_json(row["desired_signals"])
                confirmed = True
            elif status in {"NACK", "OFFLINE", "TIMEOUT"}:
                confirmed = False
            effective_mode = mode or row["mode"]
            if status in {"NACK", "OFFLINE"}:
                effective_mode = OperatingMode.DEGRADED.value
            self._connection.execute(
                """
                UPDATE junctions
                SET controller_status = ?, actual_signals = ?,
                    actual_signals_confirmed = ?, mode = ?, updated_at = ?
                WHERE junction_id = ?
                """,
                (status, actual, int(confirmed), effective_mode, now, junction_id),
            )
        return self.get_junction(junction_id)

    def _issue_command(
        self,
        connection: sqlite3.Connection,
        *,
        junction_id: str,
        signals: dict[Direction, SignalColor],
        stage: TransitionStage,
        target_phase: Phase | None,
        mode: OperatingMode,
        now: str,
        deadline: str,
        manual_expires_at: str | None,
        preserve_queued_target: bool = False,
    ) -> str:
        command_id = uuid.uuid4().hex
        serialized = self._signal_json(signals)
        connection.execute(
            """
            INSERT INTO controller_commands(
                command_id, junction_id, signals, stage, state, issued_at, deadline
            ) VALUES (?, ?, ?, ?, 'PENDING', ?, ?)
            """,
            (command_id, junction_id, serialized, stage.value, now, deadline),
        )
        connection.execute(
            """
            UPDATE junctions
            SET desired_signals = ?, mode = ?, transition_stage = ?,
                target_phase = ?,
                queued_target = CASE WHEN ? THEN queued_target ELSE NULL END,
                queued_mode = CASE WHEN ? THEN queued_mode ELSE NULL END,
                transition_due_at = NULL,
                pending_command_id = ?, pending_deadline = ?,
                manual_expires_at = ?, controller_status = 'PENDING',
                updated_at = ?
            WHERE junction_id = ?
            """,
            (
                serialized,
                mode.value,
                stage.value,
                target_phase.value if target_phase else None,
                preserve_queued_target,
                preserve_queued_target,
                command_id,
                deadline,
                manual_expires_at,
                now,
                junction_id,
            ),
        )
        connection.execute(
            """
            INSERT INTO audit_events(
                event_id, junction_id, event_type, occurred_at, mode,
                disposition, details
            ) VALUES (?, ?, 'CONTROLLER_COMMAND_ISSUED', ?, ?, 'ISSUED', ?)
            """,
            (
                f"command-{command_id}",
                junction_id,
                now,
                mode.value,
                json.dumps(
                    {
                        "command_id": command_id,
                        "stage": stage.value,
                        "signals": json.loads(serialized),
                    }
                ),
            ),
        )
        return command_id

    def _issue_fail_safe_command(
        self,
        connection: sqlite3.Connection,
        *,
        junction_id: str,
        now: str,
        deadline: str,
        controller_status: str,
    ) -> None:
        self._issue_command(
            connection,
            junction_id=junction_id,
            signals=signals_for(None, SignalColor.RED),
            stage=TransitionStage.ALL_RED,
            target_phase=None,
            mode=OperatingMode.DEGRADED,
            now=now,
            deadline=deadline,
            manual_expires_at=None,
        )
        connection.execute(
            """
            UPDATE junctions
            SET mode = 'DEGRADED', controller_status = ?,
                actual_signals_confirmed = 0,
                fail_safe_retry_count = 0, fail_safe_exhausted_logged = 0
            WHERE junction_id = ?
            """,
            (controller_status, junction_id),
        )

    def _retry_fail_safe_command(
        self,
        connection: sqlite3.Connection,
        *,
        row: sqlite3.Row,
        response: str,
        now: str,
        deadline: str,
    ) -> None:
        junction_id = row["junction_id"]
        retry_count = row["fail_safe_retry_count"]
        if retry_count < MAX_FAIL_SAFE_RETRIES:
            self._issue_command(
                connection,
                junction_id=junction_id,
                signals=signals_for(None, SignalColor.RED),
                stage=TransitionStage.ALL_RED,
                target_phase=None,
                mode=OperatingMode.DEGRADED,
                now=now,
                deadline=deadline,
                manual_expires_at=None,
            )
            connection.execute(
                """
                UPDATE junctions
                SET mode = 'DEGRADED', controller_status = ?,
                    actual_signals_confirmed = 0,
                    fail_safe_retry_count = ?
                WHERE junction_id = ?
                """,
                (response, retry_count + 1, junction_id),
            )
            return

        connection.execute(
            """
            UPDATE junctions
            SET mode = 'DEGRADED', controller_status = ?,
                pending_command_id = NULL, pending_deadline = NULL,
                transition_due_at = NULL, actual_signals_confirmed = 0
            WHERE junction_id = ?
            """,
            (response, junction_id),
        )
        if not row["fail_safe_exhausted_logged"]:
            connection.execute(
                """
                INSERT INTO audit_events(
                    event_id, junction_id, event_type, occurred_at, mode,
                    disposition, details
                ) VALUES (?, ?, 'FAIL_SAFE_RETRIES_EXHAUSTED', ?, 'DEGRADED',
                          'EXHAUSTED', ?)
                """,
                (
                    f"fail-safe-exhausted-{uuid.uuid4().hex}",
                    junction_id,
                    now,
                    json.dumps({"retry_count": retry_count, "last_response": response}),
                ),
            )
            connection.execute(
                """
                UPDATE junctions SET fail_safe_exhausted_logged = 1
                WHERE junction_id = ?
                """,
                (junction_id,),
            )

    def request_fail_safe_recovery(
        self,
        junction_id: str,
        now: str,
        deadline: str,
    ) -> dict[str, Any]:
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT * FROM junctions WHERE junction_id = ?",
                    (junction_id,),
                ).fetchone()
                if row is None:
                    raise StoreError(f"Junction '{junction_id}' was not found")
                if row["mode"] != OperatingMode.DEGRADED.value:
                    raise StoreError("All-red recovery is only available in DEGRADED mode")
                if row["pending_command_id"] or row["transition_due_at"]:
                    raise StoreError("A controller command or signal transition is already active")
                actual_signals = json.loads(row["actual_signals"])
                if (
                    row["controller_status"] == "ONLINE"
                    and row["actual_signals_confirmed"]
                    and all(color == SignalColor.RED.value for color in actual_signals.values())
                ):
                    raise StoreError(
                        "Fail-safe all-red is already confirmed; return to automatic mode"
                    )

                command_id = self._issue_command(
                    connection,
                    junction_id=junction_id,
                    signals=signals_for(None, SignalColor.RED),
                    stage=TransitionStage.ALL_RED,
                    target_phase=None,
                    mode=OperatingMode.DEGRADED,
                    now=now,
                    deadline=deadline,
                    manual_expires_at=None,
                )
                connection.execute(
                    """
                    UPDATE junctions SET actual_signals_confirmed = 0
                    WHERE junction_id = ?
                    """,
                    (junction_id,),
                )
                connection.execute(
                    """
                    INSERT INTO audit_events(
                        event_id, junction_id, event_type, occurred_at,
                        mode, disposition, details
                    ) VALUES (?, ?, 'FAIL_SAFE_RECOVERY_REQUESTED', ?,
                              'DEGRADED', 'ACCEPTED', ?)
                    """,
                    (
                        f"fail-safe-recovery-{uuid.uuid4().hex}",
                        junction_id,
                        now,
                        json.dumps(
                            {
                                "command_id": command_id,
                                "previous_controller_status": row["controller_status"],
                                "retry_count": row["fail_safe_retry_count"],
                            }
                        ),
                    ),
                )
                connection.execute("COMMIT")
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise
        return self.get_junction(junction_id)

    def start_transition(
        self,
        junction_id: str,
        target_phase: Phase,
        mode: OperatingMode,
        now: str,
        deadline: str,
        manual_expires_at: str | None = None,
        supersede_pending: bool = False,
        allow_recovery: bool = False,
        allow_automatic_override: bool = False,
        automatic_scheduler: bool = False,
    ) -> dict[str, Any] | None:
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT * FROM junctions WHERE junction_id = ?",
                    (junction_id,),
                ).fetchone()
                if row is None:
                    raise StoreError(f"Junction '{junction_id}' was not found")
                if automatic_scheduler and (
                    row["mode"] != OperatingMode.AUTOMATIC.value
                    or row["pending_command_id"]
                ):
                    connection.execute("COMMIT")
                    return None
                if (
                    row["mode"] == OperatingMode.EMERGENCY.value
                    and mode != OperatingMode.EMERGENCY
                ):
                    raise StoreError("Cannot override EMERGENCY mode")
                if (
                    mode == OperatingMode.AUTOMATIC
                    and row["mode"] != OperatingMode.AUTOMATIC.value
                    and not allow_automatic_override
                ):
                    raise StoreError(
                        "Automatic scheduling requires AUTOMATIC mode"
                    )
                was_degraded = row["mode"] == OperatingMode.DEGRADED.value
                if was_degraded and not allow_recovery:
                    raise StoreError("Cannot start a transition while junction is DEGRADED")
                if was_degraded and (
                    row["pending_command_id"]
                    or row["controller_status"] != "ONLINE"
                    or not row["actual_signals_confirmed"]
                    or any(
                        color != SignalColor.RED.value
                        for color in json.loads(row["actual_signals"]).values()
                    )
                ):
                    raise StoreError("Fail-safe all-red state must be acknowledged before recovery")
                if row["transition_due_at"] and not row["pending_command_id"]:
                    queued_mode = (
                        OperatingMode(row["queued_mode"])
                        if row["queued_mode"]
                        else None
                    )
                    mode_priority = {
                        OperatingMode.AUTOMATIC: 0,
                        OperatingMode.MANUAL: 1,
                        OperatingMode.EMERGENCY: 2,
                    }
                    if (
                        queued_mode is None
                        or mode_priority.get(mode, -1) >= mode_priority[queued_mode]
                    ):
                        connection.execute(
                            """
                            UPDATE junctions
                            SET queued_target = ?, queued_mode = ?, mode = ?,
                                manual_expires_at = ?, updated_at = ?
                            WHERE junction_id = ?
                            """,
                            (
                                target_phase.value,
                                mode.value,
                                mode.value,
                                manual_expires_at,
                                now,
                                junction_id,
                            ),
                        )
                    connection.execute("COMMIT")
                    return self.get_junction(junction_id)
                if row["pending_command_id"]:
                    if not supersede_pending:
                        raise StoreError("A controller command is already pending")
                    connection.execute(
                        """
                        UPDATE controller_commands
                        SET state = 'SUPERSEDED', responded_at = ?
                        WHERE command_id = ? AND state = 'PENDING'
                        """,
                        (now, row["pending_command_id"]),
                    )
                    connection.execute(
                        """
                        UPDATE junctions SET pending_command_id = NULL,
                            pending_deadline = NULL, transition_due_at = NULL
                        WHERE junction_id = ?
                        """,
                        (junction_id,),
                    )
                actual = {
                    Direction(direction): SignalColor(color)
                    for direction, color in json.loads(row["actual_signals"]).items()
                }
                current_phase = next(
                    (
                        phase
                        for phase in Phase
                        if any(
                            actual[direction] == SignalColor.GREEN
                            for direction in (
                                (Direction.NORTH, Direction.SOUTH)
                                if phase == Phase.NORTH_SOUTH
                                else (Direction.EAST, Direction.WEST)
                            )
                        )
                    ),
                    None,
                )
                already_target_green = (
                    current_phase == target_phase
                    and all(
                        actual[direction] == SignalColor.GREEN
                        for direction in (
                            (Direction.NORTH, Direction.SOUTH)
                            if target_phase == Phase.NORTH_SOUTH
                            else (Direction.EAST, Direction.WEST)
                        )
                    )
                )
                if already_target_green:
                    desired = self._signal_json(
                        signals_for(target_phase, SignalColor.GREEN)
                    )
                    connection.execute(
                        """
                        UPDATE junctions
                        SET desired_signals = ?, transition_stage = ?,
                            controller_status = CASE
                                WHEN controller_status = 'PENDING' AND actual_signals_confirmed = 1
                                THEN 'ONLINE' ELSE controller_status END,
                            queued_target = NULL, queued_mode = NULL,
                            mode = ?, target_phase = ?, manual_expires_at = ?,
                            updated_at = ?
                        WHERE junction_id = ?
                        """,
                        (
                            desired,
                            TransitionStage.GREEN.value,
                            mode.value,
                            target_phase.value,
                            manual_expires_at,
                            now,
                            junction_id,
                        ),
                    )
                else:
                    initial_stage = (
                        TransitionStage.YELLOW
                        if current_phase is not None and current_phase != target_phase
                        else TransitionStage.ALL_RED
                    )
                    initial_signals = (
                        signals_for(current_phase, SignalColor.YELLOW)
                        if initial_stage == TransitionStage.YELLOW
                        else signals_for(None, SignalColor.RED)
                    )
                    self._issue_command(
                        connection,
                        junction_id=junction_id,
                        signals=initial_signals,
                        stage=initial_stage,
                        target_phase=target_phase,
                        mode=mode,
                        now=now,
                        deadline=deadline,
                        manual_expires_at=manual_expires_at,
                    )
                connection.execute("COMMIT")
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise
        return self.get_junction(junction_id)

    def advance_due_transitions(
        self, now: str, deadline: str
    ) -> list[dict[str, Any]]:
        advanced: list[dict[str, Any]] = []
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                rows = connection.execute(
                    """
                    SELECT * FROM junctions
                    WHERE transition_due_at IS NOT NULL
                      AND transition_due_at <= ?
                      AND pending_command_id IS NULL
                    """,
                    (now,),
                ).fetchall()
                for row in rows:
                    stage = TransitionStage(row["transition_stage"])
                    target = (
                        Phase(row["queued_target"])
                        if row["queued_target"]
                        else Phase(row["target_phase"])
                        if row["target_phase"]
                        else None
                    )
                    mode = (
                        OperatingMode(row["queued_mode"])
                        if row["queued_mode"]
                        else OperatingMode(row["mode"])
                    )
                    if stage == TransitionStage.YELLOW:
                        next_stage = TransitionStage.ALL_RED
                        signals = signals_for(None, SignalColor.RED)
                    elif stage == TransitionStage.ALL_RED and target is not None:
                        next_stage = TransitionStage.GREEN
                        signals = signals_for(target, SignalColor.GREEN)
                    else:
                        connection.execute(
                            """
                            UPDATE junctions SET transition_due_at = NULL,
                                updated_at = ? WHERE junction_id = ?
                            """,
                            (now, row["junction_id"]),
                        )
                        continue
                    self._issue_command(
                        connection,
                        junction_id=row["junction_id"],
                        signals=signals,
                        stage=next_stage,
                        target_phase=target,
                        mode=mode,
                        now=now,
                        deadline=deadline,
                        manual_expires_at=row["manual_expires_at"],
                        preserve_queued_target=next_stage == TransitionStage.ALL_RED,
                    )
                    advanced.append(
                        {"junction_id": row["junction_id"], "stage": next_stage.value}
                    )
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
        return advanced

    def acknowledge_controller(
        self,
        junction_id: str,
        response: str,
        now: str,
        deadline: str,
        expected_command_id: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT * FROM junctions WHERE junction_id = ?",
                    (junction_id,),
                ).fetchone()
                if row is None:
                    raise StoreError(f"Junction '{junction_id}' was not found")
                command_id = row["pending_command_id"]
                if not command_id:
                    raise StoreError("There is no pending controller command to acknowledge")
                if expected_command_id and command_id != expected_command_id:
                    raise StoreError("Controller command ID does not match the pending command")
                command = connection.execute(
                    "SELECT * FROM controller_commands WHERE command_id = ?",
                    (command_id,),
                ).fetchone()
                if command is None or command["state"] != "PENDING":
                    raise StoreError("Pending controller command is missing or already resolved")

                if response == "ACK":
                    target_signals = self._validated_signal_json(command["signals"])
                    stage = TransitionStage(command["stage"])
                    reset_fail_safe_retries = (
                        stage == TransitionStage.ALL_RED
                        and row["mode"] == OperatingMode.DEGRADED.value
                    )
                    connection.execute(
                        """
                        UPDATE controller_commands
                        SET state = 'ACK', responded_at = ? WHERE command_id = ?
                        """,
                        (now, command_id),
                    )
                    self._record_controller_response(
                        connection, junction_id, command_id, stage, response, row["mode"], now
                    )
                    if stage == TransitionStage.GREEN:
                        due_at = None
                        pending_deadline = None
                    elif row["mode"] == OperatingMode.DEGRADED.value:
                        due_at = None
                        pending_deadline = None
                    else:
                        seconds = 5 if stage == TransitionStage.YELLOW else 2
                        due_at = (
                            datetime_from_iso(now)
                            + timedelta(seconds=seconds)
                        ).isoformat()
                        pending_deadline = None
                    connection.execute(
                        """
                        UPDATE junctions
                        SET actual_signals = ?, controller_status = 'ONLINE',
                            actual_signals_confirmed = 1,
                            pending_command_id = NULL, pending_deadline = ?,
                            transition_due_at = ?,
                            fail_safe_retry_count = CASE WHEN ? THEN 0
                                ELSE fail_safe_retry_count END,
                            fail_safe_exhausted_logged = CASE WHEN ? THEN 0
                                ELSE fail_safe_exhausted_logged END,
                            updated_at = ?
                        WHERE junction_id = ?
                        """,
                        (
                            target_signals,
                            pending_deadline,
                            due_at,
                            reset_fail_safe_retries,
                            reset_fail_safe_retries,
                            now,
                            junction_id,
                        ),
                    )
                else:
                    stage = TransitionStage(command["stage"])
                    connection.execute(
                        """
                        UPDATE controller_commands
                        SET state = ?, responded_at = ? WHERE command_id = ?
                        """,
                        (response, now, command_id),
                    )
                    self._record_controller_response(
                        connection,
                        junction_id,
                        command_id,
                        stage,
                        response,
                        row["mode"],
                        now,
                    )
                    if (
                        row["mode"] == OperatingMode.DEGRADED.value
                        and stage == TransitionStage.ALL_RED
                    ):
                        self._retry_fail_safe_command(
                            connection,
                            row=row,
                            response=response,
                            now=now,
                            deadline=deadline,
                        )
                    else:
                        self._issue_fail_safe_command(
                            connection,
                            junction_id=junction_id,
                            now=now,
                            deadline=deadline,
                            controller_status=response,
                        )
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
        return self.get_junction(junction_id)

    def fail_expired_commands(self, now: str, deadline: str) -> list[str]:
        failed: list[str] = []
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                rows = connection.execute(
                    """
                    SELECT * FROM junctions
                    WHERE pending_command_id IS NOT NULL AND pending_deadline <= ?
                    """,
                    (now,),
                ).fetchall()
                for row in rows:
                    command_id = row["pending_command_id"]
                    command = connection.execute(
                        "SELECT stage FROM controller_commands WHERE command_id = ?",
                        (command_id,),
                    ).fetchone()
                    connection.execute(
                        """
                        UPDATE controller_commands
                        SET state = 'TIMEOUT', responded_at = ?
                        WHERE command_id = ? AND state = 'PENDING'
                        """,
                        (now, command_id),
                    )
                    self._record_controller_response(
                        connection,
                        row["junction_id"],
                        command_id,
                        TransitionStage(command["stage"]),
                        "TIMEOUT",
                        row["mode"],
                        now,
                    )
                    stage = TransitionStage(command["stage"])
                    if (
                        row["mode"] == OperatingMode.DEGRADED.value
                        and stage == TransitionStage.ALL_RED
                    ):
                        self._retry_fail_safe_command(
                            connection,
                            row=row,
                            response="TIMEOUT",
                            now=now,
                            deadline=deadline,
                        )
                    else:
                        self._issue_fail_safe_command(
                            connection,
                            junction_id=row["junction_id"],
                            now=now,
                            deadline=deadline,
                            controller_status="TIMEOUT",
                        )
                    failed.append(row["junction_id"])
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
        return failed

    @staticmethod
    def _record_controller_response(
        connection: sqlite3.Connection,
        junction_id: str,
        command_id: str,
        stage: TransitionStage,
        response: str,
        mode: str,
        now: str,
    ) -> None:
        connection.execute(
            """
            INSERT INTO audit_events(
                event_id, junction_id, event_type, occurred_at,
                mode, disposition, details
            ) VALUES (?, ?, 'CONTROLLER_RESPONSE', ?, ?, ?, ?)
            """,
            (
                f"controller-response-{command_id}",
                junction_id,
                now,
                mode,
                response,
                json.dumps({"command_id": command_id, "stage": stage.value}),
            ),
        )

    def expire_manual_modes(self, now: str) -> list[str]:
        expired: list[str] = []
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                rows = connection.execute(
                    """
                    SELECT junction_id FROM junctions
                    WHERE mode = 'MANUAL' AND manual_expires_at IS NOT NULL
                      AND manual_expires_at <= ?
                      AND pending_command_id IS NULL
                      AND transition_due_at IS NULL
                    """,
                    (now,),
                ).fetchall()
                for row in rows:
                    connection.execute(
                        """
                        UPDATE junctions
                        SET mode = 'AUTOMATIC', target_phase = NULL,
                            manual_expires_at = NULL, updated_at = ?
                        WHERE junction_id = ?
                        """,
                        (now, row["junction_id"]),
                    )
                    expired.append(row["junction_id"])
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
        return expired

    def phase_wait_seconds(self, junction_id: str, now: str) -> dict[Phase, float]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT direction, wait_since FROM queues
                WHERE junction_id = ? AND count > 0 AND wait_since IS NOT NULL
                """,
                (junction_id,),
            ).fetchall()
        waits = {phase: 0.0 for phase in Phase}
        now_dt = datetime_from_iso(now)
        for row in rows:
            phase = phase_for_direction(Direction(row["direction"]))
            started = datetime_from_iso(row["wait_since"])
            waits[phase] = max(waits[phase], (now_dt - started).total_seconds())
        return waits

    def recover_interrupted_transitions(self, now: str, deadline: str) -> list[str]:
        recovered: list[str] = []
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                rows = connection.execute(
                    """
                    SELECT * FROM junctions
                    WHERE pending_command_id IS NOT NULL
                       OR transition_due_at IS NOT NULL
                    """
                ).fetchall()
                for row in rows:
                    if row["pending_command_id"]:
                        connection.execute(
                            """
                            UPDATE controller_commands
                            SET state = 'INTERRUPTED', responded_at = ?
                            WHERE command_id = ? AND state = 'PENDING'
                            """,
                            (now, row["pending_command_id"]),
                        )
                    if row["mode"] == OperatingMode.DEGRADED.value:
                        self._retry_fail_safe_command(
                            connection,
                            row=row,
                            response="RECOVERY",
                            now=now,
                            deadline=deadline,
                        )
                    else:
                        self._issue_fail_safe_command(
                            connection,
                            junction_id=row["junction_id"],
                            now=now,
                            deadline=deadline,
                            controller_status="PENDING",
                        )
                    connection.execute(
                        """
                        INSERT INTO audit_events(
                            event_id, junction_id, event_type, occurred_at,
                            mode, disposition, details
                        ) VALUES (?, ?, 'TRANSITION_RECOVERY_REQUIRED', ?,
                                  'DEGRADED', 'FAIL_SAFE', ?)
                        """,
                        (
                            f"recovery-{uuid.uuid4().hex}",
                            row["junction_id"],
                            now,
                            json.dumps(
                                {
                                    "previous_stage": row["transition_stage"],
                                    "actual_signals": json.loads(row["actual_signals"]),
                                }
                            ),
                        ),
                    )
                    recovered.append(row["junction_id"])
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise
        return recovered

    def set_mode(
        self,
        junction_id: str,
        mode: OperatingMode,
        now: str,
        *,
        allow_recovery: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT * FROM junctions WHERE junction_id = ?",
                    (junction_id,),
                ).fetchone()
                if row is None:
                    raise StoreError(f"Junction '{junction_id}' was not found")
                if row["mode"] == OperatingMode.EMERGENCY.value and (
                    mode != OperatingMode.EMERGENCY
                ):
                    raise StoreError("Cannot override EMERGENCY mode")
                if row["pending_command_id"] or row["transition_due_at"]:
                    raise StoreError("Cannot change mode while a signal transition is active")
                if row["mode"] == OperatingMode.DEGRADED.value and (
                    mode != OperatingMode.DEGRADED
                ):
                    if not allow_recovery:
                        raise StoreError("Cannot leave DEGRADED mode without recovery")
                    if (
                        row["controller_status"] != "ONLINE"
                        or not row["actual_signals_confirmed"]
                        or any(
                            color != SignalColor.RED.value
                            for color in json.loads(row["actual_signals"]).values()
                        )
                    ):
                        raise StoreError(
                            "Fail-safe all-red state must be acknowledged before recovery"
                        )
                connection.execute(
                    """
                    UPDATE junctions
                    SET mode = ?,
                        manual_expires_at = CASE
                            WHEN ? = 'AUTOMATIC' THEN NULL ELSE manual_expires_at END,
                        updated_at = ?
                    WHERE junction_id = ?
                    """,
                    (mode.value, mode.value, now, junction_id),
                )
                connection.execute("COMMIT")
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise
        return self.get_junction(junction_id)

    def clear_emergency_if_idle(
        self, junction_id: str, now: str
    ) -> tuple[dict[str, Any], bool]:
        with self._lock:
            connection = self._connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT * FROM junctions WHERE junction_id = ?",
                    (junction_id,),
                ).fetchone()
                if row is None:
                    raise StoreError(f"Junction '{junction_id}' was not found")
                emergency_queue = connection.execute(
                    """
                    SELECT 1 FROM queues
                    WHERE junction_id = ? AND vehicle_type = 'EMERGENCY' AND count > 0
                    LIMIT 1
                    """,
                    (junction_id,),
                ).fetchone()
                cleared = (
                    row["mode"] == OperatingMode.EMERGENCY.value
                    and not emergency_queue
                    and not row["pending_command_id"]
                    and not row["transition_due_at"]
                )
                if cleared:
                    connection.execute(
                        """
                        UPDATE junctions
                        SET mode = 'AUTOMATIC', target_phase = NULL,
                            queued_target = NULL, queued_mode = NULL,
                            manual_expires_at = NULL, updated_at = ?
                        WHERE junction_id = ?
                        """,
                        (now, junction_id),
                    )
                connection.execute("COMMIT")
            except Exception:
                if connection.in_transaction:
                    connection.execute("ROLLBACK")
                raise
        return self.get_junction(junction_id), cleared

    def add_audit_action(
        self,
        *,
        event_id: str,
        junction_id: str,
        event_type: str,
        mode: OperatingMode,
        occurred_at: str,
        details: dict[str, Any],
        direction: Direction | None = None,
    ) -> None:
        with self._lock:
            self._connection.execute(
                """
                INSERT INTO audit_events (
                    event_id, junction_id, event_type, direction, occurred_at,
                    mode, disposition, details
                ) VALUES (?, ?, ?, ?, ?, ?, 'ACCEPTED', ?)
                """,
                (
                    event_id,
                    junction_id,
                    event_type,
                    direction.value if direction else None,
                    occurred_at,
                    mode.value,
                    json.dumps(details),
                ),
            )

    def history(
        self,
        junction_id: str,
        *,
        event_type: str | None,
        direction: Direction | None,
        mode: OperatingMode | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        clauses = ["junction_id = ?"]
        parameters: list[Any] = [junction_id]
        if event_type:
            clauses.append("event_type = ?")
            parameters.append(event_type)
        if direction:
            clauses.append("direction = ?")
            parameters.append(direction.value)
        if mode:
            clauses.append("mode = ?")
            parameters.append(mode.value)
        parameters.append(limit)
        with self._lock:
            exists = self._connection.execute(
                "SELECT 1 FROM junctions WHERE junction_id = ?",
                (junction_id,),
            ).fetchone()
            if exists is None:
                raise StoreError(f"Junction '{junction_id}' was not found")
            rows = self._connection.execute(
                f"""
                SELECT event_id, event_type, vehicle_id, vehicle_type, direction,
                       sequence_no, occurred_at, recorded_at, mode, disposition, details
                FROM audit_events
                WHERE {' AND '.join(clauses)}
                ORDER BY recorded_at DESC, rowid DESC
                LIMIT ?
                """,
                parameters,
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["details"] = json.loads(item["details"])
            result.append(item)
        return result
