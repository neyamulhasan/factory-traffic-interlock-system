from __future__ import annotations

import asyncio
import logging
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, field_validator

from .domain import (
    Direction,
    OperatingMode,
    Phase,
    SignalColor,
    TelemetryType,
    VehicleType,
    phase_for_direction,
    select_phase,
    score_phases,
    signals_for,
)
from .store import Store, StoreError


DEFAULT_DB = Path(__file__).resolve().parents[1] / "data" / "traffic.sqlite3"
store = Store(os.environ.get("TRAFFIC_DB_PATH", str(DEFAULT_DB)))
logger = logging.getLogger(__name__)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso_after(seconds: int) -> str:
    return (utc_now() + timedelta(seconds=seconds)).isoformat()


def _phase_queues(junction: dict) -> dict[Phase, int]:
    result = {phase: 0 for phase in Phase}
    for direction_name, vehicle_counts in junction["queues"].items():
        phase = phase_for_direction(Direction(direction_name))
        result[phase] += sum(vehicle_counts.values())
    return result


def _green_phase(junction: dict) -> Phase | None:
    for phase in Phase:
        directions = (
            (Direction.NORTH, Direction.SOUTH)
            if phase == Phase.NORTH_SOUTH
            else (Direction.EAST, Direction.WEST)
        )
        if all(
            junction["actual_signals"][direction.value] == SignalColor.GREEN.value
            for direction in directions
        ):
            return phase
    return None


def _schedule_if_needed(junction_id: str) -> dict | None:
    junction = _get_junction(junction_id)
    if not any(_phase_queues(junction).values()):
        return None

    now = utc_now()
    waits = store.phase_wait_seconds(junction_id, now.isoformat())
    queues = {
        Direction(direction): {
            VehicleType(vehicle_type): count
            for vehicle_type, count in by_type.items()
        }
        for direction, by_type in junction["queues"].items()
    }
    target = select_phase(queues, waits)
    if _green_phase(junction) == target:
        return None
    try:
        return store.start_transition(
            junction_id,
            target,
            OperatingMode.AUTOMATIC,
            now.isoformat(),
            (now + timedelta(seconds=10)).isoformat(),
            automatic_scheduler=True,
        )
    except StoreError:
        logger.exception("Could not schedule junction %s", junction_id)
        return None


def _clear_emergency_if_idle(junction_id: str, now: str) -> dict:
    updated, emergency_cleared = store.clear_emergency_if_idle(junction_id, now)
    if emergency_cleared:
        store.add_audit_action(
            event_id=f"emergency-cleared-{uuid.uuid4().hex}",
            junction_id=junction_id,
            event_type="EMERGENCY_MODE_CLEARED",
            mode=OperatingMode.AUTOMATIC,
            occurred_at=now,
            details={},
        )
    return updated


async def _maintenance_loop() -> None:
    while True:
        now = utc_now()
        try:
            store.fail_expired_commands(
                now.isoformat(),
                (now + timedelta(seconds=10)).isoformat(),
            )
            store.advance_due_transitions(
                now.isoformat(),
                (now + timedelta(seconds=10)).isoformat(),
            )
            expired = store.expire_manual_modes(now.isoformat())
            for junction_id in expired:
                store.add_audit_action(
                    event_id=f"manual-expired-{uuid.uuid4().hex}",
                    junction_id=junction_id,
                    event_type="MANUAL_OVERRIDE_EXPIRED",
                    mode=OperatingMode.AUTOMATIC,
                    occurred_at=now.isoformat(),
                    details={"policy": "automatic mode resumes after five minutes"},
                )
            for junction in store.list_junctions():
                if junction["mode"] == OperatingMode.EMERGENCY.value:
                    _clear_emergency_if_idle(junction["junction_id"], now.isoformat())
                _schedule_if_needed(junction["junction_id"])
        except Exception:
            logger.exception("Interlock maintenance iteration failed")
        await asyncio.sleep(0.1)


@asynccontextmanager
async def lifespan(_: FastAPI):
    store.reopen()
    try:
        store.get_junction("junction-a")
    except StoreError:
        store.create_junction(
            "junction-a",
            "Junction A",
            signals_for(None, SignalColor.RED),
            utc_now().isoformat(),
        )
    now = utc_now()
    store.recover_interrupted_transitions(
        now.isoformat(),
        (now + timedelta(seconds=10)).isoformat(),
    )
    maintenance = asyncio.create_task(_maintenance_loop())
    try:
        yield
    finally:
        maintenance.cancel()
        try:
            await maintenance
        except asyncio.CancelledError:
            pass
        store.close()


app = FastAPI(
    title="Factory Traffic Interlock API",
    version="0.1.0",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class JunctionCreate(StrictModel):
    junction_id: str | None = Field(default=None, min_length=1, max_length=80)
    name: str = Field(min_length=1, max_length=120)


class TelemetryEvent(StrictModel):
    event_id: str = Field(min_length=1, max_length=120)
    junction_id: str = Field(min_length=1, max_length=80)
    vehicle_id: str = Field(min_length=1, max_length=120)
    vehicle_type: VehicleType
    event_type: TelemetryType
    direction: Direction
    sequence_no: int = Field(ge=1)
    timestamp: datetime

    @field_validator("timestamp")
    @classmethod
    def require_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a timezone")
        return value


class OperatorCommand(StrictModel):
    command_type: Literal["MANUAL_GREEN_REQUEST", "RETURN_TO_AUTOMATIC"]
    direction: Direction | None = None


class ControllerResponse(StrictModel):
    junction_id: str = Field(min_length=1, max_length=80)
    command_id: str = Field(min_length=1, max_length=80)
    response: Literal["ACK", "NACK", "OFFLINE", "DELAYED_ACK"]
    delay_ms: int | None = Field(default=None, ge=1, le=30_000)


def _get_junction(junction_id: str) -> dict:
    try:
        return store.get_junction(junction_id)
    except StoreError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/junctions")
def list_junctions() -> list[dict]:
    return store.list_junctions()


@app.post("/api/junctions", status_code=201)
def create_junction(payload: JunctionCreate) -> dict:
    junction_id = payload.junction_id or f"junction-{uuid.uuid4().hex[:8]}"
    try:
        return store.create_junction(
            junction_id,
            payload.name,
            signals_for(None, SignalColor.RED),
            utc_now().isoformat(),
        )
    except StoreError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.get("/api/junctions/{junction_id}")
def get_junction(junction_id: str) -> dict:
    return _get_junction(junction_id)


@app.post("/api/telemetry/events")
def ingest_telemetry(payload: TelemetryEvent) -> dict:
    junction = _get_junction(payload.junction_id)
    try:
        result = store.ingest_event(
            event_id=payload.event_id,
            junction_id=payload.junction_id,
            event_type=payload.event_type.value,
            vehicle_id=payload.vehicle_id,
            vehicle_type=payload.vehicle_type,
            direction=payload.direction,
            sequence_no=payload.sequence_no,
            occurred_at=payload.timestamp.isoformat(),
            now=utc_now().isoformat(),
        )
    except StoreError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    queues = {
        Direction(direction): {
            VehicleType(vehicle_type): count
            for vehicle_type, count in by_type.items()
        }
        for direction, by_type in result["junction"]["queues"].items()
    }
    phase_queues = {
        phase: sum(
            count
            for direction, by_type in queues.items()
            if phase_for_direction(direction) == phase
            for count in by_type.values()
        )
        for phase in Phase
    }
    scores = score_phases(
        queues,
        store.phase_wait_seconds(payload.junction_id, utc_now().isoformat()),
    )
    result["scheduler"] = {
        "scores": {phase.value: score for phase, score in scores.items()},
        "phase_queue_counts": {
            phase.value: count for phase, count in phase_queues.items()
        },
    }
    result["junction"]["previous_mode"] = junction["mode"]

    updated = result["junction"]
    if (
        payload.event_type == TelemetryType.VEHICLE_ARRIVED
        and payload.vehicle_type == VehicleType.EMERGENCY
        and result["disposition"] == "ACCEPTED"
    ):
        try:
            updated = store.start_transition(
                payload.junction_id,
                phase_for_direction(payload.direction),
                OperatingMode.EMERGENCY,
                utc_now().isoformat(),
                _iso_after(10),
                supersede_pending=True,
            )
        except StoreError as exc:
            if "DEGRADED" in str(exc):
                store.add_audit_action(
                    event_id=f"emergency-blocked-{uuid.uuid4().hex}",
                    junction_id=payload.junction_id,
                    event_type="EMERGENCY_PREEMPTION_BLOCKED",
                    mode=OperatingMode.DEGRADED,
                    occurred_at=utc_now().isoformat(),
                    details={"reason": str(exc)},
                )
                updated = _get_junction(payload.junction_id)
            else:
                logger.exception("Could not preempt junction for emergency telemetry")
    else:
        updated = _clear_emergency_if_idle(payload.junction_id, utc_now().isoformat())
    result["junction"] = updated
    _schedule_if_needed(payload.junction_id)
    return result


@app.post("/api/junctions/{junction_id}/commands")
async def submit_command(junction_id: str, payload: OperatorCommand) -> dict:
    junction = _get_junction(junction_id)
    if payload.command_type == "MANUAL_GREEN_REQUEST":
        if payload.direction is None:
            raise HTTPException(
                status_code=422,
                detail="direction is required for MANUAL_GREEN_REQUEST",
            )
        mode = OperatingMode.MANUAL
        target = phase_for_direction(payload.direction)
        expires_at = _iso_after(300)
    else:
        if payload.direction is not None:
            raise HTTPException(
                status_code=422,
                detail="direction is not accepted for RETURN_TO_AUTOMATIC",
            )
        mode = OperatingMode.AUTOMATIC
        queues = {
            Direction(direction): {
                VehicleType(vehicle_type): count
                for vehicle_type, count in by_type.items()
            }
            for direction, by_type in junction["queues"].items()
        }
        waits = store.phase_wait_seconds(junction_id, utc_now().isoformat())
        target = select_phase(queues, waits) if any(_phase_queues(junction).values()) else _green_phase(junction)
        expires_at = None

    try:
        now = utc_now()
        if target is not None:
            updated = store.start_transition(
                junction_id,
                target,
                mode,
                now.isoformat(),
                (now + timedelta(seconds=10)).isoformat(),
                manual_expires_at=expires_at,
                allow_recovery=payload.command_type == "RETURN_TO_AUTOMATIC",
                allow_automatic_override=(
                    payload.command_type == "RETURN_TO_AUTOMATIC"
                ),
            )
            if (
                payload.command_type == "RETURN_TO_AUTOMATIC"
                and updated["mode"] != OperatingMode.AUTOMATIC.value
            ):
                raise HTTPException(
                    status_code=409,
                    detail="Cannot return to automatic while a higher-priority transition is queued",
                )
        else:
            updated = store.set_mode(
                junction_id,
                mode,
                now.isoformat(),
                allow_recovery=payload.command_type == "RETURN_TO_AUTOMATIC",
            )
        store.add_audit_action(
            event_id=f"command-{uuid.uuid4().hex}",
            junction_id=junction_id,
            event_type=payload.command_type,
            mode=OperatingMode(updated["mode"]),
            occurred_at=utc_now().isoformat(),
            direction=payload.direction,
            details={
                "direction": payload.direction.value if payload.direction else None,
                "recovery": payload.command_type == "RETURN_TO_AUTOMATIC",
            },
        )
    except StoreError as exc:
        status = 404 if "was not found" in str(exc) else 409
        raise HTTPException(status_code=status, detail=str(exc)) from exc

    return {
        "junction": updated,
        "accepted": True,
        "note": "The transition advances only after controller acknowledgement and clearance timers.",
    }


@app.post("/api/junctions/{junction_id}/recovery")
def request_fail_safe_recovery(junction_id: str) -> dict:
    _get_junction(junction_id)
    now = utc_now()
    try:
        updated = store.request_fail_safe_recovery(
            junction_id,
            now.isoformat(),
            (now + timedelta(seconds=10)).isoformat(),
        )
    except StoreError as exc:
        status = 404 if "was not found" in str(exc) else 409
        raise HTTPException(status_code=status, detail=str(exc)) from exc

    return {
        "junction": updated,
        "accepted": True,
        "note": (
            "The junction remains DEGRADED until the all-red command is acknowledged; "
            "then return it to automatic mode."
        ),
    }


async def _delayed_ack(junction_id: str, command_id: str, delay_ms: int) -> None:
    await asyncio.sleep(delay_ms / 1000)
    try:
        now = utc_now()
        store.acknowledge_controller(
            junction_id,
            "ACK",
            now.isoformat(),
            (now + timedelta(seconds=10)).isoformat(),
            expected_command_id=command_id,
        )
    except StoreError:
        logger.exception("Could not apply delayed controller ACK for %s", junction_id)


@app.post("/api/controller/ack")
async def controller_response(payload: ControllerResponse) -> dict:
    if payload.response == "DELAYED_ACK":
        if payload.delay_ms is None:
            raise HTTPException(
                status_code=422,
                detail="delay_ms is required for DELAYED_ACK",
            )
        junction = _get_junction(payload.junction_id)
        if not junction["pending_command_id"]:
            raise HTTPException(
                status_code=409,
                detail="There is no pending controller command to acknowledge",
            )
        if junction["pending_command_id"] != payload.command_id:
            raise HTTPException(
                status_code=409,
                detail="Controller command ID does not match the pending command",
            )
        asyncio.create_task(
            _delayed_ack(payload.junction_id, payload.command_id, payload.delay_ms)
        )
        return {
            "junction": junction,
            "response": payload.response,
            "command_id": payload.command_id,
            "delay_ms": payload.delay_ms,
            "note": "The desired state will be acknowledged after the requested delay.",
        }

    try:
        now = utc_now()
        updated = store.acknowledge_controller(
            payload.junction_id,
            payload.response,
            now.isoformat(),
            (now + timedelta(seconds=10)).isoformat(),
            expected_command_id=payload.command_id,
        )
    except StoreError as exc:
        status = 404 if "was not found" in str(exc) else 409
        raise HTTPException(status_code=status, detail=str(exc)) from exc
    return {
        "junction": updated,
        "response": payload.response,
        "command_id": payload.command_id,
    }


@app.get("/api/junctions/{junction_id}/history")
def junction_history(
    junction_id: str,
    event_type: Annotated[str | None, Query(max_length=80)] = None,
    direction: Direction | None = None,
    mode: OperatingMode | None = None,
    limit: int = Query(default=100, ge=1, le=500),
) -> list[dict]:
    try:
        return store.history(
            junction_id,
            event_type=event_type,
            direction=direction,
            mode=mode,
            limit=limit,
        )
    except StoreError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


if os.environ.get("SERVE_FRONTEND") == "true":
    frontend_dist = Path(
        os.environ.get(
            "FRONTEND_DIST_DIR",
            Path(__file__).resolve().parents[2] / "frontend" / "dist",
        )
    )
    if not frontend_dist.is_dir():
        raise RuntimeError(f"Frontend build directory does not exist: {frontend_dist}")
    app.mount("/", StaticFiles(directory=frontend_dist, html=True), name="frontend")
