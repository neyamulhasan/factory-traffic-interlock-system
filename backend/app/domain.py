"""Framework-independent domain rules for the traffic interlock."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Mapping


class Direction(StrEnum):
    NORTH = "NORTH"
    SOUTH = "SOUTH"
    EAST = "EAST"
    WEST = "WEST"


class Phase(StrEnum):
    NORTH_SOUTH = "NORTH_SOUTH"
    EAST_WEST = "EAST_WEST"


class SignalColor(StrEnum):
    RED = "RED"
    YELLOW = "YELLOW"
    GREEN = "GREEN"


class VehicleType(StrEnum):
    EMERGENCY = "EMERGENCY"
    TRUCK = "TRUCK"
    FORKLIFT = "FORKLIFT"
    EMPLOYEE_VEHICLE = "EMPLOYEE_VEHICLE"


class TelemetryType(StrEnum):
    VEHICLE_ARRIVED = "VEHICLE_ARRIVED"
    VEHICLE_CLEARED = "VEHICLE_CLEARED"


class OperatingMode(StrEnum):
    AUTOMATIC = "AUTOMATIC"
    MANUAL = "MANUAL"
    EMERGENCY = "EMERGENCY"
    DEGRADED = "DEGRADED"


class TransitionStage(StrEnum):
    YELLOW = "YELLOW"
    ALL_RED = "ALL_RED"
    GREEN = "GREEN"


VEHICLE_PRIORITY: Mapping[VehicleType, int] = {
    VehicleType.EMERGENCY: 100,
    VehicleType.TRUCK: 40,
    VehicleType.FORKLIFT: 20,
    VehicleType.EMPLOYEE_VEHICLE: 10,
}

PHASE_DIRECTIONS: Mapping[Phase, tuple[Direction, Direction]] = {
    Phase.NORTH_SOUTH: (Direction.NORTH, Direction.SOUTH),
    Phase.EAST_WEST: (Direction.EAST, Direction.WEST),
}


@dataclass(frozen=True)
class TransitionStep:
    stage: TransitionStage
    phase: Phase | None
    duration_seconds: int


def phase_for_direction(direction: Direction) -> Phase:
    if direction in PHASE_DIRECTIONS[Phase.NORTH_SOUTH]:
        return Phase.NORTH_SOUTH
    return Phase.EAST_WEST


def assert_no_conflicting_greens(signals: Mapping[Direction, SignalColor]) -> None:
    north_south_green = any(
        signals.get(direction) == SignalColor.GREEN
        for direction in PHASE_DIRECTIONS[Phase.NORTH_SOUTH]
    )
    east_west_green = any(
        signals.get(direction) == SignalColor.GREEN
        for direction in PHASE_DIRECTIONS[Phase.EAST_WEST]
    )
    if north_south_green and east_west_green:
        raise ValueError("NORTH/SOUTH and EAST/WEST cannot be green simultaneously")


def assert_valid_signal_state(signals: Mapping[Direction, SignalColor]) -> None:
    if set(signals) != set(Direction) or any(
        not isinstance(direction, Direction) for direction in signals
    ):
        raise ValueError("A signal state must define every direction exactly once")
    if any(not isinstance(color, SignalColor) for color in signals.values()):
        raise ValueError("A signal state must use valid signal colors")
    assert_no_conflicting_greens(signals)


def signals_for(
    phase: Phase | None,
    color: SignalColor,
) -> dict[Direction, SignalColor]:
    signals = {direction: SignalColor.RED for direction in Direction}
    if phase is not None and color != SignalColor.RED:
        for direction in PHASE_DIRECTIONS[phase]:
            signals[direction] = color
    assert_valid_signal_state(signals)
    return signals


def transition_steps(current: Phase | None, target: Phase) -> tuple[TransitionStep, ...]:
    """Return the only permitted path to a new green phase."""
    steps: list[TransitionStep] = []
    if current is not None and current != target:
        steps.append(TransitionStep(TransitionStage.YELLOW, current, 5))
    steps.append(TransitionStep(TransitionStage.ALL_RED, None, 2))
    steps.append(TransitionStep(TransitionStage.GREEN, target, 0))
    return tuple(steps)


def score_phases(
    queue_counts: Mapping[Direction, Mapping[VehicleType, int]],
    wait_seconds: Mapping[Phase, float],
) -> dict[Phase, float]:
    """Score demand with queue size, vehicle priority, wait, and starvation protection."""
    scores: dict[Phase, float] = {}
    for phase, directions in PHASE_DIRECTIONS.items():
        counts = [
            max(0, queue_counts.get(direction, {}).get(vehicle_type, 0))
            for direction in directions
            for vehicle_type in VehicleType
        ]
        queue_size = sum(counts)
        highest_priority = max(
            (
                VEHICLE_PRIORITY[vehicle_type]
                for direction in directions
                for vehicle_type in VehicleType
                if queue_counts.get(direction, {}).get(vehicle_type, 0) > 0
            ),
            default=0,
        )
        wait = max(0.0, wait_seconds.get(phase, 0.0))
        starvation_bonus = 200.0 if wait >= 60.0 else 0.0
        scores[phase] = (
            10.0 * queue_size
            + highest_priority
            + 0.5 * min(wait, 600.0)
            + starvation_bonus
        )
    return scores


def select_phase(
    queue_counts: Mapping[Direction, Mapping[VehicleType, int]],
    wait_seconds: Mapping[Phase, float],
) -> Phase:
    scores = score_phases(queue_counts, wait_seconds)
    if scores[Phase.NORTH_SOUTH] == scores[Phase.EAST_WEST]:
        # Stable tie-break prevents scheduling decisions from depending on map order.
        return Phase.NORTH_SOUTH
    return max(scores, key=scores.__getitem__)
