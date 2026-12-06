import pytest

from backend.app.domain import (
    Direction,
    Phase,
    SignalColor,
    TransitionStage,
    VehicleType,
    assert_no_conflicting_greens,
    assert_valid_signal_state,
    score_phases,
    signals_for,
    transition_steps,
)


def test_generated_green_phases_never_conflict() -> None:
    for phase in Phase:
        signals = signals_for(phase, SignalColor.GREEN)
        assert_no_conflicting_greens(signals)


def test_signal_state_requires_every_direction() -> None:
    signals = signals_for(None, SignalColor.RED)
    del signals[Direction.NORTH]

    with pytest.raises(ValueError, match="every direction"):
        assert_valid_signal_state(signals)


def test_signal_state_rejects_conflicting_green_phases() -> None:
    signals = signals_for(Phase.NORTH_SOUTH, SignalColor.GREEN)
    signals[Direction.EAST] = SignalColor.GREEN

    with pytest.raises(ValueError, match="cannot be green simultaneously"):
        assert_valid_signal_state(signals)


def test_phase_change_requires_yellow_and_all_red_clearance() -> None:
    steps = transition_steps(Phase.NORTH_SOUTH, Phase.EAST_WEST)

    assert [(step.stage, step.duration_seconds) for step in steps] == [
        (TransitionStage.YELLOW, 5),
        (TransitionStage.ALL_RED, 2),
        (TransitionStage.GREEN, 0),
    ]


def test_scheduler_prioritizes_emergency_demand() -> None:
    queues = {
        direction: {vehicle_type: 0 for vehicle_type in VehicleType}
        for direction in Direction
    }
    queues[Direction.NORTH][VehicleType.EMERGENCY] = 1
    queues[Direction.EAST][VehicleType.TRUCK] = 2

    scores = score_phases(queues, {Phase.NORTH_SOUTH: 0, Phase.EAST_WEST: 0})

    assert scores[Phase.NORTH_SOUTH] > scores[Phase.EAST_WEST]


def test_starvation_protection_can_raise_waiting_phase_priority() -> None:
    queues = {
        direction: {vehicle_type: 0 for vehicle_type in VehicleType}
        for direction in Direction
    }
    queues[Direction.NORTH][VehicleType.EMPLOYEE_VEHICLE] = 1
    queues[Direction.EAST][VehicleType.TRUCK] = 2

    scores = score_phases(
        queues,
        {Phase.NORTH_SOUTH: 60, Phase.EAST_WEST: 0},
    )

    assert scores[Phase.NORTH_SOUTH] > scores[Phase.EAST_WEST]
