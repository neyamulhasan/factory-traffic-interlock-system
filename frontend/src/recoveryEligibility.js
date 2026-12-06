const DIRECTIONS = ['NORTH', 'EAST', 'SOUTH', 'WEST']

export function canRecoverFromDegraded(junction) {
  return (
    junction?.mode === 'DEGRADED' &&
    junction.controller_status === 'ONLINE' &&
    junction.actual_signals_confirmed === true &&
    !junction.pending_command_id &&
    !junction.transition_due_at &&
    DIRECTIONS.every((direction) => junction.actual_signals?.[direction] === 'RED')
  )
}
