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

export function canRequestAllRedRecovery(junction) {
  return (
    junction?.mode === 'DEGRADED' &&
    !junction.pending_command_id &&
    !junction.transition_due_at &&
    !canRecoverFromDegraded(junction)
  )
}

export function canRequestManualGreen(junction) {
  return (
    Boolean(junction) &&
    ['AUTOMATIC', 'MANUAL'].includes(junction.mode) &&
    !junction.pending_command_id &&
    !junction.transition_due_at
  )
}

export function canReturnToAutomatic(junction) {
  if (
    !junction ||
    junction.mode === 'EMERGENCY' ||
    junction.pending_command_id ||
    junction.transition_due_at
  ) {
    return false
  }
  return (
    ['AUTOMATIC', 'MANUAL'].includes(junction.mode) ||
    (junction.mode === 'DEGRADED' && canRecoverFromDegraded(junction))
  )
}
