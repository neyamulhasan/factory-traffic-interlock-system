import assert from 'node:assert/strict'
import { test } from 'node:test'
import { canRecoverFromDegraded } from '../src/recoveryEligibility.js'

const recoverableJunction = {
  mode: 'DEGRADED',
  controller_status: 'ONLINE',
  actual_signals_confirmed: true,
  actual_signals: {
    NORTH: 'RED',
    EAST: 'RED',
    SOUTH: 'RED',
    WEST: 'RED',
  },
  pending_command_id: null,
  transition_due_at: null,
}

test('allows recovery only after confirmed all-red is online and idle', () => {
  assert.equal(canRecoverFromDegraded(recoverableJunction), true)
})

test('blocks recovery when the controller or signal state is not safe', () => {
  const unsafeStates = [
    { controller_status: 'OFFLINE' },
    { actual_signals_confirmed: false },
    { actual_signals: { NORTH: 'GREEN' } },
    { pending_command_id: 'pending-command' },
    { transition_due_at: '2026-12-06T10:00:05+00:00' },
  ]

  for (const changes of unsafeStates) {
    assert.equal(
      canRecoverFromDegraded({
        ...recoverableJunction,
        ...changes,
        actual_signals: {
          ...recoverableJunction.actual_signals,
          ...changes.actual_signals,
        },
      }),
      false,
    )
  }
})
