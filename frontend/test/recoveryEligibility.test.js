import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  canRecoverFromDegraded,
  canRequestAllRedRecovery,
  canRequestManualGreen,
  canReturnToAutomatic,
} from '../src/recoveryEligibility.js'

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

test('allows an explicit all-red recovery request only when degraded and idle', () => {
  const exhausted = {
    ...recoverableJunction,
    controller_status: 'NACK',
    actual_signals_confirmed: false,
    fail_safe_retry_count: 3,
  }
  assert.equal(canRequestAllRedRecovery(exhausted), true)
  assert.equal(
    canRequestAllRedRecovery({
      ...exhausted,
      pending_command_id: 'pending-command',
    }),
    false,
  )
  assert.equal(
    canRequestAllRedRecovery({
      ...exhausted,
      transition_due_at: '2026-12-06T10:00:05+00:00',
    }),
    false,
  )
  assert.equal(canRequestAllRedRecovery({ ...exhausted, mode: 'AUTOMATIC' }), false)
  assert.equal(canRequestAllRedRecovery(recoverableJunction), false)
})

test('blocks manual and automatic controls while a transition is active', () => {
  const automatic = { ...recoverableJunction, mode: 'AUTOMATIC' }
  assert.equal(canRequestManualGreen(automatic), true)
  assert.equal(canReturnToAutomatic(automatic), true)
  assert.equal(
    canRequestManualGreen({ ...automatic, pending_command_id: 'pending-command' }),
    false,
  )
  assert.equal(
    canRequestManualGreen({
      ...automatic,
      transition_due_at: '2026-12-06T10:00:05+00:00',
    }),
    false,
  )
  assert.equal(
    canReturnToAutomatic({ ...automatic, pending_command_id: 'pending-command' }),
    false,
  )
  assert.equal(
    canReturnToAutomatic({
      ...automatic,
      transition_due_at: '2026-12-06T10:00:05+00:00',
    }),
    false,
  )
  assert.equal(canRequestManualGreen({ ...automatic, mode: 'EMERGENCY' }), false)
  assert.equal(canRequestManualGreen(recoverableJunction), false)
  assert.equal(canReturnToAutomatic(recoverableJunction), true)
})
