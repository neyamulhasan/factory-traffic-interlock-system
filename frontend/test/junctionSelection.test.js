import assert from 'node:assert/strict'
import { test } from 'node:test'
import { resolveInitialJunctionId } from '../src/junctionSelection.js'

test('selects the first configured junction when none is selected', () => {
  assert.equal(
    resolveInitialJunctionId('', [{ junction_id: 'junction-b' }]),
    'junction-b',
  )
})

test('preserves the currently selected junction', () => {
  assert.equal(
    resolveInitialJunctionId('junction-c', [{ junction_id: 'junction-b' }]),
    'junction-c',
  )
})
