import { useCallback, useEffect, useRef, useState } from 'react'
import './App.css'
import { resolveInitialJunctionId } from './junctionSelection.js'
import {
  canRecoverFromDegraded,
  canRequestAllRedRecovery,
  canRequestManualGreen,
  canReturnToAutomatic,
} from './recoveryEligibility.js'

const API_BASE = import.meta.env.VITE_API_BASE ?? (
  import.meta.env.DEV ? 'http://127.0.0.1:8000' : ''
)
const API_DOCS_URL = `${API_BASE}/docs`
const SHOW_DEMO_NOTICE = import.meta.env.PROD
  || new URLSearchParams(window.location.search).has('show-demo-notice')
const DIRECTIONS = ['NORTH', 'EAST', 'SOUTH', 'WEST']
const VEHICLE_TYPES = ['EMERGENCY', 'TRUCK', 'FORKLIFT', 'EMPLOYEE_VEHICLE']
const MODES = ['AUTOMATIC', 'MANUAL', 'EMERGENCY', 'DEGRADED']
const STORAGE_KEY = 'traffic-interlock-sequences'

async function request(path, options) {
  const headers = options?.body ? { 'Content-Type': 'application/json' } : {}
  const response = await fetch(`${API_BASE}${path}`, {
    ...options,
    headers: { ...headers, ...options?.headers },
  })
  const body = await response.json().catch(() => null)
  if (!response.ok) {
    const message = body?.detail || `Request failed (${response.status})`
    throw new Error(typeof message === 'string' ? message : JSON.stringify(message))
  }
  return body
}

function readSequences() {
  try {
    return JSON.parse(localStorage.getItem(STORAGE_KEY) || '{}')
  } catch {
    return {}
  }
}

function signalClass(color, state) {
  return `signal signal-${(color || 'RED').toLowerCase()} signal-${state}`
}

function SignalRow({ label, desired, actual, actualConfirmed }) {
  return (
    <div className="signal-row">
      <span>{label}</span>
      <span className={signalClass(desired, 'desired')} title={`Desired ${desired || 'RED'}`} />
      <span className={signalClass(actual, 'actual')} title={`Actual ${actual || 'RED'}`} />
      <small>
        {!actualConfirmed ? 'Unconfirmed' : actual === desired ? 'Synced' : 'Awaiting ACK'}
      </small>
    </div>
  )
}

function App() {
  const [junctions, setJunctions] = useState([])
  const [junctionId, setJunctionId] = useState('')
  const [junction, setJunction] = useState(null)
  const [history, setHistory] = useState([])
  const [historyType, setHistoryType] = useState('')
  const [historyDirection, setHistoryDirection] = useState('')
  const [historyMode, setHistoryMode] = useState('')
  const [vehicleId, setVehicleId] = useState('truck-01')
  const [vehicleType, setVehicleType] = useState('TRUCK')
  const [direction, setDirection] = useState('NORTH')
  const [newJunctionName, setNewJunctionName] = useState('')
  const [newJunctionId, setNewJunctionId] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')
  const sequences = useRef(readSequences())
  const refreshRequest = useRef(0)

  const refresh = useCallback(async () => {
    const requestId = ++refreshRequest.current
    try {
      const filters = new URLSearchParams({ limit: '100' })
      if (historyType) filters.set('event_type', historyType)
      if (historyDirection) filters.set('direction', historyDirection)
      if (historyMode) filters.set('mode', historyMode)
      const junctionList = await request('/api/junctions')
      const selectedId = resolveInitialJunctionId(junctionId, junctionList)
      if (!selectedId) {
        if (requestId !== refreshRequest.current) return
        setJunctions(junctionList)
        setJunction(null)
        setHistory([])
        setError('')
        return
      }
      const [selected, events] = await Promise.all([
        request(`/api/junctions/${encodeURIComponent(selectedId)}`),
        request(`/api/junctions/${encodeURIComponent(selectedId)}/history?${filters}`),
      ])
      if (requestId !== refreshRequest.current) return
      setJunctions(junctionList)
      setJunctionId(selectedId)
      setJunction(selected)
      setHistory(events)
      setError('')
    } catch (requestError) {
      if (requestId !== refreshRequest.current) return
      setError(`Backend unavailable or request rejected: ${requestError.message}`)
    }
  }, [junctionId, historyDirection, historyMode, historyType])

  useEffect(() => {
    const initialRefresh = window.setTimeout(refresh, 0)
    const timer = window.setInterval(refresh, 1500)
    return () => {
      window.clearTimeout(initialRefresh)
      window.clearInterval(timer)
    }
  }, [refresh])

  function nextSequence(id) {
    const next = Number(sequences.current[id] || 0) + 1
    sequences.current[id] = next
    localStorage.setItem(STORAGE_KEY, JSON.stringify(sequences.current))
    return next
  }

  async function submit(action, successMessage) {
    setBusy(true)
    setError('')
    setNotice('')
    try {
      await action()
      setNotice(successMessage)
      await refresh()
    } catch (requestError) {
      setError(requestError.message)
    } finally {
      setBusy(false)
    }
  }

  async function submitTelemetry(
    type,
    successMessage,
    kind = vehicleType,
    id = vehicleId,
    approach = direction,
  ) {
    setBusy(true)
    setError('')
    setNotice('')
    try {
      const result = await sendTelemetry(type, kind, id, approach)
      if (result?.disposition && result.disposition !== 'ACCEPTED') {
        setError(`Event audited as ${result.disposition}: queue unchanged.`)
      } else {
        setNotice(successMessage)
      }
      await refresh()
      return result
    } catch (requestError) {
      setError(requestError.message)
      return null
    } finally {
      setBusy(false)
    }
  }

  async function triggerEmergency() {
    const emergencyId = `emergency-${crypto.randomUUID().slice(0, 6)}`
    const result = await submitTelemetry(
      'VEHICLE_ARRIVED',
      `Emergency arrival submitted (${emergencyId}).`,
      'EMERGENCY',
      emergencyId,
      direction,
    )
    if (result?.disposition === 'ACCEPTED') {
      setVehicleId(emergencyId)
      setVehicleType('EMERGENCY')
    }
  }

  function sendTelemetry(type, kind = vehicleType, id = vehicleId, approach = direction) {
    const sequenceNo = nextSequence(id)
    return request('/api/telemetry/events', {
      method: 'POST',
      body: JSON.stringify({
        event_id: crypto.randomUUID(),
        junction_id: junctionId,
        vehicle_id: id,
        vehicle_type: kind,
        event_type: type,
        direction: approach,
        sequence_no: sequenceNo,
        timestamp: new Date().toISOString(),
      }),
    })
  }

  function sendCommand(commandType, approach) {
    return request(`/api/junctions/${encodeURIComponent(junctionId)}/commands`, {
      method: 'POST',
      body: JSON.stringify({ command_type: commandType, direction: approach }),
    })
  }

  function controllerResponse(response) {
    if (!junction?.pending_command_id) {
      throw new Error('There is no pending controller command.')
    }
    return request('/api/controller/ack', {
      method: 'POST',
      body: JSON.stringify({
        junction_id: junctionId,
        command_id: junction.pending_command_id,
        response,
        ...(response === 'DELAYED_ACK' ? { delay_ms: 1500 } : {}),
      }),
    })
  }

  async function runStressTest() {
    const actions = [
      () => sendTelemetry('VEHICLE_ARRIVED', 'TRUCK', `stress-truck-${crypto.randomUUID()}`, 'EAST'),
      () => sendTelemetry('VEHICLE_ARRIVED', 'FORKLIFT', `stress-forklift-${crypto.randomUUID()}`, 'NORTH'),
      () => sendTelemetry('VEHICLE_ARRIVED', 'EMPLOYEE_VEHICLE', `stress-employee-${crypto.randomUUID()}`, 'SOUTH'),
      () => sendTelemetry('VEHICLE_ARRIVED', 'EMERGENCY', `stress-emergency-${crypto.randomUUID()}`, 'WEST'),
      () => sendCommand('MANUAL_GREEN_REQUEST', 'NORTH'),
    ]
    setBusy(true)
    setError('')
    setNotice('')
    const outcomes = await Promise.allSettled(actions.map((action) => action()))
    const rejected = outcomes.filter((outcome) => outcome.status === 'rejected').length
    setNotice(`Concurrent stress test completed: ${outcomes.length - rejected} accepted, ${rejected} rejected.`)
    await refresh()
    if (rejected) {
      setError('Some actions were rejected by arbitration. The audit history shows each accepted event.')
    }
    setBusy(false)
  }

  function createJunction(event) {
    event.preventDefault()
    submit(async () => {
      const created = await request('/api/junctions', {
        method: 'POST',
        body: JSON.stringify({
          name: newJunctionName,
          ...(newJunctionId ? { junction_id: newJunctionId } : {}),
        }),
      })
      setJunctionId(created.junction_id)
      setNewJunctionName('')
      setNewJunctionId('')
    }, 'Junction created.')
  }

  const queues = junction?.queues || {}
  const degradedRecoveryAvailable = canRecoverFromDegraded(junction)
  const allRedRecoveryAvailable = canRequestAllRedRecovery(junction)

  return (
    <main className="app-shell">
      <header className="topbar">
        <div>
          <p className="eyebrow">CSI SMART TECH · INDUSTRIAL IOT</p>
          <h1>Factory Traffic Interlock</h1>
        </div>
        <div className="topbar-actions">
          <a className="api-docs-link" href={API_DOCS_URL} target="_blank" rel="noreferrer">
            API Docs
            <span className="api-docs-arrow" aria-hidden="true">↗</span>
          </a>
          <div className="connection-state">
            <span className={`connection-dot ${error ? 'offline' : ''}`} />
            {error ? 'Connection issue' : 'Live · 1.5s polling'}
          </div>
        </div>
      </header>

      {SHOW_DEMO_NOTICE && (
        <aside className="demo-notice" role="note">
          <strong>Demo hosting notice:</strong> This Render Free service sleeps after 15 minutes
          without traffic. SQLite changes are temporary and may be lost when it spins down or restarts.
        </aside>
      )}

      <section className="toolbar">
        <label>
          Active junction
          <select value={junctionId} onChange={(event) => setJunctionId(event.target.value)}>
            {junctions.map((item) => (
              <option key={item.junction_id} value={item.junction_id}>
                {item.name} · {item.junction_id}
              </option>
            ))}
            {!junctions.some((item) => item.junction_id === junctionId) && (
              <option value={junctionId}>{junctionId}</option>
            )}
          </select>
        </label>
        <div className="toolbar-status">
          <span className={`mode-pill mode-${(junction?.mode || 'AUTOMATIC').toLowerCase()}`}>
            {junction?.mode || 'CONNECTING'}
          </span>
          <span className="controller-label">
            Controller <strong>{junction?.controller_status || '—'}</strong>
          </span>
        </div>
      </section>

      {error && <div className="banner banner-error" role="alert">{error}</div>}
      {notice && <div className="banner banner-notice" role="status">{notice}</div>}

      <div className="dashboard-grid">
        <section className="panel intersection-panel">
          <div className="panel-heading">
            <div>
              <p className="eyebrow">SIGNAL OVERVIEW</p>
              <h2>{junction?.name || 'Loading junction…'}</h2>
            </div>
            <span className={`stage-tag ${junction?.pending_command_id ? 'stage-pending' : ''}`}>
              {junction?.pending_command_id
                ? `WAITING FOR ACK · ${junction.transition_stage}`
                : junction?.transition_due_at
                  ? `CLEARANCE · ${junction.transition_stage}`
                  : junction?.transition_stage || '—'}
            </span>
          </div>

          <div className="intersection">
            <div className="road road-horizontal" />
            <div className="road road-vertical" />
            <div className="road-label road-label-north">NORTH</div>
            <div className="road-label road-label-east">EAST</div>
            <div className="road-label road-label-south">SOUTH</div>
            <div className="road-label road-label-west">WEST</div>
            <div className="junction-center">
              <span>DESIRED</span>
              <span>ACTUAL</span>
            </div>
            {DIRECTIONS.map((approach) => (
              <div key={approach} className={`approach-card approach-${approach.toLowerCase()}`}>
                <SignalRow
                  label={approach}
                  desired={junction?.desired_signals?.[approach]}
                  actual={junction?.actual_signals?.[approach]}
                  actualConfirmed={junction?.actual_signals_confirmed === true}
                />
              </div>
            ))}
          </div>

          <div className="signal-legend">
            <span><i className="signal signal-green" /> Green</span>
            <span><i className="signal signal-yellow" /> Yellow</span>
            <span><i className="signal signal-red" /> Red</span>
            <span className="legend-state"><i className="legend-dot desired-dot" /> Desired</span>
            <span className="legend-state"><i className="legend-dot actual-dot" /> Actual</span>
          </div>
        </section>

        <section className="panel queue-panel">
          <div className="panel-heading">
            <div>
              <p className="eyebrow">LIVE TELEMETRY</p>
              <h2>Approach queues</h2>
            </div>
          </div>
          <div className="queue-grid">
            {DIRECTIONS.map((approach) => {
              const approachQueues = queues[approach] || {}
              const total = Object.values(approachQueues).reduce((sum, count) => sum + count, 0)
              return (
                <article className="queue-card" key={approach}>
                  <div className="queue-title"><span>{approach}</span><strong>{total}</strong></div>
                  {VEHICLE_TYPES.map((type) => (
                    <div className="queue-line" key={type}>
                      <span className={`vehicle-dot vehicle-${type.toLowerCase()}`} />
                      <span>{type.replace('_', ' ')}</span>
                      <b>{approachQueues[type] || 0}</b>
                    </div>
                  ))}
                </article>
              )
            })}
          </div>
          <div className="priority-note">
            <span>Priority order</span>
            <strong>Emergency → Truck → Forklift → Employee</strong>
          </div>
        </section>

        <section className="panel controls-panel">
          <div className="panel-heading">
            <div>
              <p className="eyebrow">OPERATOR ACTIONS</p>
              <h2>Traffic simulation</h2>
            </div>
          </div>
          <div className="form-grid">
            <label>Vehicle ID<input value={vehicleId} onChange={(event) => setVehicleId(event.target.value)} /></label>
            <label>Vehicle type
              <select value={vehicleType} onChange={(event) => setVehicleType(event.target.value)}>
                {VEHICLE_TYPES.map((type) => <option key={type}>{type}</option>)}
              </select>
            </label>
            <label>Direction
              <select value={direction} onChange={(event) => setDirection(event.target.value)}>
                {DIRECTIONS.map((approach) => <option key={approach}>{approach}</option>)}
              </select>
            </label>
          </div>
          <div className="button-row">
            <button disabled={busy} onClick={() => submitTelemetry('VEHICLE_ARRIVED', 'Arrival event submitted.')}>
              Vehicle arrived
            </button>
            <button className="button-secondary" disabled={busy} onClick={() => submitTelemetry('VEHICLE_CLEARED', 'Clear event submitted.')}>
              Vehicle cleared
            </button>
          </div>
          <div className="button-row">
            <button className="button-danger" disabled={busy} onClick={triggerEmergency}>
              Trigger emergency
            </button>
            <button className="button-stress" disabled={busy} onClick={runStressTest}>
              Concurrent stress test
            </button>
          </div>

          <div className="control-divider" />
          <p className="control-caption">MANUAL OVERRIDE · Automatically expires after 5 minutes</p>
          <div className="button-row button-wrap">
            {DIRECTIONS.map((approach) => (
              <button
                className="button-secondary"
                key={approach}
                disabled={busy || !canRequestManualGreen(junction)}
                onClick={() => submit(
                  () => sendCommand('MANUAL_GREEN_REQUEST', approach),
                  `Manual ${approach} request submitted.`,
                )}
              >
                {approach} green
              </button>
            ))}
            <button
              className="button-secondary"
              disabled={busy || !canReturnToAutomatic(junction)}
              onClick={() => submit(
                () => sendCommand('RETURN_TO_AUTOMATIC'),
                'Returning to automatic scheduling.',
              )}
            >
              Return to auto
            </button>
          </div>
          {allRedRecoveryAvailable && (
            <>
              <p className="control-caption" role="status">
                Controller state is unconfirmed. Request an all-red command and acknowledge it
                before returning to automatic mode.
              </p>
              <div className="button-row">
                <button
                  className="button-danger"
                  disabled={busy}
                  onClick={() => submit(
                    () => request(
                      `/api/junctions/${encodeURIComponent(junctionId)}/recovery`,
                      { method: 'POST' },
                    ),
                    'All-red recovery command submitted. Acknowledge it before returning to automatic mode.',
                  )}
                >
                  Request all-red recovery
                </button>
              </div>
            </>
          )}
          {junction?.mode === 'DEGRADED' &&
            !degradedRecoveryAvailable &&
            !allRedRecoveryAvailable && (
            <p className="control-caption" role="status">
              Acknowledge the pending all-red command and wait for any active clearance timer before recovery.
            </p>
          )}

          <div className="control-divider" />
          <div className="controller-heading">
            <p className="control-caption">CONTROLLER RESPONSE SIMULATOR</p>
            <span>{junction?.pending_command_id ? 'Command pending' : 'No pending command'}</span>
          </div>
          <div className="button-row">
            {['ACK', 'NACK', 'OFFLINE', 'DELAYED_ACK'].map((response) => (
              <button
                className={response === 'ACK' ? 'button-secondary' : 'button-tertiary'}
                key={response}
                disabled={busy || !junction?.pending_command_id}
                onClick={() => submit(() => controllerResponse(response), `${response} response recorded.`)}
              >
                {response.replace('_', ' ')}
              </button>
            ))}
          </div>
        </section>

        <section className="panel junction-panel">
          <div className="panel-heading">
            <div>
              <p className="eyebrow">JUNCTION MANAGEMENT</p>
              <h2>Add a junction</h2>
            </div>
          </div>
          <form className="create-form" onSubmit={createJunction}>
            <label>Display name<input required value={newJunctionName} onChange={(event) => setNewJunctionName(event.target.value)} placeholder="Junction B" /></label>
            <label>Junction ID <span className="optional">(optional)</span><input value={newJunctionId} onChange={(event) => setNewJunctionId(event.target.value)} placeholder="junction-b" /></label>
            <button disabled={busy || !newJunctionName.trim()}>Create junction</button>
          </form>
          <div className="junction-count">{junctions.length} configured junction{junctions.length === 1 ? '' : 's'}</div>
        </section>

        <section className="panel history-panel">
          <div className="panel-heading history-heading">
            <div>
              <p className="eyebrow">IMMUTABLE EVENT LOG</p>
              <h2>Audit history</h2>
            </div>
            <span className="record-count">{history.length} records</span>
          </div>
          <div className="history-filters">
            <label>Event type
              <select value={historyType} onChange={(event) => setHistoryType(event.target.value)}>
                <option value="">All events</option>
                <option>VEHICLE_ARRIVED</option>
                <option>VEHICLE_CLEARED</option>
                <option>MANUAL_GREEN_REQUEST</option>
                <option>RETURN_TO_AUTOMATIC</option>
                <option>MANUAL_OVERRIDE_EXPIRED</option>
                <option>EMERGENCY_MODE_CLEARED</option>
                <option>EMERGENCY_PREEMPTION_BLOCKED</option>
                <option>CONTROLLER_COMMAND_ISSUED</option>
                <option>CONTROLLER_RESPONSE</option>
                <option>FAIL_SAFE_RECOVERY_REQUESTED</option>
                <option>FAIL_SAFE_RETRIES_EXHAUSTED</option>
                <option>TRANSITION_RECOVERY_REQUIRED</option>
              </select>
            </label>
            <label>Direction
              <select value={historyDirection} onChange={(event) => setHistoryDirection(event.target.value)}>
                <option value="">All directions</option>
                {DIRECTIONS.map((approach) => <option key={approach}>{approach}</option>)}
              </select>
            </label>
            <label>Mode
              <select value={historyMode} onChange={(event) => setHistoryMode(event.target.value)}>
                <option value="">All modes</option>
                {MODES.map((mode) => <option key={mode}>{mode}</option>)}
              </select>
            </label>
          </div>
          <div className="history-table-wrap">
            <table>
              <thead><tr><th>Time</th><th>Event</th><th>Vehicle</th><th>Direction</th><th>Mode</th><th>Status</th></tr></thead>
              <tbody>
                {history.map((event) => (
                  <tr key={event.event_id}>
                    <td>{new Date(event.occurred_at).toLocaleTimeString()}</td>
                    <td>{event.event_type}</td>
                    <td>{event.vehicle_id || '—'}</td>
                    <td>{event.direction || '—'}</td>
                    <td><span className={`table-mode mode-${(event.mode || '').toLowerCase()}`}>{event.mode}</span></td>
                    <td>{event.disposition}</td>
                  </tr>
                ))}
                {!history.length && <tr><td className="empty-row" colSpan="6">No events match these filters.</td></tr>}
              </tbody>
            </table>
          </div>
        </section>
      </div>
      <footer>Simulation only · No physical controller connected</footer>
    </main>
  )
}

export default App
