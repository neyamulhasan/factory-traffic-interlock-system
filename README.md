# Factory Floor Traffic & Bay Interlock System

An event-driven, locally simulated traffic interlock with a FastAPI backend and React operator
console. This is an assessment prototype, not a controller for real factory hardware.

## Local Development

Requirements: Python 3.11+ and Node.js 20.19+.

Backend, from the repository root:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r backend/requirements.txt
uvicorn backend.app.main:app --reload
```

In another terminal, start the operator console:

```bash
cd frontend
npm ci
npm run dev
```

The API and interactive OpenAPI docs are at `http://127.0.0.1:8000` and `/docs`.
The Vite console is at `http://localhost:5173`. SQLite data is stored in the ignored
`backend/data/traffic.sqlite3` file. Set `TRAFFIC_DB_PATH` to use a different database file.

Run backend tests:

```bash
.venv/bin/python -m pytest backend/tests -q
```

Validate the frontend:

```bash
cd frontend
npm run lint
npm run build
```

## Architecture & Concurrency Strategy

- `backend/app/domain.py` contains framework-independent safety rules, phase scoring, and
  transition planning.
- `backend/app/main.py` provides REST endpoints and an async maintenance loop. The loop
  advances persisted transition deadlines and checks controller-command timeouts without
  blocking request handlers.
- `backend/app/store.py` persists junctions, signal snapshots, queues, per-vehicle sequence
  state, controller commands, and append-only audit events in SQLite.
- `frontend/` contains the React/Vite operator console, which polls the API and sends intents
  rather than writing signal states.

Ingestion and transition updates use SQLite `BEGIN IMMEDIATE` transactions plus a process-local
re-entrant lock. This serializes this single-process prototype. Run with one Uvicorn worker;
multi-process deployment needs a database-backed coordination mechanism and additional testing.

## Scheduling & State Machine

For each phase, the deterministic scheduler computes:

`score = 10 × queued vehicle count + highest queued vehicle priority + 0.5 × min(max queue wait seconds, 600) + starvation bonus`

Vehicle priorities are EMERGENCY 100, TRUCK 40, FORKLIFT 20, and EMPLOYEE_VEHICLE 10. A phase
with a queue waiting at least 60 seconds receives a 200-point starvation bonus. Equal scores
choose NORTH/SOUTH. Queue wait begins when a queue changes from empty to non-empty.

Changing the active phase requires controller-confirmed steps: old green to yellow, wait 5
seconds, all-red, wait 2 seconds, then target green. Each step is persisted as a desired state
and only copied to actual state after ACK. A NACK, OFFLINE response, or 10-second command
timeout enters DEGRADED and issues an all-red fail-safe command; the operator must restore
controller communication and acknowledge the outstanding all-red command. Once the all-red
state is acknowledged and the controller reports ONLINE, an operator can use RETURN_TO_AUTOMATIC
to leave DEGRADED mode.

Manual overrides expire after five minutes. A new manual request while another command is
pending is rejected; RETURN_TO_AUTOMATIC is accepted only when a transition is settled.
EMERGENCY overrides a manual request and supersedes its pending command, but DEGRADED mode
blocks manual transitions until controller recovery. Automatic operation can resume only after
the all-red fail-safe state is acknowledged and the operator requests RETURN_TO_AUTOMATIC.

## Crash Recovery Protocol

SQLite stores current mode, desired and actual signals, transition stage/deadline, pending
controller command, queue counts, vehicle sequence numbers, and audit events. At startup, any
unfinished transition or unacknowledged command is considered uncertain: the junction is
marked DEGRADED, a new all-red desired command is issued, and a recovery event is appended.
Operation remains degraded until the controller acknowledges the fail-safe command. The
simulator cannot independently verify physical hardware state.

## Assumptions / Questions / Requirement Issues

- Telemetry requires `direction` so a vehicle can be assigned to a phase queue.
- Sequence numbers are monotonic per vehicle within each junction. Stale events are audited
  but not applied.
- A clear event only removes the same vehicle from the direction/type queue it arrived in.
  Clears without a matching arrival and repeated arrivals are audited without corrupting counts.
- Controller ACK/NACK/OFFLINE are simulated through the API; no real PLC adapter is connected.
- The process-local lock and SQLite setup are for a single process, not a multi-worker production
  deployment.

## Implementation Status & Next Steps

Implemented:

- Dynamic junction creation, REST telemetry ingestion, strict request validation, idempotency,
  sequence checks, directional queues, and filterable audit history.
- Persisted desired/actual signal states and ACK-driven yellow/all-red/green transitions.
- Emergency-over-manual arbitration, five-minute manual expiry, controller timeout/NACK/OFFLINE
  fail-safe handling, and startup recovery to DEGRADED/all-red.
- React console with polling, queues/signals, telemetry and operator controls, junction creation,
  controller simulator actions, filters, and concurrent stress test.
- Domain, persistence, transition, recovery, and API tests.

Remaining:

- Verify stress behavior in a real browser and expand multi-client/process concurrency testing.
- Add an importable Postman/API collection and deployment/live-demo setup.
- Replace the simulated controller adapter with a real integration only in a safe, authorized
  environment.

## AI / Tool Usage

AI assistance was used to scaffold and implement the domain, API, persistence, tests, and
operator console. The implementation and all assessment claims should be independently reviewed
and validated before submission.
