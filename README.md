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
npm test
npm run lint
npm run build
```

## Free Hosted Demo

The repository includes a Render Blueprint and Dockerfile for deploying the API and
operator console together at one public URL:

1. Push the project to GitHub.
2. Sign in to Render, choose **New → Blueprint**, and select this repository.
3. Keep the `factory-traffic-interlock` service on the **Free** plan and deploy it.
4. Open the service URL to use the dashboard. The API health check is at `/health`, and
   interactive API documentation is at `/docs`.

To demonstrate a transition, select a direction and vehicle type, click **Vehicle arrived**,
then click **ACK** when a controller command appears. Allow the displayed clearance timer to
finish and acknowledge each following command; compare desired and actual signals in Signal
Overview.

The dashboard uses the API on the same origin when built for production. The interlock
controller is simulated; this deployment does not connect to factory hardware. Render's
free web service sleeps after 15 minutes without requests, and its temporary filesystem
means SQLite data resets after a sleep, restart, or redeploy. This is suitable for an
assessment demo, not durable production storage. Allow about a minute for the first
request after the service has slept. A pending controller command times out after 10 seconds,
so acknowledge it promptly during the demo.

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

Telemetry ingestion, transition advancement, controller responses, and operator mode changes use
SQLite `BEGIN IMMEDIATE` transactions plus a process-local re-entrant lock. The transaction
rechecks mode and pending-command arbitration alongside each operator write. This serializes
state changes for this single-process prototype. Run with one Uvicorn worker; multi-process
deployment needs a database-backed coordination mechanism and additional testing.

## Scheduling & State Machine

For each phase, the deterministic scheduler computes:

`score = 10 × queued vehicle count + highest queued vehicle priority + 0.5 × min(max queue wait seconds, 600) + starvation bonus`

Vehicle priorities are EMERGENCY 100, TRUCK 40, FORKLIFT 20, and EMPLOYEE_VEHICLE 10. A phase
with a queue waiting at least 60 seconds receives a 200-point starvation bonus. Equal scores
choose NORTH/SOUTH. Queue wait begins when a queue changes from empty to non-empty.

Changing the active phase requires controller-confirmed steps: old green to yellow, wait 5
seconds, all-red, wait 2 seconds, then target green. Each clearance timer starts after the
controller ACKs that stage. Requests received during an active YELLOW or ALL_RED timer are
queued without changing its deadline or issuing another command. The queued target is applied
after the ALL_RED timer; EMERGENCY takes priority over MANUAL, which takes priority over
AUTOMATIC. A new request at the same priority replaces the previous queued target. Actual signals
are copied from a command only after ACK.

A NACK, OFFLINE response, or 10-second command timeout enters DEGRADED and issues an all-red
fail-safe command. If that command fails, it is retried up to three times after the initial
attempt. When retries are exhausted, the junction remains DEGRADED, stops issuing retries, and
records one exhaustion event. Its actual signal values are marked unconfirmed after a timeout,
NACK, OFFLINE response, or interrupted startup transition. After the controller acknowledges the
all-red fail-safe command and reports ONLINE, an operator can use RETURN_TO_AUTOMATIC to leave
DEGRADED mode. If retries are exhausted with no pending command, the operator can explicitly
request a new all-red recovery command. This keeps the junction DEGRADED and its actual signals
unconfirmed until ACK; after that ACK confirms all-red and ONLINE, the operator can return to
automatic mode. The recovery request is recorded in the audit history.

Manual overrides expire five minutes after the request. The console disables manual direction
and return-to-automatic controls while a command or clearance timer is active. The API rejects
manual requests while a command is pending and queues requests received during an active
clearance timer. An emergency arrival supersedes a pending command, or replaces a lower-priority
queued target during clearance. DEGRADED mode blocks manual transitions until controller
recovery. RETURN_TO_AUTOMATIC is arbitrated with the junction state inside the store transaction;
if it has a target during clearance, it is queued under the same priority rules.

## Crash Recovery Protocol

SQLite stores current mode, desired and actual signals, signal-confirmation status, transition
stage/deadline, queued target and mode, pending controller command, fail-safe retry count, queue
counts, vehicle sequence numbers, and audit events. At startup, any unfinished transition or
unacknowledged command is considered uncertain: actual signals are marked unconfirmed, the
junction is marked DEGRADED, an all-red desired command is issued or retried subject to the
persisted retry limit, and a recovery event is appended. If retries are already exhausted, the
junction remains DEGRADED without a pending command. The stored actual signal values remain the
last reported values until an ACK confirms the new command; they must not be treated as verified
hardware state. Operation remains degraded until the controller acknowledges the fail-safe
command. Fail-safe retry counts survive restarts. The simulator cannot independently verify
physical hardware state.

## Assumptions / Questions / Requirement Issues

- Telemetry requires both `junction_id` and `direction`; clients cannot rely on an implicit
  junction default.
- Sequence numbers are monotonic per vehicle within each junction. Stale events are audited
  but not applied.
- A clear event only removes the same vehicle from the direction/type queue it arrived in.
  Clears without a matching arrival and repeated arrivals are audited without corrupting counts.
- Controller ACK/NACK/OFFLINE are simulated through the API; no real PLC adapter is connected.
- The process-local lock and SQLite setup are for a single process, not a multi-worker production
  deployment.

## Implementation Status & Next Steps

Implemented (~5.5 hours of active engineering across a ~3.5-hour power-outage gap):

- Dynamic junction creation, REST telemetry ingestion, strict request validation, idempotency,
  sequence checks, directional queues, and filterable audit history.
- Persisted desired/actual signal states and ACK-driven yellow/all-red/green transitions.
- Emergency-over-manual arbitration, five-minute manual expiry, controller timeout/NACK/OFFLINE
  fail-safe handling, startup recovery to DEGRADED/all-red, and an explicit all-red recovery
  command after retry exhaustion.
- React console with polling, queues/signals, telemetry and operator controls, junction creation,
  controller simulator actions, filters, signal-confirmation display, and concurrent stress test.
- Domain, persistence, transition, recovery, and API tests.

Partially implemented / trade-offs:

- Controller simulation is handled via `POST /api/controller/ack` and SQLite command state rather
  than a standalone PLC adapter module.
- Interactive OpenAPI/Swagger documentation is served at `/docs` (no separate static Postman JSON).

Remaining:

- Add repeatable browser E2E coverage and expand multi-client/process concurrency testing.
- Add an importable Postman/API collection.
- Replace the simulated controller adapter with a real integration only in a safe, authorized
  environment.

## AI / Tool Usage

AI coding assistants (OpenAI Codex and Google Antigravity / Gemini) were used to help scaffold,
implement, review, and verify the domain rules, FastAPI endpoints, SQLite persistence, automated
tests, and React operator console.
