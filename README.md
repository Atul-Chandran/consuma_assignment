# Sync API vs Async API (Callback), under request storms

A Python/FastAPI backend exposing the same "work" two ways:

- **`POST /sync`** — do the work, return the result inline.
- **`POST /async`** — accept the work, return immediately with a
  `request_id`, process it in the background, then `POST` the result to
  a caller-supplied `callback_url`.

Plus a load generator that hammers both endpoints and reports latency
percentiles (sync) and time-to-callback stats (async).

## Running locally

```bash
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt

uvicorn app.main:app --reload
# Server starts on http://localhost:8000
```

Try it manually:

```bash
# Sync
curl -X POST localhost:8000/sync -H 'content-type: application/json' \
  -d '{"text": "hello world, this is a test"}'

# Async (callback_url must be reachable from the server)
curl -X POST localhost:8000/async -H 'content-type: application/json' \
  -d '{"text": "hello world", "callback_url": "http://localhost:9000"}'

# Check status of any request
curl localhost:8000/requests/<request_id>

# List recent requests
curl 'localhost:8000/requests?mode=async&limit=10'

curl localhost:8000/healthz
```

## Running tests

```bash
pip install -r requirements.txt   # includes pytest
pytest
```

The suite (`tests/`) covers `do_work()` determinism, the SSRF guard
(`app/security.py`) against loopback/private/link-local/metadata addresses
and unresolvable hosts, and end-to-end API behavior via FastAPI's
`TestClient`: sync round-trip, real async callback delivery (spins up a
throwaway local HTTP receiver, same trick as the load generator), a
callback endpoint that's down (verifies `callback_failed` + attempt count),
the queue-full 429 path, and the SSRF-at-intake rejection. Each test run
gets its own throwaway SQLite file so tests don't touch `requests.db`.

Note: by default, callback URLs pointing at private/loopback addresses
are **rejected** (see "Security" below). For local testing against the
load generator's own local receiver, run the server with:

```bash
ALLOW_LOCAL_CALLBACKS=1 uvicorn app.main:app --reload
```

## Running the load generator

With the server running in one terminal:

```bash
# In a second terminal
ALLOW_LOCAL_CALLBACKS=1 uvicorn app.main:app  # if not already running with this flag

# In a third terminal
python load_generator.py --host http://localhost:8000 --requests 300 --concurrency 30
```

The load generator spins up its own tiny local HTTP server (default
port 9000) to catch async callbacks, so it can measure real
time-to-callback latency rather than just "requests accepted."

Output looks like:

```
=== Sync ===
  total: 300  success: 300  failure: 0
  latency p50: 42.1ms
  latency p95: 118.3ms
  latency p99: 201.7ms

=== Async ===
  accepted: 287  rejected (429/error): 13
  callbacks received: 287 / 287
  time-to-callback p50: 340.2ms
  time-to-callback p95: 890.5ms
  time-to-callback p99: 1420.1ms
```

## Key design decisions and tradeoffs

**Shared business logic.** `app/work.py` contains a single `do_work()`
function called by both the sync handler directly and the async worker
pool. Sync and async are purely two different *delivery mechanisms* for
the same result — there is exactly one place that defines what "the
work" actually is.

**Bounded queue + fixed worker pool, not "spawn a task per request."**
`/async` doesn't fire off an unbounded `asyncio.create_task()` per
request. Under a real request storm, that pattern is precisely how you
get an OOM crash — pending tasks, open sockets, and in-flight work all
pile up faster than they can drain. Instead there's a bounded
`asyncio.Queue` (default 500) drained by a fixed pool of 5 workers. When
the queue is full, `/async` returns **429 with `Retry-After`**
immediately. This is the actual backpressure mechanism the assignment
brief asks for under "scales under high volume without degrading or
crashing" — reject fast and cheap, rather than accept everything and
fall over slowly.

**Ordering is FIFO-enqueue, not FIFO-completion.** Requests are *picked
up* for processing in the order they arrive (a queue guarantees that).
With 5 concurrent workers and variable work duration, *completion*
order isn't strictly guaranteed — a short request enqueued after a long
one can finish first. I judged this an acceptable, honestly-documented
tradeoff: strict global ordering would mean a single worker (no
concurrency), which defeats the point of an async path under load.

**Callback delivery: bounded retries with backoff, not "retry
forever."** Each callback gets up to 3 attempts with exponential
backoff (1s, 2s, 4s). If all three fail, the request is marked
`callback_failed` in the database and queryable via
`GET /requests/{id}` — the caller can find out what happened rather
than the work silently vanishing. This also protects the server: a
permanently-down callback endpoint can't tie up a worker indefinitely.

**Security: SSRF guard on `callback_url`, checked twice.** Accepting an
arbitrary URL and having the server `POST` to it is a classic SSRF
vector — a malicious `callback_url` could point at internal
infrastructure (cloud metadata endpoints, internal admin panels, etc.)
and use this service as a proxy to reach it. `app/security.py` resolves
the hostname and rejects private/loopback/link-local/reserved IP ranges
(this also catches DNS-rebinding tricks, since it resolves rather than
just string-matching the hostname). The check runs in two places:

1. **At intake**, in the `/async` handler — reject with `400` before a
   DB row is written or a worker slot is spent, so an unsafe URL fails
   fast and cheap rather than quietly wasting queue capacity on work
   that can never be delivered. DNS resolution is blocking, so this runs
   via `asyncio.to_thread` — otherwise a burst of bad-host requests
   could stall the event loop for every other in-flight request too.
2. **At delivery**, in the worker — a request can sit in the queue for a
   while under load, and DNS can change in that window (rebinding a
   hostname that looked public at intake to a private IP by the time
   delivery happens). Re-checking immediately before the `POST` closes
   that gap.

Disabled via `ALLOW_LOCAL_CALLBACKS=1` for local dev, since the load
generator's own receiver is, by definition, local.

**Persistence: SQLite, not in-memory.** A dict would satisfy the demo
but not "persist" in any meaningful sense — state would vanish on
restart. SQLite (WAL mode, for reasonable concurrent read/write) is the
smallest real database that satisfies "query recent requests" and
"trace an async request through callback delivery" without pulling in
an external database server for a take-home exercise.

**What I'd do differently for production, given more time:** replace
the in-process `asyncio.Queue` with a real message broker (e.g. Redis
Streams or SQS) so the worker pool survives a process restart without
losing in-flight work, and so multiple app instances could share one
queue instead of each having its own. I judged that out of scope for a
focused take-home, and documented the tradeoff instead of quietly
skipping it.

## AI tool usage

Built with Claude assisting on architecture, the SSRF guard
implementation, and the load generator's percentile calculations. I
made the core design calls — bounded queue vs. unbounded task spawning,
SQLite over in-memory state, the backoff/retry shape for callbacks —
and used AI assistance the way I do day-to-day: to move faster on
well-scoped pieces once the design was decided, then reviewed and
tested the output rather than accepting it blind.
