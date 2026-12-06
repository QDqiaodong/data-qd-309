# Trace context, cross-host timing and diagnosis

The reference handler accepts GET requests and creates a server span under the
supplied `traceparent` or starts a fresh trace. `downstream` sends the active
span as the parent of the receiving service. Each successful handler dispatch
writes its own span ID, parent ID, service name and outcome status to a SQLite
recorder before sending the response. The recorder can reconstruct
parent-child relationships by trace ID. A downstream non-success status remains
visible in both spans. Malformed input returns 400 before dispatch.

The prototype serves trusted local endpoints and supports version `00`,
lowercase IDs and flags `00` or `01`. It preserves the flags across hops and
records spans under either value. Use the recorder API for lookup. Spans
accumulate in the supplied store, and only requests that reach the recording
step are visible.

In addition to span propagation, `tracing.py` collects per-call timing evidence
from clocks with independent zeros and provides `diagnose`, which computes
exact leg time bounds over every jointly feasible clock alignment and the
cheapest investigation group that guarantees a threshold exceedance.

## Run locally

Python 3.9+ and the standard library. Two real loopback servers persist spans
from synthetic success and failure requests; `timing_demo.py` additionally runs
the timing/diagnosis walkthrough.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B timing_demo.py
```

Expected trace demo output

```text
gateway=200,503 storage=200,503 child_parent=linked invalid_context=400
```

## Collecting timing evidence

```python
from tracing import Timing, Recorder, handler, downstream, Context

# One exclusive local file per collection; pass the same path to several
# Timing instances, each bound to one clock domain. The file may be new or
# reopened after the calls.
client_timing = Timing('collection.db', 'caller', clock=time.monotonic_ns)
server_timing = Timing('collection.db', 'receiver',
                       clock=lambda: time.monotonic_ns() + 12_345_678_901)

recorder = Recorder('spans.db')
server_class = handler(recorder, 'storage', application, timing=server_timing)
# ...serve server_class on a loopback port (see timing_demo.py / test_timing.py)...

context = Context('a' * 32, 'b' * 16, None, '01')
status, body = downstream('127.0.0.1', port, '/route', context,
                          timing=client_timing, exchange='call-0001')

observations = client_timing.observations()   # {exchange: item}
```

Rules enforced while collecting:

* Domain names are 1–32 ASCII `[A-Za-z0-9_-]` characters, case-sensitive; at
  most 32 domains and 4096 actual calls per collection file.
* `exchange` is a unique 1–64 ASCII `[A-Za-z0-9_-]` identifier within the
  collection. A client with `timing` must pass `exchange`; duplicate exchanges,
  bad domains/exchanges and the caps raise `ValueError` **before** any HTTP
  request is sent and never overwrite the first evidence.
* Each `clock()` returns same-unit, non-negative, monotonic integers up to
  `2**63 - 1`; the default is `time.monotonic_ns`. Offsets between domains are
  treated as constant for the collection — machine clocks need not be synced.
* `a0` is read immediately before the client sends the request and `a3`
  immediately after the complete response headers arrive (reading the body is
  excluded). `b1` is read immediately before the server calls the application
  and `b2` immediately after it returns, before response headers are generated.
  Parallel calls from one parent context stay distinct because each carries its
  own `exchange` header; Traceparent propagation and the real span parent links
  are unchanged.

`observations()` reopens the SQLite file on every call, so a freshly constructed
`Timing(path, domain)` after the calls reads every committed item. Each item has
`trace`, `caller_span`, `server_span`, `caller_domain`, `server_domain`, `a0`,
`a3`, `b1`, `b2`, `http_status` and `state`:

| `state` | Meaning |
| --- | --- |
| `complete` | Four times, the real received status and matching linked spans/domains. If the server body exceeds `MAX_BODY`, `downstream` returns a local `502`, but the header timing stays `complete` with `http_status` equal to the server's real status (for example `200`). |
| `no_headers` | The client never got complete response headers (for example a server that accepts and closes). Client identity, domain and `a0` are saved; `a3`, `http_status`, server fields and server times are `None`. |
| `no_server_timing` | Response headers arrived with a real status and `a0`/`a3`, but the exact call has no trusted server timing (untimed server, missing exchange). Server span/domain/times are `None`. |

Ordinary requests to a timing-enabled server without an exchange header are
served exactly as before and create no timing record.

## Diagnosing the investigation scope

```python
from tracing import diagnose

observations = {
    'e1': {
        'trace': 'a' * 32, 'caller_span': 'c' * 16, 'server_span': 's' * 16,
        'caller_domain': 'A', 'server_domain': 'B',
        'a0': 0, 'a3': 10, 'b1': 0, 'b2': 0,
        'http_status': 200, 'state': 'complete',
    },
}
legs = [('request-hop', 'e1', 'request', 1),
        ('response-hop', 'e1', 'response', 1)]

diagnose(observations, legs, threshold=5, budget=10)
# {'state': 'proved',
#  'bounds': {'request-hop': (0, 10), 'response-hop': (0, 10)},
#  'selected': ('request-hop', 'response-hop'), 'cost': 2, 'alignment': None}
```

`diagnose(observations, legs, *, threshold, budget)` reads the `observations()`
dictionary or the same format as synthetic input. Every `complete` record — even
from different traces or with status 503 — constrains one shared set of integer
offsets `off[d]` added to a domain's local clock. Non-complete records are
excluded from alignment. Each complete exchange implies

```text
a0 + off[caller] <= b1 + off[server]   (request leg >= 0)
b2 + off[server] <= a3 + off[caller]   (response leg >= 0)
```

plus non-regression of each end's own two timestamps; otherwise `ValueError`.
The request leg is `b1 + off[server] - a0 - off[caller]` and the response leg is
`a3 + off[caller] - b2 - off[server]`. All records for one domain share one
offset, so the constraints form a difference-constraint graph; exact integer
`(min, max)` bounds for every candidate leg over all jointly feasible alignments
come from shortest paths. Invalid fields/ranges (including more than 32 domains
or 4096 exchanges, 1–24 legs, unique names, at most one leg per
`(exchange, direction)`, costs 1–16, threshold 1…`2**63-1`, budget 0…384) raise
`ValueError`.

The guarantee is **joint**: a selected group must contain, for *every* common
feasible alignment, at least one leg whose value is at least `threshold`
(reaching the threshold counts as exceeding). It is not enough to combine each
leg's individual best case.

Returned dictionary:

| `state` | Meaning and fields |
| --- | --- |
| `proved` | A budget-feasible guaranteeing group exists. `selected` is the name tuple sorted ascending; groups are first minimized by total cost, then by lexicographically smallest name tuple. `cost` is the minimum cost; `alignment` is `None`. |
| `over_budget` | A guaranteeing group exists but its minimum cost exceeds `budget`. `cost` is that minimum cost; `selected == ()`; `alignment is None`. |
| `indeterminate` | There is a common feasible alignment in which **all** candidate legs are strictly below threshold. `alignment` gives integer offsets for domains in complete records only; each undirected connected component (joined by complete exchanges) has its lexicographically first domain fixed to `0`. Use it to re-check every record and leg. `selected == ()`, `cost is None`. |
| `inconsistent` | The complete calibration has no joint alignment (a contradiction, e.g. a cyclic offset conflict). `bounds == {}`, `selected == ()`, `cost is None`, `alignment is None`; no record is silently dropped to force a conclusion. |

The walkthrough in `timing_demo.py` shows the pair whose two legs sum to 10
(neither alone guarantees at threshold 5, the pair does, and a one-unit budget
shortfall reports `over_budget`), how an added record from another trace tightens
the offset so one leg suffices, an `indeterminate` witness, and a contradictory
calibration that yields `inconsistent`. The acceptance suite
(`test_timing.py`) additionally builds a 12-domain ring with two candidates per
hop (24 legs), verifies order-independent selection and the name-tuple tie-break,
and times the two 24-candidate diagnoses under the 8-second interaction limit.

## Incident evidence and cross-trace recurrence

`pack_trace(trace, sources, targets, *, budget_bytes)` merges the rows that 1–8
`Recorder` stores hold for one trace, rejects contradictory sources
(`source_conflict`: one span id with different content, or a parent cycle),
drops branches whose parent row is missing, and selects the minimum-size
ancestor-closed evidence pack that contains at least one exact
`(service, status)` match for every target.  Multiple sources holding the exact
same row contribute it only once; a pack may span several trees.  Each line is
sized with the prescribed compact JSON serialization plus a trailing newline,
common ancestors are paid for once, and ties resolve first by total byte size
and then by the lexicographically smallest tuple of sorted span ids.

| `state` | Meaning and fields |
| --- | --- |
| `ready` | A budget-feasible minimum pack exists. `rows` is the span-id-sorted tuple of `(span, parent, service, status)` lines and `size` is its exact byte count. |
| `over_budget` | A complete pack exists but its minimum size exceeds `budget_bytes`. `size` is that exact minimum; `rows == ()`. |
| `unavailable` | At least one target has no usable matching row. `size is None`; `rows == ()`. |
| `source_conflict` | The sources disagree or contain a cycle. It takes priority over target availability. `size is None`; `rows == ()`. |

Validation (`ValueError`) covers 1–8 `Recorder` sources, 1–10 distinct targets,
`budget_bytes` in 0…1048576, service names of 1–64 ASCII
`[A-Za-z0-9_-]` characters, integer HTTP statuses 100…599, at most 4096 rows per
source for the trace and at most 4096 distinct merged spans.

`find_recurrence(pattern, anchor, trace, sources)` decides whether a saved
evidence forest recurs in a later trace and reports which new span plays the
`anchor`.  The pattern must be 1–64 rows forming an ancestor-closed, acyclic
forest of at most eight trees that contains the anchor id; shuffled input is
accepted.  A recurrence is an injective mapping of every pattern span onto a
different new-trace span with the same service and status, preserving direct
parent-child adjacency.  Pattern roots may land on roots or deeper spans, but
distinct pattern trees must occupy distinct, mutually non-ancestor branches; the
new trace may add extra parents, children and siblings.  An anchor landing is a
candidate only when *one* mapping embeds the whole pattern (partial embeddings
are never stitched together).

| `state` | Meaning |
| --- | --- |
| `located` | Exactly one distinct new span can be the anchor inside a full embedding; `candidates` holds that span id and the on-call owner can be dispatched directly. |
| `ambiguous` | More than one distinct anchor span works; all of them are returned, sorted and deduplicated. |
| `not_repeated` | No mapping embeds the whole pattern in the records supplied. |
| `source_conflict` | The new-trace sources contradict each other; takes priority over `not_repeated`. |

`candidates` is always a sorted tuple (empty for the last two states).  Only
patterns that themselves satisfy the 64-row / eight-root limits can be used; a
larger legal pack must first be reduced to an anchor-containing,
ancestor-closed subset.  `test_evidence.py` covers real loopback HTTP spans
split across stores, duplicate and missing-parent rows, shared-vs-independent
target economics, exact `over_budget` sizing, the 9-target / 96-candidate scale
case with the stable equal-cost rule, and a 12-leaf pattern against a 24-leaf
trace, each public call within the 8-second budget.

## Batching independent requests with `BatchGateway`

`BatchGateway(recorder, host, port, *, clock=None)` coalesces independent
upstream requests for one tenant into the minimum number of `POST /batch`
calls to a trusted loopback backend. It is thread-safe; `clock` defaults to
`time.monotonic_ns` and may return any non-negative, non-decreasing integer
domain (deadlines are absolute values in that same domain).

```python
from tracing import BatchGateway

gw = BatchGateway(recorder, '127.0.0.1', backend_port)
gw.submit('id000001', 'tenant-a', '/p', body_bytes,
          deadline_ns=time.monotonic_ns() + 60_000_000_000,
          parent='00-<upstream-trace>-<upstream-span>-01')  # or None
batch_ids = gw.flush()          # claims queued items, plans and sends the round
gw.result('id000001')          # dict with state/status/body/traceparent/batch_id
gw.batch_links(batch_ids[0])   # {'traceparent': physical header,
                                #  'members': ((request_id, logical_tp), ...)}
```

Contract highlights:

* Identifiers (`request_id`, `tenant`) are 1–16 ASCII `[A-Za-z0-9_-]`; `path`
  is `/` plus 1–32 chars of `[A-Za-z0-9_/-]`; `body` is at most 192 bytes;
  `deadline_ns` is a non-negative plain integer; `parent` is validated by
  `Context.incoming`. Invalid arguments or a duplicate id raise `ValueError`
  and queue nothing. The instance registers at most 256 ids and 8 tenants;
  each tenant keeps at most 12 not-yet-claimed queued candidates. A legal
  submission already due (`clock() >= deadline_ns`) is immediately
  `expired`; a live submission beyond the candidate quota is `rejected_quota`
  (no downstream call, no quota slot consumed).
* `cancel(id)` cancels only a queued item not yet claimed by `flush` and
  returns `True` (also for repeated cancellation of an already cancelled id);
  unknown ids and all other states return `False`. Cancelling releases the
  candidate slot immediately.
* `flush()` atomically claims the items queued at its start, reads the clock
  once for uniform claim-time expiry, and plans per tenant independently.
  Every batch holds 1–3 items and the exact compact ASCII serialization
  `json.dumps(items, ensure_ascii=True, separators=(',', ':')).encode('ascii')`
  (fields in `request_id, path, body` order, standard Base64 body, members
  sorted by `request_id`) must be at most 512 bytes. The plan uses the fewest
  batches; ties resolve to the lexicographically smallest sequence of sorted
  per-batch id tuples; tenant plans concatenate in ascending tenant name.
  Concurrent/repeated flushes never send an item twice; items submitted after
  a claim wait for the next flush. `flush` returns the round's physical batch
  ids in plan order and waits for the round's HTTP calls to settle.
* Each batch is sent exactly once with a fresh physical `Traceparent`
  (the `batch_id` is that physical trace id) and `X-Batch-Tenant`. A non-200
  status, network/read failure, body over 2048 bytes, non-array JSON,
  malformed items, unknown or duplicate ids fail the **whole** batch as
  `transport_error`; the entire response is validated before any member sees a
  result. A legal array may be shuffled, partial or empty: present items are
  `done` with their real status/body (including 503), absent members are
  `missing_result`. One batch's outcome never affects another; the gateway
  never retries.
* `result(id)` returns `None` for unknown ids, otherwise
  `{request_id, tenant, traceparent, state, batch_id, status, body}`;
  `status`/`body` are non-`None` only for `done`. Sent members keep their
  `batch_id` through `sent` and the three downstream terminal states.
* Each physical batch gets exactly one root `batch-http` span in the
  `Recorder` with the real backend HTTP status (502 when no complete response
  headers arrived). Each submission gets one `batch-gateway` logical span in
  its original trace (parent = the upstream span, or a root when
  `parent=None`) with terminal status `done`-real / 502 for
  `missing_result` and `transport_error` / 408 `expired` / 499 `cancelled` /
  429 `rejected_quota`. Terminal spans are committed before their state is
  observable. `test_batch.py` reproduces the three mandated self-test
  scenarios (the 162/135/81/54/54/54 two-batch packing with cross-trace
  attribution, duplicate-id/partial-response handling and the blocked-round
  overlap) plus validation, caps, failure modes and parallel-flush races.

## Online shard migration with uninterrupted paged reads

`ShardedRecorder(shards, *, default)` presents the same `finish(context,
service, status)` / `trace(trace)` surface as `Recorder` but spreads traces
over 2–4 distinct SQLite shard files (each still openable with a plain
`Recorder` for inspection). Every trace starts in the `default` shard; an
instance accepts at most 32 traces and 4096 spans per trace. It can be passed
straight to `handler`.

```python
from tracing import ShardedRecorder

recorder = ShardedRecorder({'old': 'spans-old.db', 'new': 'spans-new.db'},
                           default='old')
original_count = recorder.begin_move(trace_id, 'new')
while True:
    copied, remaining, owner = recorder.step_move(trace_id, 128)
    if remaining == 0:
        break  # the last round returns the new owner and cuts over
```

* `begin_move(trace_id, dest)` returns the number of spans present when the
  move starts (an empty trace may be moved). The destination must differ from
  the current shard and only one migration per trace may run at once; other
  cases raise `ValueError`. Only those pre-existing spans count as migration
  work — spans recorded during the move route straight to the destination, so
  new arrivals never delay the cut-over and never inflate `remaining`.
* `step_move(trace_id, limit)` (limit 1–128) returns
  `(copied, remaining, owner)`, using the full limit whenever enough original
  rows remain. The final round makes the destination contain every span
  recorded so far (one row each) and leaves no row for the trace in the old
  shard; earlier rounds report the old owner. `finish` keeps accepting spans
  throughout.
* `open_scan(trace_id)` freezes a view of the rows present at open time and
  returns a handle (at most eight open at once). `read_scan(handle, limit)`
  pages the original row tuples in the same `(service, span)` order as
  `trace`, returning an empty tuple at the end; pages never lose or duplicate
  a row even when they cross a shard switch. `close_scan(handle)` releases
  the handle; invalid or closed handles raise `ValueError`.
* Displaced rows that open views still need are held in one shared copy and
  counted by `scan_usage()`; rows still inside an original shard are never
  counted and the shared total is capped at 128 full rows (an operation that
  would exceed it raises `ValueError` without changing any row).
* Duplicate `(trace, span)` pairs and invalid trace/span/parent IDs, service
  names or HTTP statuses raise `ValueError` before anything is written. All
  methods are safe to call across threads for the lifetime of the instance.

## Version-pinned parallel range reads with `RangeReader`

`RangeReader(host, port)` reads small fragments of a large binary observation
object from a trusted loopback HTTP source using only the standard library.

```python
from tracing import Context, RangeReader

reader = RangeReader('127.0.0.1', port)
context = Context('a' * 32, 'b' * 16, None, '01')
handle = reader.open('/observations/object-1', context)  # integer handle
state, data = reader.read(handle, 256, 512, context)    # ('ready', bytes)
reader.close(handle)
reader.cache_bytes()                                   # retained verified bytes
```

Contract highlights:

* `path` is a 1–64 character ASCII path beginning with `/` and containing only
  `[A-Za-z0-9_/-]`. `open` sends exactly one HEAD with the supplied
  `Traceparent` and accepts only HTTP 200 with one decimal `Content-Length`
  in `1..1048576` and one quoted, non-weak strong `ETag`; any other validations
  or transport failure raise `OSError`. Invalid arguments, handles, caps and
  closing a handle with an active read raise `ValueError`.
* At most 16 handles are open and at most 8 `read` calls run concurrently.
  `read` validates a non-empty `length <= 4096` and `start + length` inside the
  pinned object. It returns `('ready', bytes)`, `('changed', None)` for 412 or
  a mismatched 206 ETag, and `('unavailable', None)` for network/protocol
  failures. A call never retries and never returns a partial assembly.
* Requests use the zero-based 1024-byte block grid and may expand a requested
  interval to the containing block edge (or the object end). Every actual GET
  for missing bytes carries the handle's pinned strong `If-Match`, one `Range`
  and the `Traceparent` of one demanding reader; compressed responses are
  rejected. A 206 is accepted only when its ETag, `Content-Range` start/end and
  total length, `Content-Length` and complete body all agree.
* Handles with the same `(path, ETag, total length)` share verified blocks and
  active block ranges. Cached or in-flight bytes are never requested twice; a
  reader waiting on a shared block still issues its other missing blocks. A
  failed flight is removed so later calls can request it again; failed bodies
  are not cached. Independently verified blocks are retained in one LRU cache
  whose total is at most 4096 bytes; `cache_bytes()` counts only that retained
  payload (not returned bytes, HTTP bodies still being read, or call-local
  assembly buffers). Fully cached reads issue no GET and keep working on old
  handles.

## Workflow execution quotas and fallback calls with `WorkflowGate`

`WorkflowGate(recorder)` runs bounded nested workflow trees over trusted
loopback HTTP while granting each service a single exclusive application
slot.  Two read-only workflows can travel in opposite directions (A→B and
B→A) at once without deadlocking: an application pauses its service slot
while it is blocked inside the controlled `call()` the handler supplies, but
keeps the slot during ordinary blocking.

```python
from tracing import WorkflowGate

gate = WorkflowGate(recorder)
# gate.handler(...) returns a class usable directly by ThreadingHTTPServer.
# gate.register(service, port) records that service's loopback port.
gate.register('A', port_a)
gate.register('B', port_b)
gate.register('C', port_c)

# plan = (service, path, primary_node_or_None, fallback_node_or_None)
plan = ('A', '/a',
        ('B', '/b', None, None),   # primary child
        ('C', '/c', None, None))   # fallback child (requires a primary)
workflow_id, state = gate.submit(plan, parent=None)   # non-blocking
gate.result(workflow_id)   # None while running, else (status, body, traceparent)
```

Contract highlights:

* One gate instance manages at most 8 registered services and 64 workflow
  submissions.  Each plan tree holds at most 8 nodes, references each
  registered service at most once, and is at most 4 nodes deep.  Service
  names reuse the `BatchGateway` tenant rule (1–16 ASCII `[A-Za-z0-9_-]`) and
  paths reuse its path rule (`/` plus 1–32 `[A-Za-z0-9_/-]`).  A fallback
  node requires a primary; duplicate service registration, over-capacity
  submission and any invalid plan raise `ValueError` before a request is
  sent.  `submit` is non-blocking and returns `(id, 'dispatched')` when the
  root already holds its service slot, otherwise `(id, 'queued')`.
* Every application has signature `(path, context, call)` and returns
  `(status, bytes)`.  It may skip its children or call `call()` exactly once
  to run the declared primary.  The declared fallback runs only when the
  primary answers a real, fully received, size-legal HTTP **503**; a
  disconnect, an oversized/truncated body or a malformed `Content-Length`
  returns a local `(502, b'')` and never triggers the fallback.  Calling
  twice, or calling from a node without a primary, raises `ValueError` and
  sends no request.  An unhandled application exception is recorded as
  `(500, b'')` and ends the node.
* Responses carry exactly one decimal `Content-Length` whose body matches and
  never exceeds `MAX_BODY`.  When a child application ends, its service slot
  is released immediately — even if its HTTP response is still held — so the
  next workflow needing that service can start.  A workflow with no service
  in common with a blocked one is never delayed.
* `result(id)` returns `None` for a pending workflow, `(status, body,
  traceparent)` for a terminal one and raises `ValueError` for an unknown id.
  A root that cannot obtain a compliant response ends as `(502, b'', None)`.
  Every actual application gets exactly one span in `Recorder.trace`
  recording its real status; unstarted nodes have no span; child spans name
  the actual initiator as parent; and an executed primary/fallback pair are
  siblings under the calling node.  Spans are committed before the root
  terminal state is readable.  The original `handler` and `downstream`
  usage and results are unchanged.

## Tests

```sh
.venv/bin/python -B -m unittest test_tracing test_timing test_evidence test_batch test_shard test_workflow -v
```

`test_tracing.py` covers the original cross-hop propagation, explicit remote
parent, zero-ID rejection and the SQLite `Recorder.trace` contract;
`test_timing.py` covers the real loopback timing scenarios and every diagnosis
state and validation rule; `test_evidence.py` covers evidence selection and
cross-trace recurrence over loopback and synthetic traces; `test_batch.py`
covers `BatchGateway` planning, attribution, response validation, caps and
threaded concurrency against real loopback batch backends; `test_workflow.py`
covers the opposite-workflow synchronization point, the blocked-service
quota/fallback ordering, the truncated-503 local 502, caps, validation and
transport failure modes over real loopback servers.
