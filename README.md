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

## Tests

```sh
.venv/bin/python -B -m unittest test_tracing test_timing -v
```

`test_tracing.py` covers the original cross-hop propagation, explicit remote
parent, zero-ID rejection and the SQLite `Recorder.trace` contract;
`test_timing.py` covers the real loopback timing scenarios and every diagnosis
state and validation rule.
