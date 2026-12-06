"""Carry trace context across HTTP hops, collect cross-host timing and diagnose.

The module provides trace propagation/ledger, batch coalescing, timing
evidence and diagnosis, shard migration/views, and version-pinned parallel
range reads:

* :class:`Context` / :class:`Recorder` / :func:`handler` / :func:`downstream`
  keep the existing Traceparent propagation and SQLite span ledger.
* :class:`BatchGateway` coalesces independent per-tenant requests into the
  minimum number of size-bounded ``POST /batch`` calls while preserving each
  logical result and its original Traceparent lineage.
* :class:`Timing` persists per-exchange client and server clock evidence in a
  local SQLite file shared by several :class:`Timing` instances (one clock
  domain per instance).
* :func:`diagnose` turns complete evidence into exact per-leg time bounds and a
  minimum-cost investigation group that is guaranteed to catch a leg over the
  threshold under every jointly feasible clock alignment.
* :class:`ShardedRecorder` stores spans in several SQLite shard files and moves
  a still-growing trace between shards online while new HTTP spans keep
  arriving and long-lived paged scan views read a stable, duplicate-free
  snapshot across the cut-over.
* :class:`RangeReader` pins an observation-object version with a strong ETag
  from HEAD, coalesces concurrent 1024-byte-block range GETs across handles
  sharing that version, and keeps a bounded verified byte cache.
* :class:`WorkflowGate` runs bounded nested workflow trees over trusted
  loopback HTTP with one exclusive application slot per service: a controlled
  ``call()`` parks the slot so opposite A→B / B→A workflows never deadlock, a
  real complete 503 drives the declared fallback node, and malformed or
  truncated transport collapses to a local 502.
"""
import base64
import binascii
import functools
import itertools
import json
import re
import secrets
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler
from typing import Optional


PARENT = re.compile(r'00-([0-9a-f]{32})-([0-9a-f]{16})-(00|01)')
MAX_BODY = 65536

#: Clock domains are 1-32 ASCII letters/digits/underscore/hyphen.
DOMAIN_RE = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')
#: Exchange and leg names use the exchange identifier rule (1-64 chars).
EXCHANGE_RE = re.compile(r'[A-Za-z0-9_-]{1,64}\Z')

MAX_CLOCK = 2 ** 63 - 1
MAX_DOMAINS = 32
MAX_CALLS = 4096
MAX_LEGS = 24
MAX_LEG_COST = 16
MAX_BUDGET = 384

TIMING_EXCHANGE_HEADER = 'X-Timing-Exchange'

STATE_COMPLETE = 'complete'
STATE_NO_HEADERS = 'no_headers'
STATE_NO_SERVER_TIMING = 'no_server_timing'
STATES = (STATE_COMPLETE, STATE_NO_HEADERS, STATE_NO_SERVER_TIMING)

OBSERVATION_KEYS = (
    'trace', 'caller_span', 'server_span', 'caller_domain', 'server_domain',
    'a0', 'a3', 'b1', 'b2', 'http_status', 'state',
)

# Larger than any possible sum of shortest-path weights (at most a few dozen
# edges whose magnitudes are bounded by 2**63).
_INF = 10 ** 100


def _identifier(size):
    while True:
        value = secrets.token_hex(size)
        if int(value, 16):
            return value


def _valid_domain(value):
    return isinstance(value, str) and DOMAIN_RE.fullmatch(value) is not None


def _valid_exchange(value):
    return isinstance(value, str) and EXCHANGE_RE.fullmatch(value) is not None


def _plain_int(value, name, *, low, high):
    """Validate a plain (non-bool) integer inside an inclusive range."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f'{name} must be an integer')
    if value < low or value > high:
        raise ValueError(f'{name} is out of range')
    return value


@dataclass(frozen=True)
class Context:
    trace: str
    span: str
    parent: Optional[str]
    flags: str

    @classmethod
    def incoming(cls, value):
        if value is None:
            return cls(_identifier(16), _identifier(8), None, '01')
        parsed = PARENT.fullmatch(value)
        if not parsed or not int(parsed[1], 16) or not int(parsed[2], 16):
            raise ValueError('invalid traceparent')
        return cls(parsed[1], _identifier(8), parsed[2], parsed[3])

    def header(self):
        return f'00-{self.trace}-{self.span}-{self.flags}'


class Recorder:
    def __init__(self, path):
        self.path = path
        with self._db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS spans (trace TEXT, span TEXT, parent TEXT, '
                       'service TEXT, status INTEGER, PRIMARY KEY(trace,span))')

    @contextmanager
    def _db(self):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            yield db

    def finish(self, context, service, status):
        with self._db() as db:
            db.execute('INSERT INTO spans VALUES (?,?,?,?,?)',
                       (context.trace, context.span, context.parent, service, status))

    def trace(self, trace):
        with self._db() as db:
            return tuple(db.execute('SELECT span,parent,service,status FROM spans WHERE trace=? ORDER BY service,span',
                                    (trace,)))


class Timing:
    """File-backed timing evidence for one clock domain of a collection.

    All :class:`Timing` instances that belong to one collection open the same
    ``path``.  Each instance is bound to exactly one clock ``domain``; the
    ``clock`` callable must return same-unit, non-negative, monotonically
    increasing integers no larger than ``2**63 - 1``.  The file may be opened
    anew after the calls and :meth:`observations` merges the client and server
    evidence for every exchange.
    """

    def __init__(self, path, domain, *, clock=None):
        self.path = str(path)
        if not _valid_domain(domain):
            raise ValueError('invalid clock domain')
        self.domain = domain
        if clock is None:
            clock = time.monotonic_ns
        if not callable(clock):
            raise ValueError('clock must be callable')
        self.clock = clock
        self._lock = threading.Lock()
        self._init_store()

    @contextmanager
    def _db(self):
        with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
            yield db

    def _init_store(self):
        with self._db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS domains ('
                       'domain TEXT PRIMARY KEY)')
            db.execute('CREATE TABLE IF NOT EXISTS client_calls ('
                       'exchange TEXT PRIMARY KEY, domain TEXT NOT NULL, '
                       'trace TEXT NOT NULL, span TEXT NOT NULL, '
                       'a0 INTEGER, a3 INTEGER, status INTEGER)')
            db.execute('CREATE TABLE IF NOT EXISTS server_calls ('
                       'exchange TEXT PRIMARY KEY, domain TEXT NOT NULL, '
                       'trace TEXT NOT NULL, span TEXT NOT NULL, '
                       'parent TEXT, b1 INTEGER NOT NULL, b2 INTEGER NOT NULL, '
                       'status INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO domains(domain) VALUES (?)',
                       (self.domain,))
            count = db.execute('SELECT COUNT(*) FROM domains').fetchone()[0]
            if count > MAX_DOMAINS:
                raise ValueError('collection exceeds 32 clock domains')

    def _read_clock(self):
        value = self.clock()
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError('clock must return an integer')
        if value < 0 or value > MAX_CLOCK:
            raise ValueError('clock value out of range')
        return value

    # -- client side, driven by downstream -------------------------------

    def _begin_client(self, exchange, context):
        """Register an exchange before any byte is sent.

        Raises ValueError for a duplicate exchange or the call cap.  The
        caller has already validated the exchange syntax.
        """
        with self._lock, self._db() as db:
            duplicate = db.execute(
                'SELECT 1 FROM client_calls WHERE exchange=?', (exchange,)).fetchone()
            if duplicate is not None:
                raise ValueError(f'duplicate client exchange: {exchange}')
            count = db.execute('SELECT COUNT(*) FROM client_calls').fetchone()[0]
            if count >= MAX_CALLS:
                raise ValueError('collection exceeds 4096 actual calls')
            db.execute('INSERT INTO client_calls(exchange, domain, trace, span) '
                       'VALUES (?,?,?,?)',
                       (exchange, self.domain, context.trace, context.span))

    def _record_client_headers(self, exchange, a0, a3, status):
        _plain_int(a0, 'a0', low=0, high=MAX_CLOCK)
        _plain_int(a3, 'a3', low=0, high=MAX_CLOCK)
        with self._lock, self._db() as db:
            db.execute('UPDATE client_calls SET a0=?, a3=?, status=? '
                       'WHERE exchange=?', (a0, a3, status, exchange))

    def _record_client_failure(self, exchange, a0):
        if a0 is not None:
            _plain_int(a0, 'a0', low=0, high=MAX_CLOCK)
        with self._lock, self._db() as db:
            db.execute('UPDATE client_calls SET a0=? WHERE exchange=?',
                       (a0, exchange))

    # -- server side, driven by handler -----------------------------------

    def _record_server(self, exchange, context, status, b1, b2):
        _plain_int(b1, 'b1', low=0, high=MAX_CLOCK)
        _plain_int(b2, 'b2', low=0, high=MAX_CLOCK)
        with self._lock, self._db() as db:
            db.execute('INSERT INTO server_calls(exchange, domain, trace, span, '
                       'parent, b1, b2, status) VALUES (?,?,?,?,?,?,?,?)',
                       (exchange, self.domain, context.trace, context.span,
                        context.parent, b1, b2, status))

    # -- evidence reading --------------------------------------------------

    def observations(self):
        """Return ``{exchange: observation}`` merged from the shared file.

        Opens the SQLite file fresh on every call, so a :class:`Timing`
        instance reopened after the calls sees all committed evidence.
        """
        result = {}
        with closing(sqlite3.connect(self.path, timeout=5)) as db:
            clients = db.execute(
                'SELECT exchange, domain, trace, span, a0, a3, status '
                'FROM client_calls').fetchall()
            servers = {
                row[0]: row
                for row in db.execute(
                    'SELECT exchange, domain, trace, span, parent, b1, b2, status '
                    'FROM server_calls')
            }

        for exchange, caller_domain, trace, caller_span, a0, a3, status in clients:
            item = {
                'trace': trace,
                'caller_span': caller_span,
                'server_span': None,
                'caller_domain': caller_domain,
                'server_domain': None,
                'a0': a0,
                'a3': a3,
                'b1': None,
                'b2': None,
                'http_status': status,
                'state': STATE_NO_HEADERS,
            }
            server = servers.get(exchange)
            have_client_headers = a0 is not None and a3 is not None and status is not None
            if server is not None and have_client_headers:
                (_, server_domain, server_trace, server_span, server_parent,
                 b1, b2, _server_status) = server
                matched = (server_trace == trace
                           and server_parent == caller_span
                           and b1 is not None and b2 is not None)
                if matched:
                    item.update({
                        'server_span': server_span,
                        'server_domain': server_domain,
                        'b1': b1,
                        'b2': b2,
                        'state': STATE_COMPLETE,
                    })
                else:
                    item['state'] = STATE_NO_SERVER_TIMING
            elif have_client_headers:
                item['state'] = STATE_NO_SERVER_TIMING
            result[exchange] = item
        return result


def handler(recorder, service, application, timing=None):
    """Build a :class:`BaseHTTPRequestHandler` class for one service.

    When ``timing`` is supplied (a :class:`Timing` bound to this service's
    clock domain), a valid ``X-Timing-Exchange`` request header causes ``b1``
    to be taken immediately before ``application`` and ``b2`` immediately after
    it returns, before response headers are generated.  Requests without a
    valid exchange header are served exactly as before.
    """
    if timing is not None and not isinstance(timing, Timing):
        raise ValueError('timing must be a Timing instance')

    class Service(BaseHTTPRequestHandler):
        def do_GET(self):
            values = self.headers.get_all('traceparent', [])
            try:
                if len(values) > 1:
                    raise ValueError('duplicate traceparent')
                context = Context.incoming(values[0] if values else None)
            except ValueError:
                self.send_error(400, 'invalid traceparent')
                return

            exchange = None
            if timing is not None:
                exchange_values = self.headers.get_all(TIMING_EXCHANGE_HEADER, [])
                if len(exchange_values) == 1 and _valid_exchange(exchange_values[0]):
                    exchange = exchange_values[0]

            b1 = timing._read_clock() if exchange is not None else None
            status, body = application(self.path, context)
            b2 = timing._read_clock() if exchange is not None else None
            if exchange is not None:
                timing._record_server(exchange, context, status, b1, b2)

            recorder.finish(context, service, status)
            self.send_response(status)
            self.send_header('Traceparent', context.header())
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt, *args):
            pass

    return Service


def downstream(host, port, path, context, timing=None, exchange=None):
    """Issue one GET through the existing Traceparent propagation path.

    With ``timing`` the caller must supply a unique valid ``exchange``; the
    client clock is read immediately before the request is sent (``a0``) and
    immediately after the complete response headers arrive (``a3``; reading the
    body is excluded).  Validation and duplicate-exchange failures raise
    :class:`ValueError` before any request is sent and never overwrite existing
    evidence.
    """
    if timing is not None and not isinstance(timing, Timing):
        raise ValueError('timing must be a Timing instance')
    if timing is not None:
        if not _valid_exchange(exchange):
            raise ValueError('timed downstream call requires a valid exchange')
        # Raises ValueError on duplicate exchange / cap before opening socket.
        timing._begin_client(exchange, context)

    conn = HTTPConnection(host, port, timeout=2)
    a0 = None
    try:
        headers = {'Traceparent': context.header()}
        if timing is not None:
            headers[TIMING_EXCHANGE_HEADER] = exchange
            a0 = timing._read_clock()
        conn.request('GET', path, headers=headers)
        response = conn.getresponse()
        if timing is not None:
            a3 = timing._read_clock()
            # Real status from the headers; an oversized body below still
            # produces a local 502 while this evidence stays valid.
            timing._record_client_headers(exchange, a0, a3, response.status)
        body = response.read(MAX_BODY + 1)
        if len(body) > MAX_BODY:
            return 502, b'oversized downstream response'
        return response.status, body
    except (OSError, HTTPException):
        if timing is not None:
            timing._record_client_failure(exchange, a0)
        return 502, b'downstream unavailable'
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Diagnosis
# ---------------------------------------------------------------------------


def _validate_observations(observations):
    if not isinstance(observations, Mapping):
        raise ValueError('observations must be a mapping')
    if len(observations) > MAX_CALLS:
        raise ValueError('observations reference more than 4096 exchanges')

    normalized = {}
    domains = set()
    for exchange, record in observations.items():
        if not _valid_exchange(exchange):
            raise ValueError('invalid exchange key in observations')
        if not isinstance(record, Mapping):
            raise ValueError('observation must be a mapping')
        missing = [key for key in OBSERVATION_KEYS if key not in record]
        if missing:
            raise ValueError(f'observation {exchange!r} missing fields: {missing}')

        state = record['state']
        if state not in STATES:
            raise ValueError(f'invalid observation state for {exchange!r}')

        trace = record['trace']
        caller_span = record['caller_span']
        caller_domain = record['caller_domain']
        if not isinstance(trace, str) or not trace:
            raise ValueError(f'observation {exchange!r} has invalid trace')
        if not isinstance(caller_span, str) or not caller_span:
            raise ValueError(f'observation {exchange!r} has invalid caller_span')
        if not _valid_domain(caller_domain):
            raise ValueError(f'observation {exchange!r} has invalid caller_domain')
        domains.add(caller_domain)

        a0 = _plain_int(record['a0'], 'a0', low=0, high=MAX_CLOCK)

        if state == STATE_COMPLETE:
            server_span = record['server_span']
            server_domain = record['server_domain']
            if not isinstance(server_span, str) or not server_span:
                raise ValueError(f'complete observation {exchange!r} has invalid server_span')
            if not _valid_domain(server_domain):
                raise ValueError(f'complete observation {exchange!r} has invalid server_domain')
            domains.add(server_domain)
            a3 = _plain_int(record['a3'], 'a3', low=0, high=MAX_CLOCK)
            b1 = _plain_int(record['b1'], 'b1', low=0, high=MAX_CLOCK)
            b2 = _plain_int(record['b2'], 'b2', low=0, high=MAX_CLOCK)
            status = _plain_int(record['http_status'], 'http_status', low=100, high=599)
            if a0 > a3:
                raise ValueError(f'local time went backwards at caller for {exchange!r}')
            if b1 > b2:
                raise ValueError(f'local time went backwards at server for {exchange!r}')
        elif state == STATE_NO_HEADERS:
            if (record['a3'] is not None or record['b1'] is not None
                    or record['b2'] is not None or record['server_span'] is not None
                    or record['server_domain'] is not None
                    or record['http_status'] is not None):
                raise ValueError(f'no_headers observation {exchange!r} has unexpected fields')
        else:  # STATE_NO_SERVER_TIMING
            a3 = _plain_int(record['a3'], 'a3', low=0, high=MAX_CLOCK)
            status = _plain_int(record['http_status'], 'http_status', low=100, high=599)
            if (record['b1'] is not None or record['b2'] is not None
                    or record['server_span'] is not None
                    or record['server_domain'] is not None):
                raise ValueError(
                    f'no_server_timing observation {exchange!r} has server fields')
            if a0 > a3:
                raise ValueError(f'local time went backwards at caller for {exchange!r}')

        normalized[exchange] = dict(record)

    if len(domains) > MAX_DOMAINS:
        raise ValueError('observations reference more than 32 clock domains')
    return normalized


def _validate_legs(legs, observations):
    if not isinstance(legs, (list, tuple)):
        raise ValueError('legs must be a sequence of (name, exchange, direction, cost)')
    if not 1 <= len(legs) <= MAX_LEGS:
        raise ValueError('legs must contain 1-24 candidates')

    validated = []
    seen_names = set()
    seen_pairs = set()
    for leg in legs:
        if not isinstance(leg, (tuple, list)) or len(leg) != 4:
            raise ValueError('each leg must be a (name, exchange, direction, cost) tuple')
        name, exchange, direction, cost = leg
        if not _valid_exchange(name):
            raise ValueError('invalid leg name')
        if name in seen_names:
            raise ValueError(f'duplicate leg name: {name}')
        seen_names.add(name)
        if not _valid_exchange(exchange):
            raise ValueError(f'leg {name!r} references an invalid exchange')
        if direction not in ('request', 'response'):
            raise ValueError(f'leg {name!r} has invalid direction')
        if isinstance(cost, bool) or not isinstance(cost, int) or not 1 <= cost <= MAX_LEG_COST:
            raise ValueError(f'leg {name!r} cost must be an integer in 1..16')
        pair = (exchange, direction)
        if pair in seen_pairs:
            raise ValueError(f'duplicate {direction} leg for exchange {exchange!r}')
        seen_pairs.add(pair)
        record = observations.get(exchange)
        if not isinstance(record, Mapping) or record.get('state') != STATE_COMPLETE:
            raise ValueError(f'leg {name!r} must reference a complete exchange')
        validated.append({
            'name': name, 'exchange': exchange,
            'direction': direction, 'cost': cost,
        })
    return validated


def _floyd(matrix):
    """In-place Floyd-Warshall shortest paths; returns the same matrix."""
    size = len(matrix)
    for k in range(size):
        row_k = matrix[k]
        for i in range(size):
            row_i = matrix[i]
            through_k = row_i[k]
            if through_k == _INF:
                continue
            for j in range(size):
                from_k = row_k[j]
                if from_k == _INF:
                    continue
                candidate = through_k + from_k
                if candidate < row_i[j]:
                    row_i[j] = candidate
    return matrix


def _has_negative_cycle(matrix):
    return any(matrix[i][i] < 0 for i in range(len(matrix)))


def _components(n, edges):
    parent = list(range(n))

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for u, v in edges:
        ru, rv = find(u), find(v)
        if ru != rv:
            parent[rv] = ru
    groups = {}
    for i in range(n):
        groups.setdefault(find(i), []).append(i)
    return list(groups.values())


def _bellman_assignment(arcs, n):
    """Find integer offsets satisfying ``x[v] <= x[u] + w`` for every arc.

    The graph is known to be free of negative cycles.  Starting every offset at
    zero and relaxing to a fixed point yields a feasible integer assignment.
    """
    offset = [0] * n
    for _ in range(n + 1):
        changed = False
        for u, v, weight in arcs:
            candidate = offset[u] + weight
            if candidate < offset[v]:
                offset[v] = candidate
                changed = True
        if not changed:
            return offset
    # A feasible difference-constraint system always reaches a fixed point.
    raise RuntimeError('failed to solve clock alignment constraints')


def _greedy_seed(ordered, base_dist, n):
    """Build one guaranteeing group quickly.

    Walks legs in ``(cost, name)`` order, folds every arc that tightens the
    current closure, and stops at the first arc that completes a negative
    cycle.  Arcs dominated by an existing shortest path are skipped (they can
    never create a contradiction).  Returns ``(cost, name_tuple, dist)`` where
    ``dist`` is the closure after the selected arcs; the returned group is a
    valid (not necessarily optimal) answer used to prune the exact search.
    """
    dist = [row[:] for row in base_dist]
    chosen = []
    spent = 0
    for leg in ordered:
        u, v, weight = leg['u'], leg['v'], leg['w']
        if weight + dist[v][u] < 0:
            chosen.append(leg['name'])
            spent += leg['cost']
            return spent, tuple(sorted(chosen)), dist
        if weight < dist[u][v]:
            dist = _add_arc(dist, u, v, weight, n)
            chosen.append(leg['name'])
            spent += leg['cost']
    # The caller only invokes the solver when the active set guarantees.
    raise RuntimeError('greedy seed failed to find a guaranteeing group')


def _add_arc(dist, u, v, weight, n):
    """Return the APSP closure after adding arc u->v of the given weight."""
    new_dist = [row[:] for row in dist]
    for i in range(n):
        to_u = dist[i][u]
        if to_u == _INF:
            continue
        row = new_dist[i]
        for j in range(n):
            from_v = dist[v][j]
            if from_v == _INF:
                continue
            candidate = to_u + weight + from_v
            if candidate < row[j]:
                row[j] = candidate
    return new_dist


def _apply_arc_logged(dist, u, v, weight, n, log):
    """Fold arc u->v into the closure in place, logging changed cells.

    The incremental APSP update only needs the old column ``dist[*][u]`` and
    the old row ``dist[v][*]``, which are snapshotted before mutation.  Callers
    undo the logged changes after the depth-first subtree returns.  The caller
    must have checked that the new arc creates no negative cycle.
    """
    column_u = [dist[i][u] for i in range(n)]
    row_v = dist[v][:]
    for i in range(n):
        to_u = column_u[i]
        if to_u == _INF:
            continue
        row = dist[i]
        base = to_u + weight
        for j in range(n):
            from_v = row_v[j]
            if from_v == _INF:
                continue
            candidate = base + from_v
            if candidate < row[j]:
                log.append((i, j, row[j]))
                row[j] = candidate


def _solve_minimum_group(active_legs, base_dist, n):
    """Exact minimum-cost guaranteeing group with lex name-tuple tie-break.

    Each active leg adds one strict-below-threshold constraint arc.  A group
    guarantees the threshold exactly when the base constraint graph plus its
    arcs contains a negative cycle.  A branch-and-bound DFS over the at most 24
    legs maintains the all-pairs closure incrementally; a dominance-aware
    greedy supplies a tight initial best so cost pruning removes most of the
    subset tree.  Costs are positive, so a triggering inclusion needs no
    include-superset exploration while its exclude branch is still searched for
    equal-cost lexicographic alternatives.
    """
    ordered = sorted(active_legs, key=lambda leg: (leg['cost'], leg['name']))

    seed_cost, seed_group, _seed_dist = _greedy_seed(ordered, base_dist, n)
    best_cost = seed_cost
    best_group = seed_group
    best_key = (best_cost, best_group)

    chosen = []

    def search(index, spent, dist):
        nonlocal best_cost, best_group, best_key
        if spent >= best_cost or index == len(ordered):
            return
        leg = ordered[index]
        u, v, weight = leg['u'], leg['v'], leg['w']
        include_cost = spent + leg['cost']

        # Including this arc: any new negative cycle must use it, and the
        # tightest return path in the current closure is dist[v][u].
        if weight + dist[v][u] < 0:
            group = tuple(sorted(chosen + [leg['name']]))
            key = (include_cost, group)
            if key < best_key:
                best_key = key
                best_cost = include_cost
                best_group = group
        elif include_cost < best_cost and weight < dist[u][v]:
            # Non-triggering arc that actually tightens the closure and is still
            # cheaper than the incumbent: fold it in, explore include-supersets,
            # then undo.  An arc with weight >= dist[u][v] is dominated by an
            # existing path (and stays dominated as more arcs are added);
            # selecting it cannot create a contradiction and only raises cost,
            # so its include branch is equivalent to the exclude branch with a
            # cheaper group.
            log = []
            _apply_arc_logged(dist, u, v, weight, n, log)
            chosen.append(leg['name'])
            search(index + 1, include_cost, dist)
            chosen.pop()
            for i, j, old_value in log:
                dist[i][j] = old_value

        # Exclude this leg and continue with the same closure.
        search(index + 1, spent, dist)

    search(0, 0, base_dist)
    return best_cost, best_group


def diagnose(observations, legs, *, threshold, budget):
    """Diagnose which investigation legs guarantee a threshold exceedance.

    Returns a dict with keys ``state`` (``proved`` / ``over_budget`` /
    ``indeterminate`` / ``inconsistent``), ``bounds``, ``selected``, ``cost``
    and ``alignment``.
    """
    obs = _validate_observations(observations)
    leg_specs = _validate_legs(legs, obs)
    threshold = _plain_int(threshold, 'threshold', low=1, high=MAX_CLOCK)
    budget = _plain_int(budget, 'budget', low=0, high=MAX_BUDGET)

    complete = {ex: rec for ex, rec in obs.items()
                if rec['state'] == STATE_COMPLETE}

    domain_names = sorted({
        name
        for rec in complete.values()
        for name in (rec['caller_domain'], rec['server_domain'])
    })
    index = {name: i for i, name in enumerate(domain_names)}
    n = len(domain_names)

    # Base difference constraints from every complete exchange:
    #   a0 + off[C] <= b1 + off[S]  ->  off[S] - off[C] >= a0 - b1
    #   b2 + off[S] <= a3 + off[C]  ->  off[S] - off[C] <= a3 - b2
    base = [[_INF] * n for _ in range(n)]
    for i in range(n):
        base[i][i] = 0
    component_edges = []
    base_arcs = []

    for exchange, rec in complete.items():
        c = index[rec['caller_domain']]
        s = index[rec['server_domain']]
        a0, a3 = rec['a0'], rec['a3']
        b1, b2 = rec['b1'], rec['b2']
        component_edges.append((c, s))
        # off[S] - off[C] <= a3 - b2
        upper = a3 - b2
        if upper < base[c][s]:
            base[c][s] = upper
        base_arcs.append((c, s, upper))
        # off[C] - off[S] <= b1 - a0
        lower_arc = b1 - a0
        if lower_arc < base[s][c]:
            base[s][c] = lower_arc
        base_arcs.append((s, c, lower_arc))

    base_dist = _floyd([row[:] for row in base])
    if _has_negative_cycle(base_dist):
        return {'state': 'inconsistent', 'bounds': {},
                'selected': (), 'cost': None, 'alignment': None}

    # Exact per-leg bounds over ALL jointly feasible alignments and the
    # threshold arc that encodes "this leg stays strictly below threshold".
    candidate = []
    bounds = {}
    for spec in leg_specs:
        rec = complete[spec['exchange']]
        c = index[rec['caller_domain']]
        s = index[rec['server_domain']]
        a0, a3 = rec['a0'], rec['a3']
        b1, b2 = rec['b1'], rec['b2']
        if spec['direction'] == 'request':
            constant = b1 - a0
            u, v = c, s
            low = constant - base_dist[s][c]
            high = constant + base_dist[c][s]
        else:
            constant = a3 - b2
            u, v = s, c
            low = constant - base_dist[c][s]
            high = constant + base_dist[s][c]
        bounds[spec['name']] = (low, high)
        # value < threshold with integer values  <=>  value <= threshold - 1
        weight = threshold - 1 - constant
        candidate.append({
            'name': spec['name'], 'cost': spec['cost'],
            'exchange': spec['exchange'], 'direction': spec['direction'],
            'constant': constant, 'u': u, 'v': v, 'w': weight,
            'low': low, 'high': high,
        })

    # Does ONE common feasible alignment keep every candidate below threshold?
    augmented = [row[:] for row in base]
    all_arcs = list(base_arcs)
    for leg in candidate:
        u, v, w = leg['u'], leg['v'], leg['w']
        if w < augmented[u][v]:
            augmented[u][v] = w
        all_arcs.append((u, v, w))
    augmented_dist = _floyd([row[:] for row in augmented])

    if not _has_negative_cycle(augmented_dist):
        offset = _bellman_assignment(all_arcs, n)
        components = _components(n, component_edges)
        alignment = {}
        for members in components:
            root = min(members, key=lambda i: domain_names[i])
            shift = offset[root]
            for member in members:
                alignment[domain_names[member]] = offset[member] - shift

        # Defensive verification of the witness against every constraint.
        for rec in complete.values():
            oc = alignment[rec['caller_domain']]
            os_ = alignment[rec['server_domain']]
            if rec['a0'] + oc > rec['b1'] + os_:
                raise RuntimeError('alignment violates request ordering')
            if rec['b2'] + os_ > rec['a3'] + oc:
                raise RuntimeError('alignment violates response ordering')
        for leg in candidate:
            rec = complete[leg['exchange']]
            oc = alignment[rec['caller_domain']]
            os_ = alignment[rec['server_domain']]
            if leg['direction'] == 'request':
                value = leg['constant'] + (os_ - oc)
            else:
                value = leg['constant'] + (oc - os_)
            if value >= threshold:
                raise RuntimeError('alignment does not keep a candidate below threshold')

        return {'state': 'indeterminate',
                'bounds': bounds, 'selected': (), 'cost': None,
                'alignment': dict(sorted(alignment.items()))}

    # The full candidate set guarantees the threshold: find the minimum-cost
    # subset whose threshold arcs contradict the calibration constraints.
    active = [leg for leg in candidate if leg['high'] >= threshold]
    min_cost, min_group = _solve_minimum_group(active, base_dist, n)

    if min_cost <= budget:
        return {'state': 'proved', 'bounds': bounds,
                'selected': min_group, 'cost': min_cost, 'alignment': None}
    return {'state': 'over_budget', 'bounds': bounds,
            'selected': (), 'cost': min_cost, 'alignment': None}


# ---------------------------------------------------------------------------
# Incident evidence selection and cross-trace recurrence
# ---------------------------------------------------------------------------

#: Service names in evidence rows are 1-64 ASCII letters/digits/_-.
SERVICE_RE = re.compile(r'[A-Za-z0-9_-]{1,64}\Z')
TRACE_RE = re.compile(r'[0-9a-f]{32}\Z')
SPAN_RE = re.compile(r'[0-9a-f]{16}\Z')

MAX_SOURCES = 8
MAX_TARGETS = 10
MAX_SOURCE_ROWS = 4096
MAX_MERGED_SPANS = 4096
MAX_EVIDENCE_BUDGET = 1048576

MAX_PATTERN_ROWS = 64
MAX_PATTERN_ROOTS = 8


def _row_size(span, parent, service, status):
    """Byte size of one evidence line in the prescribed serialization."""
    return len(json.dumps([span, parent, service, status],
                          ensure_ascii=True, separators=(',', ':')).encode('ascii')
               + b'\n')


def _valid_service(value):
    return isinstance(value, str) and SERVICE_RE.fullmatch(value) is not None


def _merge_trace_sources(trace, sources):
    """Read and merge ``sources`` for one trace.

    Returns ``(spans, conflict)`` where ``spans`` maps span id to
    ``(parent, service, status)`` and ``conflict`` is ``True`` when the
    sources disagree about one span or the merged parent graph has a cycle.
    Raises :class:`ValueError` for malformed arguments or row values.
    """
    if not isinstance(trace, str) or TRACE_RE.fullmatch(trace) is None:
        raise ValueError('invalid trace id')
    if not isinstance(sources, (list, tuple)) or not 1 <= len(sources) <= MAX_SOURCES:
        raise ValueError('sources must contain 1-8 Recorder instances')
    for source in sources:
        if not isinstance(source, Recorder):
            raise ValueError('sources must contain Recorder instances')

    spans = {}
    for source in sources:
        rows = source.trace(trace)
        if len(rows) > MAX_SOURCE_ROWS:
            raise ValueError('a source contains more than 4096 rows for the trace')
        seen = set()
        for row in rows:
            if not isinstance(row, (tuple, list)) or len(row) != 4:
                raise ValueError('each source row must have four fields')
            span, parent, service, status = row
            if not isinstance(span, str) or SPAN_RE.fullmatch(span) is None:
                raise ValueError('invalid span id in source row')
            if parent is not None and (not isinstance(parent, str)
                                       or SPAN_RE.fullmatch(parent) is None):
                raise ValueError('invalid parent id in source row')
            if not _valid_service(service):
                raise ValueError('invalid service name in source row')
            if isinstance(status, bool) or not isinstance(status, int) \
                    or not 100 <= status <= 599:
                raise ValueError('http status in source row must be an integer 100..599')
            if span in seen:
                raise ValueError('a source lists the same span in more than one row')
            seen.add(span)
            content = (parent, service, status)
            if span in spans and spans[span] != content:
                return None, True
            spans[span] = content

    if len(spans) > MAX_MERGED_SPANS:
        raise ValueError('merged sources contain more than 4096 distinct spans')

    # Cycle detection over the merged parent edges (iterative; up to 4096
    # nodes may form a single chain).
    done = set()
    for start in spans:
        if start in done:
            continue
        path = []
        seen = set()
        node = start
        while node is not None and node in spans and node not in done:
            if node in seen:
                return None, True
            seen.add(node)
            path.append(node)
            node = spans[node][0]
        done.update(path)
    return spans, False


def _usable_forest(spans):
    """Keep only spans whose whole ancestor chain is present (no missing parent).

    Returns ``(usable, children)`` where ``usable`` is a set of span ids and
    ``children`` maps each usable span to its usable children.
    """
    usable = set()
    memo = {}
    for start in spans:
        if start in memo:
            continue
        path = []
        node = start
        while True:
            if node is None:
                result = True
                break
            if node not in spans:
                result = False
                break
            if node in memo:
                result = memo[node]
                break
            path.append(node)
            node = spans[node][0]
        for member in reversed(path):
            memo[member] = result
            if result:
                usable.add(member)

    children = {span_id: [] for span_id in usable}
    for span_id in usable:
        parent = spans[span_id][0]
        if parent is not None:
            children[parent].append(span_id)
    return usable, children


def pack_trace(trace, sources, targets, *, budget_bytes):
    """Select the minimum-size ancestor-closed evidence pack for ``targets``.

    See the module README for the full contract.  Returns a dict with
    ``state`` (``ready`` / ``over_budget`` / ``unavailable`` /
    ``source_conflict``), ``size`` and ``rows``.
    """
    if not isinstance(targets, (list, tuple)) or not 1 <= len(targets) <= MAX_TARGETS:
        raise ValueError('targets must contain 1-10 distinct (service, status) pairs')
    target_set = set()
    for target in targets:
        if not isinstance(target, (tuple, list)) or len(target) != 2:
            raise ValueError('each target must be a (service, status) pair')
        service, status = target
        if not _valid_service(service):
            raise ValueError('invalid service name in target')
        if isinstance(status, bool) or not isinstance(status, int) \
                or not 100 <= status <= 599:
            raise ValueError('target status must be an integer 100..599')
        pair = (service, status)
        if pair in target_set:
            raise ValueError('targets must be distinct')
        target_set.add(pair)
    budget_bytes = _plain_int(budget_bytes, 'budget_bytes',
                              low=0, high=MAX_EVIDENCE_BUDGET)

    spans, conflict = _merge_trace_sources(trace, sources)
    if conflict:
        return {'state': 'source_conflict', 'size': None, 'rows': ()}

    usable, children = _usable_forest(spans)
    target_index = {pair: bit for bit, pair in enumerate(sorted(target_set))}
    full_mask = (1 << len(target_set)) - 1

    # Every target needs at least one usable row matching it exactly.
    covered = 0
    for span_id in usable:
        _, service, status = spans[span_id]
        bit = target_index.get((service, status))
        if bit is not None:
            covered |= 1 << bit
    if covered != full_mask:
        return {'state': 'unavailable', 'size': None, 'rows': ()}

    # Tree DP over every root of the usable forest.  Each node stores the
    # minimum byte cost of an ancestor-closed selection inside its subtree
    # covering each target mask, plus the lexicographically smallest span-id
    # set (bitmask over the global span order) among equal-cost selections.
    ordered = sorted(usable)
    order = {span_id: i for i, span_id in enumerate(ordered)}
    bit_of = {span_id: 1 << order[span_id] for span_id in ordered}
    weight = {span_id: _row_size(span_id, *spans[span_id]) for span_id in ordered}
    label_bit = {}
    for span_id in ordered:
        _, service, status = spans[span_id]
        bit = target_index.get((service, status))
        if bit is not None:
            label_bit[span_id] = 1 << bit

    # Iterative postorder so deep trees do not rely on recursion limits.
    roots = sorted((span_id for span_id in ordered
                    if spans[span_id][0] is None),
                   key=order.get)
    postorder = []
    for root in roots:
        stack = [(root, False)]
        while stack:
            node, expanded = stack.pop()
            if expanded:
                postorder.append(node)
                continue
            stack.append((node, True))
            for child in sorted(children[node], key=order.get, reverse=True):
                stack.append((child, False))

    def better(cand_cost, cand_chosen, incumbent):
        """Minimum cost, then lexicographically smallest sorted span tuple.

        For equal-size span sets the smallest id-mask wins; span sets of
        different sizes are compared by count first (the shorter tuple is a
        prefix of, hence smaller than, every longer tuple).
        """
        if incumbent is None:
            return True
        old_cost, old_chosen = incumbent
        if cand_cost != old_cost:
            return cand_cost < old_cost
        if bin(cand_chosen).count('1') != bin(old_chosen).count('1'):
            return bin(cand_chosen).count('1') < bin(old_chosen).count('1')
        return cand_chosen < old_chosen

    dp = {}
    for node in postorder:
        own = label_bit.get(node, 0)
        # Inclusion selection: node itself is paid for.  For each child we may
        # either take nothing from its subtree or one of its inclusion states;
        # a non-empty child selection is legal only because node is included.
        included = {own: (weight[node], bit_of[node])}
        for child in children[node]:
            # Only genuine inclusion states of the child; mask 0 is the
            # "take nothing" exclusion state and is handled separately.
            child_included = {mask: value for mask, value in dp[child].items()
                              if mask != 0}
            merged = {}
            for mask_a, (cost_a, chosen_a) in included.items():
                # Take nothing from this child.
                incumbent = merged.get(mask_a)
                if better(cost_a, chosen_a, incumbent):
                    merged[mask_a] = (cost_a, chosen_a)
                # Take an inclusion state from this child.
                for mask_b, (cost_b, chosen_b) in child_included.items():
                    mask = mask_a | mask_b
                    cand_cost = cost_a + cost_b
                    cand_chosen = chosen_a | chosen_b
                    incumbent = merged.get(mask)
                    if better(cand_cost, cand_chosen, incumbent):
                        merged[mask] = (cand_cost, cand_chosen)
            included = merged
        # The only legal exclusion selection for the whole subtree is empty.
        dp[node] = {0: (0, 0), **included}

    # Combine the independent trees.  Each tree is either skipped entirely or
    # contributes one of its inclusion states; keeping the exclusion option
    # separate avoids confusing it with an inclusion state whose target mask
    # happens to be zero (a tree containing no target-labeled spans).
    combined = {0: (0, 0)}
    for root in roots:
        included_states = {mask: value for mask, value in dp[root].items()
                           if mask != 0}
        merged = {}
        for mask_a, (cost_a, chosen_a) in combined.items():
            # Skip this tree.
            incumbent = merged.get(mask_a)
            if better(cost_a, chosen_a, incumbent):
                merged[mask_a] = (cost_a, chosen_a)
            # Take an inclusion state from this tree.
            for mask_b, (cost_b, chosen_b) in included_states.items():
                mask = mask_a | mask_b
                cand_cost = cost_a + cost_b
                cand_chosen = chosen_a | chosen_b
                incumbent = merged.get(mask)
                if better(cand_cost, cand_chosen, incumbent):
                    merged[mask] = (cand_cost, cand_chosen)
        combined = merged

    minimum = combined[full_mask]
    minimum_size, chosen_mask = minimum

    if minimum_size > budget_bytes:
        return {'state': 'over_budget', 'size': minimum_size, 'rows': ()}

    selected = tuple(span_id for i, span_id in enumerate(ordered)
                     if chosen_mask & (1 << i))
    rows = tuple((span_id,) + spans[span_id] for span_id in selected)
    return {'state': 'ready', 'size': minimum_size, 'rows': rows}


def _validate_pattern(pattern, anchor):
    """Validate a saved evidence forest for recurrence matching."""
    if not isinstance(pattern, (list, tuple)) or not 1 <= len(pattern) <= MAX_PATTERN_ROWS:
        raise ValueError('pattern must contain 1-64 rows')
    nodes = {}
    seen = set()
    for row in pattern:
        if not isinstance(row, (tuple, list)) or len(row) != 4:
            raise ValueError('each pattern row must have four fields')
        span, parent, service, status = row
        if not isinstance(span, str) or SPAN_RE.fullmatch(span) is None:
            raise ValueError('invalid span id in pattern row')
        if parent is not None and (not isinstance(parent, str)
                                   or SPAN_RE.fullmatch(parent) is None):
            raise ValueError('invalid parent id in pattern row')
        if not _valid_service(service):
            raise ValueError('invalid service name in pattern row')
        if isinstance(status, bool) or not isinstance(status, int) \
                or not 100 <= status <= 599:
            raise ValueError('pattern status must be an integer 100..599')
        if span in seen:
            raise ValueError('duplicate span id in pattern')
        seen.add(span)
        nodes[span] = (parent, service, status)

    for span_id, (parent, _service, _status) in nodes.items():
        if parent is not None and parent not in nodes:
            raise ValueError('pattern is not ancestor-closed')

    # Acyclic check and root count (the forest is ancestor-closed already).
    roots = []
    done = set()
    for start in nodes:
        if start in done:
            continue
        path = []
        seen = set()
        node = start
        while node is not None and node not in done:
            if node in seen:
                raise ValueError('pattern contains a parent cycle')
            seen.add(node)
            path.append(node)
            node = nodes[node][0]
        done.update(path)
    for span_id, (parent, _service, _status) in nodes.items():
        if parent is None:
            roots.append(span_id)
    if len(roots) > MAX_PATTERN_ROOTS:
        raise ValueError('pattern contains more than 8 roots')
    if not isinstance(anchor, str) or anchor not in nodes:
        raise ValueError('anchor must be the id of a pattern span')
    return nodes, roots


def find_recurrence(pattern, anchor, trace, sources):
    """Locate the ``anchor`` span of a saved evidence pack in a new trace.

    Returns a dict with ``state`` (``located`` / ``ambiguous`` /
    ``not_repeated`` / ``source_conflict``) and ``candidates``, a sorted tuple
    of new-trace span ids that can play the anchor inside *some* embedding of
    the whole pattern.
    """
    pattern_nodes, pattern_roots = _validate_pattern(pattern, anchor)

    spans, conflict = _merge_trace_sources(trace, sources)
    if conflict:
        return {'state': 'source_conflict', 'candidates': ()}

    usable, children = _usable_forest(spans)

    # Preorder intervals over the new-trace forest let us test ancestor
    # relationships in O(1): u is an ancestor of v iff lo[u] <= lo[v] <= hi[u].
    g_roots = sorted((span_id for span_id in usable
                      if spans[span_id][0] is None))
    interval = {}
    counter = 0
    for root in g_roots:
        stack = [(root, False)]
        while stack:
            node, closing = stack.pop()
            if closing:
                _lo, hi = interval[node]
                interval[node] = (_lo, counter - 1)
                continue
            interval[node] = (counter, None)
            counter += 1
            for child in sorted(children[node], reverse=True):
                stack.append((child, False))
            stack.append((node, True))

    def is_ancestor(ancestor, node):
        lo_a, hi_a = interval[ancestor]
        lo_n, _hi_n = interval[node]
        return lo_a <= lo_n <= hi_a

    # Every g node's full descendant set, computed once via postorder
    # accumulation over the usable forest.
    subtree_nodes = {}
    for root in g_roots:
        post = []
        stack = [(root, False)]
        while stack:
            node, closing = stack.pop()
            if closing:
                post.append(node)
                continue
            stack.append((node, True))
            for child in children[node]:
                stack.append((child, False))
        for node in post:
            members = {node}
            for child in children[node]:
                members |= subtree_nodes[child]
            subtree_nodes[node] = frozenset(members)

    def label(span_id, table):
        return table[span_id][1], table[span_id][2]

    p_children = {span_id: [] for span_id in pattern_nodes}
    for span_id, (parent, _s, _st) in pattern_nodes.items():
        if parent is not None:
            p_children[parent].append(span_id)
    for kids in p_children.values():
        kids.sort()

    def same_label(p_span, g_span):
        return label(p_span, pattern_nodes) == label(g_span, spans)

    @functools.lru_cache(maxsize=None)
    def can_embed(p_node, g_node, fixed_key):
        """Can pattern subtree ``p_node`` inject into g subtree ``g_node``?

        ``fixed_key`` identifies the anchor mapping: fixed pattern nodes on
        the anchor's ancestor chain must land on their prescribed g nodes.
        """
        if not same_label(p_node, g_node):
            return False
        fixed_g = fixed_map.get(fixed_key, {})
        forced = fixed_g.get(p_node)
        if forced is not None and forced != g_node:
            return False
        g_kids = children[g_node]
        needed = p_children[p_node]
        if len(g_kids) < len(needed):
            return False
        # Bipartite matching between pattern children and g children.
        match = {}  # g child -> pattern child currently assigned

        def augment(p_child, tried):
            forced_child = fixed_g.get(p_child)
            if forced_child is not None:
                if forced_child not in g_kids or forced_child in tried:
                    return False
                g_candidates = (forced_child,)
            else:
                g_candidates = g_kids
            for g_child in g_candidates:
                if g_child in tried:
                    continue
                if not same_label(p_child, g_child):
                    continue
                # The subtree must embed before we claim this g child.
                if not can_embed(p_child, g_child, fixed_key):
                    continue
                tried.add(g_child)
                # Free g child, or one whose current pattern child can be
                # reassigned to another g child along an augmenting path.
                if g_child not in match or augment(match[g_child], tried):
                    match[g_child] = p_child
                    return True
            return False

        for p_child in needed:
            if not augment(p_child, set()):
                return False
        return True

    # For every possible anchor landing, the pattern nodes on the anchor's
    # ancestor chain (anchor included) are pinned to the matching-length g
    # ancestor chain ending at that landing.
    anchor_chain = []
    cursor = anchor
    while cursor is not None:
        anchor_chain.append(cursor)
        cursor = pattern_nodes[cursor][0]
    anchor_chain.reverse()  # pattern root of the anchor's tree ... anchor

    anchor_label = label(anchor, pattern_nodes)
    fixed_map = {}
    anchor_trees = {node for node in anchor_chain}
    other_roots = [root for root in pattern_roots
                   if root not in anchor_trees]

    # Feasible g roots for every other pattern tree (independent of anchor).
    # For each feasible root, record the full set of g nodes the embedding's
    # subtree occupies, so distinct pattern trees can be checked for disjoint,
    # non-ancestor-related branches rather than merely distinct root positions.
    free_root_options = {}
    for root in other_roots:
        options = tuple((g_node, subtree_nodes[g_node])
                        for g_node in usable
                        if can_embed(root, g_node, -1))
        if not options:
            return {'state': 'not_repeated', 'candidates': ()}
        free_root_options[root] = options

    def placements_conflict(nodes_a, nodes_b):
        if nodes_a & nodes_b:
            return True
        for ga in nodes_a:
            for gb in nodes_b:
                if is_ancestor(ga, gb) or is_ancestor(gb, ga):
                    return True
        return False

    def place_other_trees(index, occupied_nodes):
        if index == len(other_roots):
            return True
        root = other_roots[index]
        for _g_root, g_nodes in free_root_options[root]:
            if any(placements_conflict(g_nodes, taken)
                   for taken in occupied_nodes):
                continue
            occupied_nodes.append(g_nodes)
            if place_other_trees(index + 1, occupied_nodes):
                return True
            occupied_nodes.pop()
        return False

    candidates = []
    for g_anchor in sorted(usable):
        if label(g_anchor, spans) != anchor_label:
            continue
        # Build the pinned ancestor chain of equal length.
        chain = []
        cursor = g_anchor
        for _ in range(len(anchor_chain) - 1):
            cursor = spans[cursor][0]
            if cursor is None or cursor not in usable:
                break
            chain.append(cursor)
        else:
            chain.reverse()
            fixed = {p_node: g_node
                     for p_node, g_node in zip(anchor_chain[:-1], chain)}
            fixed[anchor] = g_anchor
            fixed_key = len(fixed_map)
            fixed_map[fixed_key] = fixed
            anchor_tree_root = anchor_chain[0]
            anchor_g_root = chain[0] if chain else g_anchor
            if not can_embed(anchor_tree_root, anchor_g_root, fixed_key):
                continue
            anchor_nodes = subtree_nodes[anchor_g_root]
            if place_other_trees(0, [anchor_nodes]):
                candidates.append(g_anchor)

    if not candidates:
        return {'state': 'not_repeated', 'candidates': ()}
    state = 'located' if len(candidates) == 1 else 'ambiguous'
    return {'state': state, 'candidates': tuple(candidates)}


# ---------------------------------------------------------------------------
# BatchGateway: coalesce independent requests into optimal POST /batch calls
# ---------------------------------------------------------------------------

#: request_id / tenant identifier rule (1-16 ASCII letters/digits/_/-).
BATCH_ID_RE = re.compile(r'[A-Za-z0-9_-]{1,16}\Z')
#: path: a leading '/' followed by 1-32 path characters.
BATCH_PATH_RE = re.compile(r'\A/[A-Za-z0-9_/\-]{1,32}\Z')

BATCH_MAX_REGISTERED_IDS = 256
BATCH_MAX_TENANTS = 8
BATCH_MAX_CANDIDATES_PER_TENANT = 12
BATCH_MAX_ITEMS_PER_CALL = 3
BATCH_BODY_LIMIT = 192
BATCH_PAYLOAD_LIMIT = 512
BATCH_RESPONSE_LIMIT = 2048

BATCH_HTTP_SERVICE = 'batch-http'
BATCH_GATEWAY_SERVICE = 'batch-gateway'

BATCH_STATE_QUEUED = 'queued'
BATCH_STATE_SENT = 'sent'
BATCH_STATE_EXPIRED = 'expired'
BATCH_STATE_REJECTED_QUOTA = 'rejected_quota'
BATCH_STATE_CANCELLED = 'cancelled'
BATCH_STATE_DONE = 'done'
BATCH_STATE_MISSING_RESULT = 'missing_result'
BATCH_STATE_TRANSPORT_ERROR = 'transport_error'

#: Logical-span status for the local terminal outcomes without an application
#: status.  ``done`` uses the real item status instead.
BATCH_LOCAL_STATUS = {
    BATCH_STATE_EXPIRED: 408,
    BATCH_STATE_CANCELLED: 499,
    BATCH_STATE_REJECTED_QUOTA: 429,
    BATCH_STATE_MISSING_RESULT: 502,
    BATCH_STATE_TRANSPORT_ERROR: 502,
}


def _batch_identifier(value):
    return isinstance(value, str) and BATCH_ID_RE.fullmatch(value) is not None


class _BatchItem:
    """One registered logical request and its terminal bookkeeping."""

    __slots__ = ('request_id', 'tenant', 'path', 'body', 'deadline_ns',
                 'context', 'traceparent', 'state', 'batch_id',
                 'status', 'result_body')

    def __init__(self, request_id, tenant, path, body, deadline_ns, context):
        self.request_id = request_id
        self.tenant = tenant
        self.path = path
        self.body = body
        self.deadline_ns = deadline_ns
        self.context = context
        self.traceparent = context.header()
        self.state = BATCH_STATE_QUEUED
        self.batch_id = None
        self.status = None
        self.result_body = None


class _Batch:
    """One planned (and possibly in-flight) physical POST /batch."""

    __slots__ = ('batch_id', 'context', 'traceparent', 'tenant',
                 'payload', 'members')

    def __init__(self, batch_id, context, tenant, payload, members):
        self.batch_id = batch_id
        self.context = context
        self.traceparent = context.header()
        self.tenant = tenant
        self.payload = payload
        # Tuple of _BatchItem in ascending request_id order.
        self.members = members


class BatchGateway:
    """Coalesce submitted requests into minimum, size-bounded batches.

    All public methods are thread-safe.  :meth:`flush` claims the items queued
    at the start of the call, plans the optimal per-tenant partition, marks the
    claimed items ``sent`` with their physical batch id, performs every batch
    HTTP call (concurrently within the round) and only returns once the whole
    round has reached a terminal state.  Items submitted while a round is in
    flight are claimed by a later :meth:`flush`.
    """

    def __init__(self, recorder, host, port, *, clock=None):
        if not isinstance(recorder, Recorder):
            raise ValueError('recorder must be a Recorder instance')
        if not isinstance(host, str) or not host:
            raise ValueError('host must be a non-empty string')
        if isinstance(port, bool) or not isinstance(port, int) \
                or not 1 <= port <= 65535:
            raise ValueError('port must be an integer in 1..65535')
        if clock is None:
            clock = time.monotonic_ns
        if not callable(clock):
            raise ValueError('clock must be callable')
        self._recorder = recorder
        self._host = host
        self._port = port
        self._clock = clock
        self._lock = threading.RLock()
        self._items = {}   # request_id -> _BatchItem (every registered id)
        self._batches = {}  # batch_id (physical trace id) -> _Batch
        self._tenants = set()

    # -- validation and serialization ------------------------------------

    def _read_clock(self):
        value = self._clock()
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError('clock must return a non-negative integer')
        return value

    @staticmethod
    def _encode_payload(members):
        """Exact prescribed wire serialization for one batch's members."""
        entries = []
        for item in sorted(members, key=lambda member: member.request_id):
            encoded_body = base64.b64encode(item.body).decode('ascii')
            entries.append({
                'request_id': item.request_id,
                'path': item.path,
                'body': encoded_body,
            })
        text = json.dumps(entries, ensure_ascii=True, separators=(',', ':'))
        return text.encode('ascii')

    # -- submission / cancellation / reads -------------------------------

    def submit(self, request_id, tenant, path, body, *, deadline_ns, parent=None):
        """Register one logical request.

        Returns ``request_id`` on success.  Invalid arguments or a repeated id
        raise :class:`ValueError` and queue nothing.  A legal but already due
        registration is recorded as ``expired``; a live registration beyond the
        per-tenant candidate quota is recorded as ``rejected_quota``.
        """
        if not _batch_identifier(request_id):
            raise ValueError('invalid request_id')
        if not _batch_identifier(tenant):
            raise ValueError('invalid tenant')
        if not isinstance(path, str) or BATCH_PATH_RE.fullmatch(path) is None:
            raise ValueError('invalid path')
        if isinstance(body, (bytes, bytearray, memoryview)):
            body_bytes = bytes(body)
        else:
            raise ValueError('body must be a bytes string')
        if len(body_bytes) > BATCH_BODY_LIMIT:
            raise ValueError('body exceeds 192 bytes')
        if isinstance(deadline_ns, bool) or not isinstance(deadline_ns, int) \
                or deadline_ns < 0:
            raise ValueError('deadline_ns must be a non-negative integer')
        if parent is not None and not isinstance(parent, str):
            raise ValueError('parent must be a Traceparent string or None')
        # Reuses Context.incoming's Traceparent validation and id rules.
        context = Context.incoming(parent)

        with self._lock:
            if request_id in self._items:
                raise ValueError(f'duplicate request_id: {request_id}')
            if len(self._items) >= BATCH_MAX_REGISTERED_IDS:
                raise ValueError('BatchGateway accepts at most 256 registered ids')
            if tenant not in self._tenants and len(self._tenants) >= BATCH_MAX_TENANTS:
                raise ValueError('BatchGateway accepts at most 8 tenants')

            # Exactly one clock read per accepted registration; cap/duplicate
            # rejections above never consume a clock tick.
            now = self._read_clock()
            item = _BatchItem(request_id, tenant, path, body_bytes,
                              deadline_ns, context)

            if now >= deadline_ns:
                item.state = BATCH_STATE_EXPIRED
                self._recorder.finish(
                    context, BATCH_GATEWAY_SERVICE,
                    BATCH_LOCAL_STATUS[BATCH_STATE_EXPIRED])
                self._items[request_id] = item
                self._tenants.add(tenant)
                return request_id

            queued = sum(
                1 for other in self._items.values()
                if other.tenant == tenant
                and other.state == BATCH_STATE_QUEUED)
            if queued >= BATCH_MAX_CANDIDATES_PER_TENANT:
                item.state = BATCH_STATE_REJECTED_QUOTA
                self._recorder.finish(
                    context, BATCH_GATEWAY_SERVICE,
                    BATCH_LOCAL_STATUS[BATCH_STATE_REJECTED_QUOTA])
                self._items[request_id] = item
                self._tenants.add(tenant)
                return request_id

            item.state = BATCH_STATE_QUEUED
            self._items[request_id] = item
            self._tenants.add(tenant)
            return request_id

    def cancel(self, request_id):
        """Cancel a queued item not yet claimed by :meth:`flush`.

        Returns ``True`` for a successful cancellation and for a repeated
        cancellation of an already cancelled id; ``False`` for an unknown id
        or an item in any other state.
        """
        with self._lock:
            item = self._items.get(request_id)
            if item is None:
                return False
            if item.state == BATCH_STATE_CANCELLED:
                return True
            if item.state != BATCH_STATE_QUEUED:
                return False
            item.state = BATCH_STATE_CANCELLED
            # The terminal span is committed before the state becomes visible.
            self._recorder.finish(
                item.context, BATCH_GATEWAY_SERVICE,
                BATCH_LOCAL_STATUS[BATCH_STATE_CANCELLED])
            return True

    def result(self, request_id):
        """Return the result dictionary for ``request_id`` or ``None``."""
        with self._lock:
            item = self._items.get(request_id)
            if item is None:
                return None
            if item.state == BATCH_STATE_DONE:
                status = item.status
                body = item.result_body
            else:
                status = None
                body = None
            return {
                'request_id': item.request_id,
                'tenant': item.tenant,
                'traceparent': item.traceparent,
                'state': item.state,
                'batch_id': item.batch_id,
                'status': status,
                'body': body,
            }

    def batch_links(self, batch_id):
        """Return ``{'traceparent', 'members'}`` for a physical batch.

        ``members`` is the ascending-request_id tuple of
        ``(request_id, logical traceparent)`` pairs.  ``None`` for an unknown
        batch.  The link is available as soon as the batch is planned, before
        its HTTP call is sent.
        """
        with self._lock:
            batch = self._batches.get(batch_id)
            if batch is None:
                return None
            return {
                'traceparent': batch.traceparent,
                'members': tuple(
                    (member.request_id, member.traceparent)
                    for member in batch.members),
            }

    # -- optimal planning per tenant -------------------------------------

    def _plan_tenant(self, items):
        """Plan the optimal batches for one tenant's eligible items.

        ``items`` are sorted by request_id and there are at most 12 candidate
        items per tenant.  Every legal batch holds 1-3 items and serializes to
        at most :data:`BATCH_PAYLOAD_LIMIT` bytes.  The plan first minimizes
        the number of batches and then chooses the lexicographically smallest
        sequence of ascending id tuples (batches sorted by their id tuple).
        """
        n = len(items)
        legal_payload = {}
        for mask in range(1, 1 << n):
            if bin(mask).count('1') > BATCH_MAX_ITEMS_PER_CALL:
                continue
            members = [items[i] for i in range(n) if mask & (1 << i)]
            payload = self._encode_payload(members)
            if len(payload) <= BATCH_PAYLOAD_LIMIT:
                legal_payload[mask] = payload

        full_mask = (1 << n) - 1

        @functools.lru_cache(maxsize=None)
        def minimum_batches(mask):
            if mask == 0:
                return 0
            low_bit = mask & -mask
            companions = mask ^ low_bit
            companion_bits = [i for i in range(n) if companions & (1 << i)]
            best = n + 1
            choices = [()]
            for size in (1, 2):
                choices.extend(itertools.combinations(companion_bits, size))
            for combo in choices:
                batch_mask = low_bit
                for index in combo:
                    batch_mask |= 1 << index
                if batch_mask in legal_payload:
                    candidate = 1 + minimum_batches(mask ^ batch_mask)
                    if candidate < best:
                        best = candidate
            return best

        target = minimum_batches(full_mask)
        best_key = None
        best_masks = None

        def enumerate_optimal(mask, chosen):
            nonlocal best_key, best_masks
            if len(chosen) > target:
                return
            if mask == 0:
                if len(chosen) != target:
                    return
                key = tuple(sorted(
                    tuple(items[i].request_id
                          for i in range(n) if batch_mask & (1 << i))
                    for batch_mask in chosen))
                if best_key is None or key < best_key:
                    best_key = key
                    best_masks = list(chosen)
                return
            # Only partitions that still attain the global minimum count.
            if len(chosen) + minimum_batches(mask) != target:
                return
            low_bit = mask & -mask
            remaining = mask ^ low_bit
            companion_bits = [i for i in range(n) if remaining & (1 << i)]
            choices = [()]
            for size in (1, 2):
                choices.extend(itertools.combinations(companion_bits, size))
            for combo in choices:
                batch_mask = low_bit
                for index in combo:
                    batch_mask |= 1 << index
                if batch_mask in legal_payload:
                    enumerate_optimal(mask ^ batch_mask, chosen + [batch_mask])

        enumerate_optimal(full_mask, [])
        if best_masks is None:  # pragma: no cover - singleton batches always fit
            raise RuntimeError('failed to plan batches')

        def batch_id_tuple(batch_mask):
            return tuple(items[i].request_id
                         for i in range(n) if batch_mask & (1 << i))

        ordered_masks = sorted(best_masks, key=batch_id_tuple)
        plans = []
        for batch_mask in ordered_masks:
            members = tuple(
                items[i] for i in range(n) if batch_mask & (1 << i))
            physical = Context.incoming(None)
            plans.append(_Batch(
                physical.trace, physical, items[0].tenant,
                legal_payload[batch_mask], members))
        return plans

    # -- flush ------------------------------------------------------------

    def flush(self):
        """Claim and process the currently queued items.

        Returns the physical batch ids of this round in the canonical plan
        order (tenants ascending by name, then the lexicographically smallest
        optimal per-tenant batch order).  Items claimed by this call are
        expired once at the claim clock reading, become ``sent`` and can never
        be cancelled or re-claimed; items submitted afterwards belong to a
        later flush.  The call returns after every batch of the round has been
        answered or failed, so terminal results are readable immediately.
        """
        with self._lock:
            now = self._read_clock()
            queued = [item for item in self._items.values()
                      if item.state == BATCH_STATE_QUEUED]
            if not queued:
                return ()

            # Atomic claim: the lock is held across classification, planning
            # and linking, so concurrent cancel/flush cannot touch these
            # items.  Expiry is judged once, at the claim instant.
            expired = [item for item in queued if now >= item.deadline_ns]
            eligible = [item for item in queued if now < item.deadline_ns]

            for item in expired:
                item.state = BATCH_STATE_EXPIRED
                self._recorder.finish(
                    item.context, BATCH_GATEWAY_SERVICE,
                    BATCH_LOCAL_STATUS[BATCH_STATE_EXPIRED])

            by_tenant = {}
            for item in eligible:
                by_tenant.setdefault(item.tenant, []).append(item)

            plan = []
            for tenant in sorted(by_tenant):
                group = sorted(by_tenant[tenant],
                               key=lambda member: member.request_id)
                plan.extend(self._plan_tenant(group))

            for batch in plan:
                self._batches[batch.batch_id] = batch
            for batch in plan:
                for item in batch.members:
                    item.batch_id = batch.batch_id
                    item.state = BATCH_STATE_SENT

        # HTTP calls never hold the gateway lock, so result/submit/cancel keep
        # working while a batch is blocked.  Batches of one round run
        # concurrently; the returned order is the canonical plan order.
        workers = [threading.Thread(target=self._run_batch,
                                    args=(batch,), daemon=True)
                   for batch in plan]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()
        return tuple(batch.batch_id for batch in plan)

    # -- HTTP exchange and response validation ---------------------------

    def _exchange(self, batch):
        """Perform one POST /batch.

        Returns ``(http_status, raw_body)``; ``http_status`` is ``None`` when
        no complete response headers were obtained (network failure).  A body
        read failure after headers keeps the real status and returns
        ``raw_body is None``.
        """
        conn = HTTPConnection(self._host, self._port)
        try:
            headers = {
                'Traceparent': batch.traceparent,
                'X-Batch-Tenant': batch.tenant,
                'Content-Type': 'application/json',
                'Content-Length': str(len(batch.payload)),
            }
            conn.request('POST', '/batch', body=batch.payload, headers=headers)
            response = conn.getresponse()
            status = response.status
            try:
                # One byte beyond the cap lets us detect an oversized body.
                raw = response.read(BATCH_RESPONSE_LIMIT + 1)
            except (OSError, HTTPException):
                return status, None
            return status, raw
        except (OSError, HTTPException):
            return None, None
        finally:
            conn.close()

    @staticmethod
    def _parse_response(raw, batch):
        """Validate the whole batch response before any member sees it.

        Returns ``{request_id: (status, decoded_body)}`` for a fully legal
        array covering a subset of the batch, or ``None`` for any violation.
        """
        if raw is None or len(raw) > BATCH_RESPONSE_LIMIT:
            return None
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            return None
        if not isinstance(data, list):
            return None

        member_set = {member.request_id for member in batch.members}
        mapping = {}
        seen = set()
        for element in data:
            if not isinstance(element, dict):
                return None
            if set(element.keys()) != {'request_id', 'status', 'body'}:
                return None
            request_id = element['request_id']
            status = element['status']
            encoded_body = element['body']
            if not isinstance(request_id, str) or request_id not in member_set:
                return None
            if request_id in seen:
                return None
            seen.add(request_id)
            if isinstance(status, bool) or not isinstance(status, int) \
                    or not 200 <= status <= 599:
                return None
            if not isinstance(encoded_body, str):
                return None
            try:
                decoded = base64.b64decode(encoded_body, validate=True)
            except (binascii.Error, ValueError):
                return None
            if len(decoded) > BATCH_BODY_LIMIT:
                return None
            mapping[request_id] = (status, decoded)
        return mapping

    def _record_spans(self, batch, physical_status, member_outcomes):
        """Commit the physical root span and every logical terminal span."""
        self._recorder.finish(batch.context, BATCH_HTTP_SERVICE,
                              physical_status)
        for item, _state, _status, _body, logical_status in member_outcomes:
            self._recorder.finish(item.context, BATCH_GATEWAY_SERVICE,
                                  logical_status)

    def _publish(self, batch, outcomes, physical_status):
        """Write spans first, then publish all member states atomically."""
        self._record_spans(batch, physical_status, outcomes)
        with self._lock:
            for item, state, status, body, _logical_status in outcomes:
                item.state = state
                item.status = status
                item.result_body = body

    def _fail_batch(self, batch, physical_status):
        outcomes = [
            (item, BATCH_STATE_TRANSPORT_ERROR, None, None,
             BATCH_LOCAL_STATUS[BATCH_STATE_TRANSPORT_ERROR])
            for item in batch.members
        ]
        self._publish(batch, outcomes, physical_status)

    def _run_batch(self, batch):
        """Worker entry point: one real POST, full validation, publication."""
        try:
            http_status, raw = self._exchange(batch)
            if http_status is None:
                # No complete response headers -> physical span uses 502.
                self._fail_batch(batch, 502)
                return
            if http_status != 200:
                # Real backend HTTP status is recorded on the physical span;
                # every member becomes transport_error.
                self._fail_batch(batch, http_status)
                return
            mapping = self._parse_response(raw, batch)
            if mapping is None:
                # Complete 200 headers but an unusable/oversized response.
                self._fail_batch(batch, 200)
                return

            outcomes = []
            for item in batch.members:
                found = mapping.get(item.request_id)
                if found is None:
                    outcomes.append((
                        item, BATCH_STATE_MISSING_RESULT, None, None,
                        BATCH_LOCAL_STATUS[BATCH_STATE_MISSING_RESULT]))
                else:
                    status, body = found
                    outcomes.append((
                        item, BATCH_STATE_DONE, status, body, status))
            self._publish(batch, outcomes, 200)
        except Exception:
            # Defensive last resort: a batch must never leave members stuck
            # in ``sent``.  Use idempotent span writes in case publication
            # partially committed.
            try:
                with self._recorder._db() as db:
                    db.execute(
                        'INSERT OR IGNORE INTO spans VALUES (?,?,?,?,?)',
                        (batch.context.trace, batch.context.span,
                         batch.context.parent, BATCH_HTTP_SERVICE, 502))
                    for item in batch.members:
                        db.execute(
                            'INSERT OR IGNORE INTO spans VALUES (?,?,?,?,?)',
                            (item.context.trace, item.context.span,
                             item.context.parent, BATCH_GATEWAY_SERVICE, 502))
                with self._lock:
                    for item in batch.members:
                        if item.state == BATCH_STATE_SENT:
                            item.state = BATCH_STATE_TRANSPORT_ERROR
            except Exception:
                pass


# ---------------------------------------------------------------------------
# ShardedRecorder: online shard migration with uninterrupted paged reads
# ---------------------------------------------------------------------------

#: Shard names are 1-16 ASCII letters/digits; there are 2-4 distinct shards.
SHARD_NAME_RE = re.compile(r'[A-Za-z0-9]{1,16}\Z')
SHARD_MIN_COUNT = 2
SHARD_MAX_COUNT = 4
SHARD_MAX_TRACES = 32
SHARD_MAX_ROWS = 4096
SHARD_MAX_SCAN_HANDLES = 8
SHARD_MAX_SCAN_USAGE = 128
MOVE_MIN_LIMIT = 1
MOVE_MAX_LIMIT = 128


class _Scan:
    """One immutable ``open_scan`` view of a trace, identified by span ids.

    The set of spans is frozen when the handle is opened.  Row *content* is
    fetched lazily from the anchor shard (or the shared displaced-row stash),
    so a handle that survives a shard switch keeps the exact same view without
    ever holding a full private copy of the trace.
    """

    __slots__ = ('trace', 'span_order', 'position', 'anchor')

    def __init__(self, trace, span_order, anchor):
        self.trace = trace
        # span ids in the same order Recorder.trace uses: (service, span).
        self.span_order = tuple(span_order)
        self.position = 0
        # Shard name whose database currently holds the view's rows.
        self.anchor = anchor


class ShardedRecorder:
    """Span recorder that spreads traces over several SQLite shard files.

    Every trace starts in the ``default`` shard; :meth:`begin_move` /
    :meth:`step_move` copy one trace's original spans to another shard in
    small batches while new spans keep being accepted and long-lived
    :meth:`open_scan` views page across the switch without losing or
    duplicating a row.  Each shard file is an ordinary :class:`Recorder`
    database and can be reopened with :class:`Recorder` for inspection; all
    external writes go through this class.

    The instance is safe to call from multiple threads; all state changes and
    the span-identity bookkeeping are serialized by one lock while the SQLite
    files remain the durable span stores.
    """

    def __init__(self, shards, *, default):
        if not isinstance(shards, Mapping):
            raise ValueError('shards must be a mapping of name to path')
        if not (SHARD_MIN_COUNT <= len(shards) <= SHARD_MAX_COUNT):
            raise ValueError('shards must contain 2-4 named databases')
        names = list(shards)
        if any(not isinstance(name, str) or SHARD_NAME_RE.fullmatch(name) is None
               for name in names):
            raise ValueError('invalid shard name')
        if len(set(names)) != len(names):
            raise ValueError('shard names must be distinct')
        paths = [str(path) for path in shards.values()]
        if len(set(paths)) != len(paths):
            raise ValueError('shard paths must be distinct')
        if not isinstance(default, str) or default not in shards:
            raise ValueError('default must name one of the shards')

        self._shards = {}
        for name, path in shards.items():
            # A plain Recorder creates the standard spans table; it is never
            # handed out, so all external writes still pass through here.
            self._shards[name] = Recorder(str(path))
        self._default = default
        self._lock = threading.RLock()
        # trace id -> current owner shard name (created on first finish/move).
        self._owner = {}
        # trace id -> set of span ids already accepted (duplicate guard).
        self._trace_spans = {}
        # trace id -> {'dest', 'spans', 'copied'} for an in-progress move.
        self._moves = {}
        # open handle id -> _Scan
        self._scans = {}
        self._next_scan_id = 1
        # (trace, span) -> full row tuple, shared by every handle that still
        # needs a row displaced from its anchored shard.
        self._stash = {}

    # -- helpers ----------------------------------------------------------

    @contextmanager
    def _connect(self, name):
        # Mirror Recorder._db: the nested ``with db`` commits on success so
        # writes cannot silently roll back when the connection closes.
        with closing(sqlite3.connect(self._shards[name].path, timeout=5)) as db, db:
            yield db

    @staticmethod
    def _valid_context(context):
        if not isinstance(context, Context):
            raise ValueError('context must be a Context instance')
        if TRACE_RE.fullmatch(context.trace) is None or int(context.trace, 16) == 0:
            raise ValueError('invalid trace id')
        if SPAN_RE.fullmatch(context.span) is None or int(context.span, 16) == 0:
            raise ValueError('invalid span id')
        if context.parent is not None and SPAN_RE.fullmatch(context.parent) is None:
            raise ValueError('invalid parent id')
        return context.trace, context.span

    def _check_trace(self, trace):
        if (not isinstance(trace, str) or TRACE_RE.fullmatch(trace) is None
                or int(trace, 16) == 0):
            raise ValueError('invalid trace id')

    def _raw_rows(self, name, trace):
        """All span rows for ``trace`` currently stored in one shard."""
        with self._connect(name) as db:
            return tuple(db.execute(
                'SELECT span,parent,service,status FROM spans WHERE trace=? '
                'ORDER BY service,span', (trace,)))

    def _fetch_page(self, scan, wanted):
        """Fetch the rows for ``wanted`` span ids from anchor shard + stash."""
        if not wanted:
            return ()
        placeholders = ','.join('?' for _ in wanted)
        with self._connect(scan.anchor) as db:
            rows = tuple(db.execute(
                f'SELECT span,parent,service,status FROM spans '
                f'WHERE trace=? AND span IN ({placeholders})',
                (scan.trace, *wanted)))
        found = {row[0]: row for row in rows}
        ordered = []
        for span in wanted:
            row = found.get(span)
            if row is None:
                row = self._stash.get((scan.trace, span))
            if row is None:
                raise RuntimeError('scan row vanished during shard migration')
            ordered.append(tuple(row))
        return tuple(ordered)

    # -- recorder surface used by handler() -------------------------------

    def finish(self, context, service, status):
        """Record one span, routed to the trace's current shard.

        While a migration is in progress new spans go straight to the
        destination shard, so migration rounds never chase newly added rows.
        Duplicate ``(trace, span)`` pairs and invalid values raise
        :class:`ValueError` before any row is written.
        """
        trace, span = self._valid_context(context)
        if not _valid_service(service):
            raise ValueError('invalid service name')
        if isinstance(status, bool) or not isinstance(status, int) \
                or not 100 <= status <= 599:
            raise ValueError('http status must be an integer 100..599')

        with self._lock:
            known = trace in self._trace_spans
            if not known:
                if len(self._trace_spans) >= SHARD_MAX_TRACES:
                    raise ValueError('recorder supports at most 32 traces')
                self._trace_spans[trace] = set()
                self._owner[trace] = self._default
            spans = self._trace_spans[trace]
            if span in spans:
                raise ValueError(f'duplicate span for trace: {span}')
            if len(spans) >= SHARD_MAX_ROWS:
                raise ValueError('a trace accepts at most 4096 spans')

            move = self._moves.get(trace)
            target = move['dest'] if move is not None else self._owner[trace]
            with self._connect(target) as db:
                db.execute('INSERT INTO spans VALUES (?,?,?,?,?)',
                           (trace, span, context.parent, service, status))
            spans.add(span)

    def trace(self, trace):
        """Return every recorded row of ``trace`` in ``(service, span)`` order.

        Reads the current owner and, during a migration, both involved shards,
        de-duplicating by span id so no span ever appears twice.
        """
        self._check_trace(trace)
        with self._lock:
            owner = self._owner.get(trace, self._default)
            move = self._moves.get(trace)
            names = [owner]
            if move is not None and move['dest'] != owner:
                names.append(move['dest'])
            by_span = {}
            for name in names:
                for row in self._raw_rows(name, trace):
                    by_span.setdefault(row[0], row)
        return tuple(sorted(by_span.values(), key=lambda row: (row[2], row[0])))

    # -- online migration --------------------------------------------------

    def begin_move(self, trace_id, dest):
        """Start moving ``trace_id`` to the ``dest`` shard.

        Returns the number of spans the trace has at move start (including
        zero for an empty trace).  Only those pre-existing spans are ever
        counted as migration work; spans arriving later route to ``dest``
        directly.
        """
        self._check_trace(trace_id)
        if not isinstance(dest, str) or dest not in self._shards:
            raise ValueError('destination must name one of the shards')
        with self._lock:
            if trace_id not in self._trace_spans:
                if len(self._trace_spans) >= SHARD_MAX_TRACES:
                    raise ValueError('recorder supports at most 32 traces')
                self._trace_spans[trace_id] = set()
                self._owner[trace_id] = self._default
            if trace_id in self._moves:
                raise ValueError('trace already has a migration in progress')
            current = self._owner[trace_id]
            if dest == current:
                raise ValueError('destination must differ from the current shard')
            rows = self._raw_rows(current, trace_id)
            self._moves[trace_id] = {
                'dest': dest,
                'spans': rows,
                'copied': 0,
            }
            return len(rows)

    def step_move(self, trace_id, limit):
        """Copy up to ``limit`` pre-existing spans in one migration round.

        Returns ``(copied, remaining, owner)`` where ``remaining`` counts only
        the spans that existed when :meth:`begin_move` ran and are not yet
        copied.  The round that copies the last original span performs the
        cut-over: the new shard then holds every span recorded so far (one row
        each), the old shard keeps no row for the trace, open scans are
        re-anchored and the returned ``owner`` is the new shard name.
        """
        self._check_trace(trace_id)
        if isinstance(limit, bool) or not isinstance(limit, int) \
                or not MOVE_MIN_LIMIT <= limit <= MOVE_MAX_LIMIT:
            raise ValueError('limit must be an integer in 1..128')
        with self._lock:
            move = self._moves.get(trace_id)
            if move is None:
                raise ValueError('trace has no migration in progress')
            source = self._owner[trace_id]
            dest = move['dest']
            total = len(move['spans'])
            start = move['copied']
            remaining = total - start
            if remaining == 0:
                # Empty-trace move: cut over immediately on the first step.
                batch = ()
            else:
                take = min(limit, remaining)
                batch = move['spans'][start:start + take]

            # The cut-over round is the one that copies the last pre-existing
            # span (or the first step of an empty-trace move).  On it, handles
            # are re-anchored to the new shard and read everything there, so
            # nothing has to be stashed.
            cut_over = move['copied'] + len(batch) == total
            stash_needed = set()
            if not cut_over:
                batch_spans = {row[0] for row in batch}
                for scan in self._scans.values():
                    if scan.trace == trace_id and scan.anchor == source:
                        stash_needed.update(
                            span for span in scan.span_order
                            if span in batch_spans
                            and (trace_id, span) not in self._stash)
                if len(self._stash) + len(stash_needed) > SHARD_MAX_SCAN_USAGE:
                    raise ValueError(
                        'scan view budget of 128 saved rows would be exceeded')

            if batch:
                batch_by_span = {row[0]: row for row in batch}
                with self._connect(dest) as db:
                    db.executemany(
                        'INSERT OR IGNORE INTO spans VALUES (?,?,?,?,?)',
                        tuple((trace_id, row[0], row[1], row[2], row[3])
                              for row in batch))
                for span in stash_needed:
                    self._stash[(trace_id, span)] = batch_by_span[span]
                with self._connect(source) as db:
                    placeholders = ','.join('?' for _ in batch)
                    db.execute(
                        f'DELETE FROM spans WHERE trace=? '
                        f'AND span IN ({placeholders})',
                        (trace_id, *(row[0] for row in batch)))
                move['copied'] = start + len(batch)

            new_remaining = total - move['copied']
            if cut_over:
                self._owner[trace_id] = dest
                del self._moves[trace_id]
                # Every view now reads the destination shard directly; any
                # stash entries for this trace were only needed before this.
                for key in [key for key in self._stash if key[0] == trace_id]:
                    del self._stash[key]
                for scan in self._scans.values():
                    if scan.trace == trace_id and scan.anchor == source:
                        scan.anchor = dest
                owner = dest
            else:
                owner = source
            return len(batch), new_remaining, owner

    # -- stable paged views ------------------------------------------------

    def open_scan(self, trace_id):
        """Open a view of the rows currently recorded for ``trace_id``.

        The span set is frozen at open time; later writes and migrations are
        invisible to the handle.  At most eight handles may be open at once.
        """
        self._check_trace(trace_id)
        with self._lock:
            if len(self._scans) >= SHARD_MAX_SCAN_HANDLES:
                raise ValueError('at most 8 scan handles may be open at once')
            rows = self.trace(trace_id)
            span_order = tuple(row[0] for row in rows)
            move = self._moves.get(trace_id)
            if move is not None:
                # A view opened mid-migration anchors on the old shard; rows
                # already copied out of it are displaced into the stash.
                anchor = self._owner[trace_id]
                present = {row[0] for row in self._raw_rows(anchor, trace_id)}
                missing = tuple(row for row in rows if row[0] not in present)
                extra = [key for key in ((trace_id, row[0]) for row in missing)
                         if key not in self._stash]
                if len(self._stash) + len(extra) > SHARD_MAX_SCAN_USAGE:
                    raise ValueError(
                        'scan view budget of 128 saved rows would be exceeded')
                for row in missing:
                    self._stash.setdefault((trace_id, row[0]), tuple(row))
            else:
                anchor = self._owner.get(trace_id, self._default)
            handle = self._next_scan_id
            self._next_scan_id += 1
            self._scans[handle] = _Scan(trace_id, span_order, anchor)
            return handle

    def read_scan(self, handle, limit):
        """Return the next ``limit`` rows of one open scan view.

        Rows keep the exact ordering of :meth:`trace`; the empty tuple marks
        the end of the view.  Pages remain exact across a shard switch because
        the handle is re-anchored and displaced rows are shared in the stash.
        """
        if isinstance(handle, bool) or not isinstance(handle, int):
            raise ValueError('invalid scan handle')
        if isinstance(limit, bool) or not isinstance(limit, int) \
                or not MOVE_MIN_LIMIT <= limit <= MOVE_MAX_LIMIT:
            raise ValueError('limit must be an integer in 1..128')
        with self._lock:
            scan = self._scans.get(handle)
            if scan is None:
                raise ValueError('invalid or closed scan handle')
            start = scan.position
            if start >= len(scan.span_order):
                return ()
            end = min(start + limit, len(scan.span_order))
            wanted = scan.span_order[start:end]
            page = self._fetch_page(scan, wanted)
            scan.position = end
            return page

    def close_scan(self, handle):
        """Close a scan handle and release stash rows no longer needed."""
        if isinstance(handle, bool) or not isinstance(handle, int):
            raise ValueError('invalid scan handle')
        with self._lock:
            scan = self._scans.pop(handle, None)
            if scan is None:
                raise ValueError('invalid or closed scan handle')
            # A stashed row stays live while any remaining open handle's
            # frozen view still contains it; ignoring anchors only ever keeps
            # an entry a little longer, never frees one too early.
            referenced = set()
            for other in self._scans.values():
                referenced.update(
                    (other.trace, span) for span in other.span_order)
            for key in [key for key in self._stash
                        if key[0] == scan.trace and key not in referenced]:
                del self._stash[key]

    def scan_usage(self):
        """Number of full span rows additionally saved for open handles.

        Every displaced row is held in one shared stash entry regardless of
        how many handles need it, and rows still present in an original shard
        are never counted.  The total never exceeds 128.
        """
        with self._lock:
            return len(self._stash)


# ---------------------------------------------------------------------------
# RangeReader: version-pinned, coalesced byte-range observation reads
# ---------------------------------------------------------------------------

#: A range path is one leading slash followed by at most 63 allowed chars,
#: giving the prescribed total length of 1..64 ASCII characters.
RANGE_PATH_RE = re.compile(r'\A/[A-Za-z0-9_/\-]{0,63}\Z')
RANGE_DECIMAL_RE = re.compile(r'\A[0-9]+\Z')
RANGE_CONTENT_RANGE_RE = re.compile(r'\Abytes ([0-9]+)-([0-9]+)/([0-9]+)\Z')

RANGE_BLOCK_SIZE = 1024
RANGE_MAX_READ_LENGTH = 4096
RANGE_MAX_OPEN_HANDLES = 16
RANGE_MAX_CONCURRENT_READS = 8
RANGE_CACHE_LIMIT = 4096
RANGE_MIN_OBJECT_SIZE = 1
RANGE_MAX_OBJECT_SIZE = 1048576

RANGE_READY = 'ready'
RANGE_CHANGED = 'changed'
RANGE_UNAVAILABLE = 'unavailable'


class _RangeHandle:
    """One version-pinned handle returned by :meth:`RangeReader.open`."""

    __slots__ = ('handle_id', 'key', 'path', 'etag', 'size', 'active_reads')

    def __init__(self, handle_id, path):
        self.handle_id = handle_id
        # (path, strong ETag wire value, total object length) identifies the
        # version whose verified blocks and in-flight ranges are shared.
        self.key = None
        self.path = path
        self.etag = None
        self.size = None
        self.active_reads = 0


class _RangeFlight:
    """One 1024-byte-block GET shared by every reader needing its bytes."""

    __slots__ = ('cache_key', 'version_key', 'path', 'etag', 'size',
                 'start', 'end', 'context', 'done', 'state', 'data')

    def __init__(self, cache_key, version_key, path, etag, size,
                 start, end, context):
        self.cache_key = cache_key
        self.version_key = version_key
        self.path = path
        self.etag = etag
        self.size = size
        self.start = start
        # Exclusive end offset of the requested block.
        self.end = end
        self.context = context
        self.done = threading.Event()
        self.state = None
        self.data = None


class RangeReader:
    """Read small byte ranges from a trusted loopback HTTP observation store.

    An ``open`` HEAD pins one object version through its strong ETag and
    ``Content-Length``.  Reads are split on the zero-based 1024-byte block
    grid.  Identical version keys share verified blocks and in-flight GETs;
    each physical GET carries the Traceparent of one reader that demanded the
    block.  The retained verified cache is bounded to 4096 bytes.
    """

    def __init__(self, host, port):
        if not isinstance(host, str) or not host:
            raise ValueError('host must be a non-empty string')
        if isinstance(port, bool) or not isinstance(port, int) \
                or not 1 <= port <= 65535:
            raise ValueError('port must be an integer in 1..65535')
        self._host = host
        self._port = port
        self._lock = threading.RLock()
        # handle id -> _RangeHandle
        self._handles = {}
        self._next_handle_id = 1
        self._active_reads = 0
        # cache key (version key, block start) -> verified block bytes.
        # Dict insertion order is the LRU order: hits are moved to the end.
        self._cache = {}
        self._cache_bytes = 0
        # cache key -> _RangeFlight for GETs whose response has not settled.
        self._flights = {}

    # -- validation --------------------------------------------------------

    @staticmethod
    def _validate_path(path):
        if not isinstance(path, str) or not 1 <= len(path) <= 64 \
                or RANGE_PATH_RE.fullmatch(path) is None:
            raise ValueError('invalid range path')

    @staticmethod
    def _validate_context(context):
        # The caller supplies the module's Context value object; its header
        # is emitted verbatim on every physical HEAD/GET.
        if not isinstance(context, Context):
            raise ValueError('context must be a Context instance')

    @staticmethod
    def _validate_handle(handle):
        if isinstance(handle, bool) or not isinstance(handle, int):
            raise ValueError('invalid range handle')

    @staticmethod
    def _strong_etag(value):
        # A strong validator is a quoted entity-tag; the weak form starts
        # with ``W/`` and therefore does not begin with a quote.
        return (isinstance(value, str) and len(value) >= 2
                and value[0] == '"' and value[-1] == '"'
                and not value.startswith('W/'))

    # -- opening and closing ----------------------------------------------

    def open(self, path, context):
        """Pin the current object version with one validated HEAD.

        Returns an opaque integer handle.  Any absence of a valid HTTP 200,
        Content-Length in 1..1048576 or quoted strong ETag raises OSError.
        """
        self._validate_path(path)
        self._validate_context(context)

        with self._lock:
            if len(self._handles) >= RANGE_MAX_OPEN_HANDLES:
                raise ValueError('at most 16 range handles may be open')
            handle_id = self._next_handle_id
            self._next_handle_id += 1
            # Reserve the slot before network I/O so concurrent opens cannot
            # exceed the handle cap.  The id is not visible until success.
            handle = _RangeHandle(handle_id, path)
            self._handles[handle_id] = handle

        try:
            etag, size = self._head(path, context)
        except BaseException:
            with self._lock:
                self._handles.pop(handle_id, None)
            raise

        with self._lock:
            handle.key = (path, etag, size)
            handle.etag = etag
            handle.size = size
        return handle_id

    def _head(self, path, context):
        conn = HTTPConnection(self._host, self._port)
        try:
            conn.request('HEAD', path,
                         headers={'Traceparent': context.header()})
            response = conn.getresponse()
            if response.status != 200:
                raise OSError(f'range source HEAD returned status {response.status}')

            length_values = response.headers.get_all('Content-Length') or []
            if len(length_values) != 1 \
                    or RANGE_DECIMAL_RE.fullmatch(length_values[0].strip()) is None:
                raise OSError('range source HEAD has an invalid Content-Length')
            size = int(length_values[0].strip())
            if not RANGE_MIN_OBJECT_SIZE <= size <= RANGE_MAX_OBJECT_SIZE:
                raise OSError('range object size is outside 1..1048576 bytes')

            etag_values = response.headers.get_all('ETag') or []
            if len(etag_values) != 1:
                raise OSError('range source HEAD must provide exactly one ETag')
            etag = etag_values[0].strip()
            if not self._strong_etag(etag):
                raise OSError('range source HEAD must provide a quoted strong ETag')
            return etag, size
        except OSError:
            raise
        except HTTPException as exc:
            raise OSError('range source HEAD exchange failed') from exc
        finally:
            conn.close()

    def close(self, handle):
        """Close an idle handle.  A handle with an active read is rejected."""
        self._validate_handle(handle)
        with self._lock:
            range_handle = self._handles.get(handle)
            if range_handle is None:
                raise ValueError('invalid or closed range handle')
            if range_handle.active_reads:
                raise ValueError('cannot close a range handle while reading')
            del self._handles[handle]

    # -- cached byte accounting --------------------------------------------

    def cache_bytes(self):
        """Total verified payload bytes currently retained for future reads."""
        with self._lock:
            return self._cache_bytes

    # -- reading -----------------------------------------------------------

    def read(self, handle, start, length, context):
        """Read ``[start, start + length)`` and return ``(state, bytes)``.

        ``state`` is ``'ready'`` on success, ``'changed'`` when the pinned
        version is rejected by a 412 or an ETag-bearing 206 mismatch, and
        ``'unavailable'`` for transport or protocol failures.  A call never
        retries a failed segment and never returns a partial assembly.
        """
        self._validate_handle(handle)
        if isinstance(start, bool) or not isinstance(start, int) or start < 0:
            raise ValueError('start must be a non-negative integer')
        length = _plain_int(length, 'length', low=1,
                            high=RANGE_MAX_READ_LENGTH)
        self._validate_context(context)

        with self._lock:
            range_handle = self._handles.get(handle)
            if range_handle is None:
                raise ValueError('invalid or closed range handle')
            if range_handle.size is None or range_handle.key is None:
                raise ValueError('range handle is not initialized')
            end = start + length
            if end > range_handle.size:
                raise ValueError('range exceeds the pinned object end')
            if self._active_reads >= RANGE_MAX_CONCURRENT_READS:
                raise ValueError('at most 8 range reads may run concurrently')

            range_handle.active_reads += 1
            self._active_reads += 1

        try:
            return self._read_with_handle(range_handle, start, length, context)
        finally:
            with self._lock:
                range_handle.active_reads -= 1
                self._active_reads -= 1

    def _read_with_handle(self, range_handle, start, length, context):
        version_key = range_handle.key
        object_size = range_handle.size
        requested_end = start + length

        # All 1024-byte grid blocks touched by the requested interval.
        block_spans = []
        for block_index in range(start // RANGE_BLOCK_SIZE,
                                 (requested_end - 1) // RANGE_BLOCK_SIZE + 1):
            block_start = block_index * RANGE_BLOCK_SIZE
            block_end = min(block_start + RANGE_BLOCK_SIZE, object_size)
            block_spans.append((block_start, block_end))

        pieces = {}
        missing_flights = []
        owned_flights = []

        with self._lock:
            for block_start, block_end in block_spans:
                cache_key = (version_key, block_start)
                cached = self._cache.get(cache_key)
                if cached is not None:
                    # LRU touch: remove and reinsert at the newest end.
                    del self._cache[cache_key]
                    self._cache[cache_key] = cached
                    pieces[block_start] = cached
                    continue

                flight = self._flights.get(cache_key)
                if flight is None:
                    flight = _RangeFlight(
                        cache_key, version_key, range_handle.path,
                        range_handle.etag, object_size,
                        block_start, block_end, context)
                    self._flights[cache_key] = flight
                    owned_flights.append(flight)
                missing_flights.append(flight)

        # Issue every newly required block concurrently.  A reader that finds
        # a block already in flight only waits on that flight; its own other
        # gaps have already been started and can reach the source.
        for flight in owned_flights:
            worker = threading.Thread(
                target=self._run_flight, args=(flight,), daemon=True)
            try:
                worker.start()
            except RuntimeError:
                # Extremely resource-constrained environment: run the segment
                # inline rather than leaving its flight unresolved.
                self._run_flight(flight)

        for flight in missing_flights:
            flight.done.wait()

        for flight in missing_flights:
            if flight.state == RANGE_READY:
                pieces[flight.start] = flight.data
            elif flight.state == RANGE_CHANGED:
                # A definitive version conflict has priority over a transport
                # failure on another independent block.
                return RANGE_CHANGED, None

        if any(flight.state != RANGE_READY for flight in missing_flights):
            return RANGE_UNAVAILABLE, None

        data = bytearray()
        for block_start, block_end in block_spans:
            block = pieces.get(block_start)
            expected_block_length = block_end - block_start
            if block is None or len(block) != expected_block_length:
                # Defensive: every required flight was validated before being
                # published as ready.
                return RANGE_UNAVAILABLE, None
            part_start = max(start, block_start)
            part_end = min(requested_end, block_end)
            data.extend(block[part_start - block_start:
                              part_end - block_start])

        if len(data) != length:
            return RANGE_UNAVAILABLE, None
        return RANGE_READY, bytes(data)

    # -- physical GET and validation --------------------------------------

    def _run_flight(self, flight):
        try:
            state, data = self._exchange_block(flight)
        except Exception:
            # Never leave a coalesced flight waiting if an unexpected error
            # escapes the exchange/validation layer.
            state, data = RANGE_UNAVAILABLE, None
        try:
            self._finish_flight(flight, state, data)
        except Exception:
            # Last-resort release of the in-flight range without caching.
            with self._lock:
                self._flights.pop(flight.cache_key, None)
                flight.state = RANGE_UNAVAILABLE
                flight.data = None
            flight.done.set()

    def _finish_flight(self, flight, state, data):
        with self._lock:
            if state == RANGE_READY:
                self._store_verified_block_locked(flight.cache_key, data)
            # Failure paths never enter the cache.  Remove the active range so
            # later readers may issue a fresh GET.
            self._flights.pop(flight.cache_key, None)
            flight.state = state
            flight.data = data
        flight.done.set()

    def _store_verified_block_locked(self, cache_key, data):
        old = self._cache.pop(cache_key, None)
        if old is not None:
            self._cache_bytes -= len(old)
        self._cache[cache_key] = data
        self._cache_bytes += len(data)
        while self._cache_bytes > RANGE_CACHE_LIMIT:
            evicted_key = next(iter(self._cache))
            evicted = self._cache.pop(evicted_key)
            self._cache_bytes -= len(evicted)

    def _exchange_block(self, flight):
        conn = HTTPConnection(self._host, self._port)
        try:
            headers = {
                'Traceparent': flight.context.header(),
                'If-Match': flight.etag,
                'Range': f'bytes={flight.start}-{flight.end - 1}',
                # The reader only accepts an unencoded representation.
                'Accept-Encoding': 'identity',
            }
            conn.request('GET', flight.path, headers=headers)
            response = conn.getresponse()
            return self._validate_range_response(flight, response)
        except (OSError, HTTPException):
            return RANGE_UNAVAILABLE, None
        finally:
            conn.close()

    def _validate_range_response(self, flight, response):
        status = response.status

        # A precondition failure means the pinned ETag is no longer current.
        if status == 412:
            return RANGE_CHANGED, None
        if status != 206:
            return RANGE_UNAVAILABLE, None

        etag_values = response.headers.get_all('ETag') or []
        if len(etag_values) != 1:
            return RANGE_UNAVAILABLE, None
        etag = etag_values[0].strip()
        if etag != flight.etag:
            # A present but different validator is the observed version change.
            return RANGE_CHANGED, None

        range_values = response.headers.get_all('Content-Range') or []
        if len(range_values) != 1:
            return RANGE_UNAVAILABLE, None
        range_match = RANGE_CONTENT_RANGE_RE.fullmatch(
            range_values[0].strip())
        if range_match is None:
            return RANGE_UNAVAILABLE, None
        range_start, range_end_inclusive, total_size = map(
            int, range_match.groups())
        if (range_start, range_end_inclusive, total_size) != (
                flight.start, flight.end - 1, flight.size):
            return RANGE_UNAVAILABLE, None

        length_values = response.headers.get_all('Content-Length') or []
        expected_length = flight.end - flight.start
        if len(length_values) != 1 \
                or RANGE_DECIMAL_RE.fullmatch(length_values[0].strip()) is None \
                or int(length_values[0].strip()) != expected_length:
            return RANGE_UNAVAILABLE, None

        for encoding in response.headers.get_all('Content-Encoding') or []:
            if encoding.strip().lower() not in ('', 'identity'):
                return RANGE_UNAVAILABLE, None

        # The validated Content-Length makes unbounded read enforce the full
        # body; a truncated body raises IncompleteRead (an HTTPException).
        body = response.read()
        if len(body) != expected_length:
            return RANGE_UNAVAILABLE, None
        return RANGE_READY, body


# ---------------------------------------------------------------------------
# WorkflowGate: execution quotas and fallback calls over loopback HTTP
# ---------------------------------------------------------------------------

#: Service identifiers reuse the BatchGateway tenant rule (1-16 chars).
WORKFLOW_ID_RE = BATCH_ID_RE
#: Workflow paths reuse the BatchGateway path rule.
WORKFLOW_PATH_RE = BATCH_PATH_RE

WORKFLOW_MAX_SERVICES = 8
WORKFLOW_MAX_SUBMISSIONS = 64
WORKFLOW_MAX_NODES = 8
WORKFLOW_MAX_DEPTH = 4
WORKFLOW_HTTP_TIMEOUT = 15

WORKFLOW_NODE_HEADER = 'X-Workflow-Node'
WORKFLOW_STATE_DISPATCHED = 'dispatched'
WORKFLOW_STATE_QUEUED = 'queued'


class _WorkflowNode:
    """One planned node: the application that runs on a service's server."""

    __slots__ = ('key', 'service', 'path', 'primary', 'fallback',
                 'depth', 'token', 'context', 'parent_id', 'started')

    def __init__(self, key, service, path, primary, fallback, depth):
        self.key = key
        self.service = service
        self.path = path
        # Keys of the declared primary / fallback child nodes, or None.
        self.primary = primary
        self.fallback = fallback
        self.depth = depth
        self.token = None
        self.context = None
        # The span id of the actual initiator of this node, or None for a
        # workflow root.  The Traceparent wire header cannot itself express a
        # root, so the real parent is carried here and reattached when the
        # node's span is recorded.
        self.parent_id = None
        self.started = False


class _Workflow:
    """One submitted plan tree plus its terminal bookkeeping."""

    __slots__ = ('workflow_id', 'root', 'nodes', 'parent_header',
                 'root_context', 'status', 'body', 'done')

    def __init__(self, workflow_id, root, nodes, parent_header, root_context):
        self.workflow_id = workflow_id
        self.root = root
        # node key -> _WorkflowNode
        self.nodes = nodes
        self.parent_header = parent_header
        self.root_context = root_context
        self.status = None
        self.body = None
        self.done = threading.Event()


def _validate_workflow_plan(plan):
    """Validate the nested ``(service, path, primary, fallback)`` tuple tree.

    Returns the list of ``(service, path, primary_index, fallback_index,
    depth)`` rows in a stable key order.  Raises :class:`ValueError` for any
    structural, naming, size, depth or service-uniqueness violation.  Nothing
    performs I/O here, so a rejected submission never sends a request.
    """
    if not isinstance(plan, tuple):
        raise ValueError('plan must be a tuple tree')

    rows = []
    seen_services = set()

    def visit(node, depth):
        if (not isinstance(node, tuple) or len(node) != 4
                or isinstance(node, str)):
            raise ValueError('each plan node must be a 4-tuple')
        service, path, primary, fallback = node
        if not isinstance(service, str) or WORKFLOW_ID_RE.fullmatch(service) is None:
            raise ValueError('invalid workflow service name')
        if service in seen_services:
            raise ValueError(f'service appears more than once in a plan: {service}')
        if not isinstance(path, str) or WORKFLOW_PATH_RE.fullmatch(path) is None:
            raise ValueError('invalid workflow path')
        if fallback is not None and primary is None:
            raise ValueError('a fallback node requires a primary node')
        if depth > WORKFLOW_MAX_DEPTH:
            raise ValueError('plan depth exceeds 4')
        seen_services.add(service)
        index = len(rows)
        rows.append([service, path, None, None, depth])
        if primary is not None:
            child_index = visit(primary, depth + 1)
            rows[index][2] = child_index
        if fallback is not None:
            child_index = visit(fallback, depth + 1)
            rows[index][3] = child_index
        return index

    visit(plan, 1)
    if len(rows) > WORKFLOW_MAX_NODES:
        raise ValueError('a plan contains at most 8 nodes')
    if len(seen_services) > WORKFLOW_MAX_SERVICES:
        raise ValueError('a gate accepts at most 8 services')
    return rows


class WorkflowGate:
    """Submit bounded workflow trees over trusted loopback HTTP.

    Every service runs at most one of the gate's applications at a time.
    A node application pauses its service slot while it is blocked inside the
    controlled :func:`call` supplied by the handler, so two opposite
    workflows (A→B and B→A) can both make progress; ordinary application
    blocking keeps the slot occupied.  When an application finishes its slot
    is released immediately, even if its HTTP response is still being held.

    The class is thread-safe; workflow execution runs on the service
    servers' request threads plus one short-lived root driver per submission.
    """

    def __init__(self, recorder):
        if not isinstance(recorder, Recorder):
            raise ValueError('recorder must be a Recorder instance')
        self._recorder = recorder
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        # service -> loopback port
        self._ports = {}
        # workflow id -> _Workflow
        self._workflows = {}
        # single-use node token -> (workflow id, node key)
        self._tokens = {}
        self._next_workflow_id = 1
        # Per-service exclusive quota bookkeeping.
        # ``_holder[service]`` is the token actively running an application, or
        # None when the slot is free.  A token parked inside a controlled
        # call() stays logically active (in ``_paused``) so the slot is not
        # treated as free even though ``_holder`` is briefly unset.
        self._holder = {}       # service -> token currently holding the slot
        self._active = {}       # service -> token owning the slot (held or paused)
        self._waiting = {}      # service -> deque[token] (FIFO)
        self._paused = set()    # tokens parked inside a controlled call()

    # -- registration and server class -----------------------------------

    def register(self, service, port):
        """Register the loopback ``port`` that serves ``service``."""
        if not isinstance(service, str) or WORKFLOW_ID_RE.fullmatch(service) is None:
            raise ValueError('invalid workflow service name')
        if isinstance(port, bool) or not isinstance(port, int) \
                or not 1 <= port <= 65535:
            raise ValueError('port must be an integer in 1..65535')
        with self._lock:
            if service in self._ports:
                raise ValueError(f'duplicate service registration: {service}')
            if len(self._ports) >= WORKFLOW_MAX_SERVICES:
                raise ValueError('a gate accepts at most 8 services')
            self._ports[service] = port
            self._waiting[service] = deque()
            self._holder[service] = None
            self._active[service] = None

    def handler(self, service, application):
        """Return a request-handler class bound to one service.

        The returned class is directly usable with
        :class:`http.server.ThreadingHTTPServer`.  It enforces the service
        execution slot, runs ``application(path, context, call)`` exactly
        once per planned node, records the real application status in the
        :class:`Recorder` and frames a compliant loopback response.
        """
        if not isinstance(service, str) or WORKFLOW_ID_RE.fullmatch(service) is None:
            raise ValueError('invalid workflow service name')
        if not callable(application):
            raise ValueError('application must be callable')

        gate = self
        recorder = self._recorder

        class WorkflowService(BaseHTTPRequestHandler):
            # Exposed for loopback test doubles that subclass the handler to
            # hold a response after the application has released its slot.
            service_name = service

            def do_GET(self_inner):
                token_values = self_inner.headers.get_all(WORKFLOW_NODE_HEADER, [])
                if len(token_values) != 1:
                    self_inner.send_error(400, 'missing workflow node token')
                    return
                token = token_values[0]
                with gate._lock:
                    target = gate._tokens.get(token)
                    if target is None:
                        self_inner.send_error(400, 'unknown workflow node token')
                        return
                    workflow_id, node_key = target
                    workflow = gate._workflows.get(workflow_id)
                    if workflow is None:
                        self_inner.send_error(400, 'unknown workflow')
                        return
                    node = workflow.nodes.get(node_key)
                    if node is None or node.service != service:
                        self_inner.send_error(400, 'node does not belong to service')
                        return
                    if node.started:
                        # A planned application runs at most once.
                        self_inner.send_error(400, 'node already started')
                        return
                    node.started = True
                    # The token is single-use; consume it before dispatch.
                    del gate._tokens[token]

                trace_values = self_inner.headers.get_all('traceparent', [])
                try:
                    if len(trace_values) > 1:
                        raise ValueError('duplicate traceparent')
                    parsed = Context.incoming(
                        trace_values[0] if trace_values else None)
                except ValueError:
                    self_inner.send_error(400, 'invalid traceparent')
                    return
                # The wire header cannot express a root span: the incoming
                # parser treats the prior span id as the parent.  Reattach the
                # node's real initiator (None for a workflow root) so the
                # recorded span has the correct, verifiable parent link.
                context = Context(parsed.trace, parsed.span,
                                  node.parent_id, parsed.flags)
                node.context = context

                # Wait for this service's single execution slot (FIFO).
                gate._acquire_slot(service, token)
                call_state = {'used': False}
                try:
                    def call():
                        if call_state['used']:
                            raise ValueError('call() may be used at most once')
                        if node.primary is None:
                            raise ValueError('node declares no primary child')
                        call_state['used'] = True
                        return gate._run_call(workflow, node, context)

                    try:
                        status, body = application(self_inner.path, context, call)
                    except Exception:
                        # Unhandled application errors end the node locally.
                        status, body = 500, b''
                    status, body = self_inner._validate_application_result(
                        status, body)

                    recorder.finish(context, service, status)
                finally:
                    # The slot is free as soon as the application ends, even
                    # though the HTTP response may still be held below.
                    gate._release_slot(service, token)

                # Framing happens after the span commit and slot release, so a
                # disconnected client cannot hold the service quota or lose
                # the recorded span.
                try:
                    self_inner._frame_response(context, status, body)
                except (OSError, HTTPException):
                    pass

            @staticmethod
            def _validate_application_result(status, body):
                if isinstance(status, bool) or not isinstance(status, int) \
                        or not 100 <= status <= 599:
                    return 500, b''
                if isinstance(body, str):
                    body = body.encode('latin-1', 'replace')
                elif isinstance(body, (bytearray, memoryview)):
                    body = bytes(body)
                elif not isinstance(body, bytes):
                    return 500, b''
                return status, body

            def _frame_response(self_inner, context, status, body):
                """Send the response; overridable seam for controlled doubles.

                The span is already committed and the service slot already
                released when this runs, so a subclass may block here without
                holding the service quota.
                """
                self_inner.send_response(status)
                self_inner.send_header('Traceparent', context.header())
                self_inner.send_header('Content-Length', str(len(body)))
                self_inner.end_headers()
                self_inner.wfile.write(body)

            def log_message(self_inner, fmt, *args):
                pass

        return WorkflowService

    # -- submission -------------------------------------------------------

    def submit(self, plan, parent=None):
        """Submit one workflow plan without blocking.

        Returns ``(id, state)`` where ``state`` is ``'dispatched'`` when the
        root already holds its service slot and ``'queued'`` otherwise.
        Invalid arguments raise :class:`ValueError` before any request is
        sent.
        """
        rows = _validate_workflow_plan(plan)
        if parent is not None and not isinstance(parent, str):
            raise ValueError('parent must be a Traceparent string or None')
        # Reuses Context.incoming's full Traceparent validation.
        root_context = Context.incoming(parent)

        with self._lock:
            if len(self._workflows) >= WORKFLOW_MAX_SUBMISSIONS:
                raise ValueError('a gate accepts at most 64 workflow submissions')
            # Every named service must already have a loopback port before the
            # submission is accepted, so a rejected plan never sends a request.
            plan_services = {row[0] for row in rows}
            missing = plan_services - self._ports.keys()
            if missing:
                raise ValueError(
                    f'no registered port for service: {sorted(missing)[0]}')

            nodes = {}
            for index, (service, path, primary_idx, fallback_idx, depth) in enumerate(rows):
                node = _WorkflowNode(index, service, path, primary_idx,
                                     fallback_idx, depth)
                nodes[index] = node
            root = nodes[0]
            root.context = root_context
            # An explicit upstream Traceparent makes its span the root node's
            # actual initiator; a fresh root has no parent.
            root.parent_id = root_context.parent
            workflow_id = self._next_workflow_id
            self._next_workflow_id += 1
            workflow = _Workflow(workflow_id, root, nodes, parent, root_context)
            self._workflows[workflow_id] = workflow

            # Pre-issue single-use tokens for every node so a stray replay
            # cannot start an application twice.
            for node in nodes.values():
                node.token = self._allocate_token(workflow_id, node.key)
            for service in self._ports:
                self._waiting.setdefault(service, deque())

            root_service = root.service
            if self._active.get(root_service) is None:
                state = WORKFLOW_STATE_DISPATCHED
            else:
                state = WORKFLOW_STATE_QUEUED

        worker = threading.Thread(
            target=self._drive_root, args=(workflow,), daemon=True)
        worker.start()
        return workflow_id, state

    def _allocate_token(self, workflow_id, node_key):
        token = secrets.token_hex(16)
        while token in self._tokens:
            token = secrets.token_hex(16)
        self._tokens[token] = (workflow_id, node_key)
        return token

    def _drive_root(self, workflow):
        """Root driver: perform the root loopback GET and publish the result."""
        try:
            status, body = self._http_invoke(
                workflow, workflow.root, workflow.root_context)
        except Exception:
            status, body = 502, b''
        with self._lock:
            workflow.status = status
            workflow.body = body
            # Reclaim single-use tokens for nodes that never started (for
            # example an uninvoked fallback after a transport 502).
            for node in workflow.nodes.values():
                if not node.started and node.token is not None:
                    self._tokens.pop(node.token, None)
                    node.token = None
            workflow.done.set()
            self._cond.notify_all()

    # -- per-service exclusive slot bookkeeping --------------------------
    #
    # A token that runs an application on a service goes through three
    # phases while keeping logical ownership of the service slot:
    #
    #   running  -> held in ``_holder``; ordinary blocking keeps the slot.
    #   paused   -> inside a controlled call(); removed from ``_holder`` so
    #               another workflow may use the service, but remembered in
    #               ``_active`` so it keeps ownership and its FIFO place.
    #   running  -> re-acquired in ``_resume_slot`` after the child returns.
    #
    # The slot is fully free only when both ``_holder`` and ``_active`` are
    # clear, which is exactly what a new submission tests for its
    # dispatched/queued decision.

    def _acquire_slot(self, service, token):
        """Block until ``token`` exclusively owns the runnable slot (FIFO)."""
        with self._cond:
            queue = self._waiting.setdefault(service, deque())
            if token not in queue:
                queue.append(token)
            # Only the running holder blocks acquisition; a paused owner has
            # yielded the runnable slot on purpose so the head waiter can run.
            while self._holder.get(service) is not None or queue[0] != token:
                self._cond.wait()
            queue.popleft()
            self._holder[service] = token
            self._active[service] = token

    def _release_slot(self, service, token):
        """Fully release ownership when the application ends."""
        with self._cond:
            if self._active.get(service) == token:
                self._active[service] = None
            if self._holder.get(service) == token:
                self._holder[service] = None
            queue = self._waiting.get(service)
            if queue is not None:
                try:
                    queue.remove(token)
                except ValueError:
                    pass
            self._paused.discard(token)
            self._cond.notify_all()

    def _pause_slot(self, service, token):
        """Park the holder inside a controlled call() and yield the slot.

        Logical ownership (``_active`` / ``_paused``) is retained so the
        paused workflow keeps its place and a fresh submission is reported as
        ``queued``, while the runnable holder is cleared for another workflow.
        """
        with self._cond:
            if self._holder.get(service) != token:
                return
            self._holder[service] = None
            self._paused.add(token)
            self._cond.notify_all()

    def _resume_slot(self, service, token):
        """Re-acquire the runnable slot (FIFO) after a controlled call()."""
        with self._cond:
            # If the outer application already ended and fully released the
            # slot (for example after an unexpected error), do not reclaim it.
            if self._active.get(service) != token:
                self._paused.discard(token)
                return
            self._paused.discard(token)
            queue = self._waiting.setdefault(service, deque())
            if token not in queue:
                queue.append(token)
            while self._holder.get(service) is not None \
                    or queue[0] != token:
                self._cond.wait()
            queue.popleft()
            self._holder[service] = token
            self._active[service] = token

    # -- controlled application call() ------------------------------------

    def _run_call(self, workflow, parent_node, parent_context):
        """Execute a node's declared primary, then fallback on a real 503.

        Runs inside the parent application's server thread.  The parent's
        service slot is parked for the duration so opposite workflows can
        advance, then re-acquired (FIFO) before control returns.
        """
        service = parent_node.service
        token = parent_node.token
        try:
            self._pause_slot(service, token)
            primary = workflow.nodes[parent_node.primary]
            status, body = self._invoke_child(workflow, primary, parent_context)
            if status == 503 and parent_node.fallback is not None:
                fallback = workflow.nodes[parent_node.fallback]
                status, body = self._invoke_child(
                    workflow, fallback, parent_context)
            return status, body
        finally:
            self._resume_slot(service, token)

    def _invoke_child(self, workflow, node, parent_context):
        """Build the child's propagated context and perform its GET."""
        context = Context.incoming(parent_context.header())
        node.context = context
        # The actual initiator is the parent application's running span.
        node.parent_id = parent_context.span
        return self._http_invoke(workflow, node, context)

    # -- loopback HTTP transport ------------------------------------------

    def _http_invoke(self, workflow, node, context):
        """Perform one planned GET and enforce the wire contract.

        Returns the adopted ``(status, body)``.  A disconnect, an invalid or
        missing unique decimal ``Content-Length``, an oversized body or a
        truncated body all collapse to a local ``(502, b'')`` which never
        triggers a fallback.
        """
        with self._lock:
            port = self._ports.get(node.service)
            token = node.token
        if port is None or token is None:
            return 502, b''

        conn = HTTPConnection('127.0.0.1', port, timeout=WORKFLOW_HTTP_TIMEOUT)
        try:
            conn.request('GET', node.path, headers={
                'Traceparent': context.header(),
                WORKFLOW_NODE_HEADER: token,
            })
            response = conn.getresponse()
            status = response.status
            length_values = response.headers.get_all('Content-Length') or []
            if len(length_values) != 1:
                return 502, b''
            length_text = length_values[0].strip()
            if not length_text.isascii() or not length_text.isdigit():
                return 502, b''
            declared = int(length_text)
            if declared > MAX_BODY:
                return 502, b''
            # One byte beyond the cap also exposes an oversized body.
            body = response.read(declared + 1)
            if len(body) != declared:
                # Truncated (short read / disconnect) or overlong body.
                return 502, b''
            return status, body
        except (OSError, HTTPException):
            return 502, b''
        finally:
            conn.close()

    # -- result reading ---------------------------------------------------

    def result(self, workflow_id):
        """Return ``(status, body, traceparent)`` for a terminal workflow.

        Returns ``None`` while the workflow is still running.  An unknown id
        raises :class:`ValueError`.
        """
        if isinstance(workflow_id, bool) or not isinstance(workflow_id, int):
            raise ValueError('unknown workflow id')
        with self._lock:
            workflow = self._workflows.get(workflow_id)
            if workflow is None:
                raise ValueError('unknown workflow id')
            if workflow.status is None:
                return None
            # The root span id is minted when the request reaches its server;
            # use that recorded context so the returned traceparent names the
            # actual root span committed in the recorder.
            root_context = workflow.root.context or workflow.root_context
            return workflow.status, workflow.body, (
                None if workflow.status == 502
                else root_context.header())
