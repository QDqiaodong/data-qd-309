"""Carry trace context across HTTP hops, collect cross-host timing and diagnose.

The module has three parts:

* :class:`Context` / :class:`Recorder` / :func:`handler` / :func:`downstream`
  keep the existing Traceparent propagation and SQLite span ledger.
* :class:`Timing` persists per-exchange client and server clock evidence in a
  local SQLite file shared by several :class:`Timing` instances (one clock
  domain per instance).
* :func:`diagnose` turns complete evidence into exact per-leg time bounds and a
  minimum-cost investigation group that is guaranteed to catch a leg over the
  threshold under every jointly feasible clock alignment.
"""
import re
import secrets
import sqlite3
import threading
import time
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
