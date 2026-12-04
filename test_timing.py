"""Acceptance tests for cross-host timing evidence and joint-alignment diagnosis.

Covers the real loopback HTTP entry points (parallel calls from one context,
oversized body behind a local 502, untimed server, connection-close server),
file reopen/limits/validation, and the diagnosis contract (pair sum, tightened
calibration, indeterminate witness, contradiction, 12-domain ring with 24
candidates, tie-break and the 8-second interaction budget).
"""
import socket
import threading
import time
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from concurrent.futures import ThreadPoolExecutor

from tracing import (
    MAX_BODY, MAX_CALLS, MAX_DOMAINS, Context, Recorder, Timing,
    diagnose, downstream, handler,
)


class FakeClock:
    """Thread-safe monotonic integer clock with an independent zero."""

    def __init__(self, start=0, step=1):
        self.value = start
        self.step = step
        self.lock = threading.Lock()

    def __call__(self):
        with self.lock:
            value = self.value
            self.value += self.step
            return value


@contextmanager
def serve(recorder, service, application, timing=None):
    server = ThreadingHTTPServer(
        ('127.0.0.1', 0), handler(recorder, service, application, timing))
    thread = threading.Thread(
        target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
    thread.start()
    try:
        yield server.server_port
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@contextmanager
def closing_socket_server():
    """Accept connections, consume the request headers, then close without reply."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(('127.0.0.1', 0))
    sock.listen(5)
    port = sock.getsockname()[1]
    stop = threading.Event()

    def accept_loop():
        sock.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                conn.settimeout(1)
                data = b''
                while b'\r\n\r\n' not in data:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    data += chunk
            except OSError:
                pass
            finally:
                try:
                    conn.close()
                except OSError:
                    pass

    thread = threading.Thread(target=accept_loop, daemon=True)
    thread.start()
    try:
        yield port
    finally:
        stop.set()
        sock.close()
        thread.join(timeout=5)


def raw_get(port, path='/', headers=None):
    conn = HTTPConnection('127.0.0.1', port, timeout=3)
    try:
        conn.request('GET', path, headers=headers or {})
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def complete(exchange, trace='t' * 32, caller='caller-domain', server='server-domain',
             a0=0, a3=10, b1=0, b2=0, status=200):
    return {
        'trace': trace,
        'caller_span': 'c' * 16,
        'server_span': 's' * 16,
        'caller_domain': caller,
        'server_domain': server,
        'a0': a0, 'a3': a3, 'b1': b1, 'b2': b2,
        'http_status': status,
        'state': 'complete',
    }


class TimingHttpTests(unittest.TestCase):
    def test_parallel_calls_oversized_complete_and_untimed_record(self):
        with TemporaryDirectory() as temp:
            temp = Path(temp)
            timing_path = temp / 'collection.db'
            spans_path = temp / 'spans.db'
            recorder = Recorder(spans_path)

            caller_clock = FakeClock(0, 1000)
            receiver_clock = FakeClock(10_000_000, 17)
            client_timing = Timing(timing_path, 'caller', clock=caller_clock)
            server_timing = Timing(timing_path, 'receiver', clock=receiver_clock)

            big_body = b'z' * (MAX_BODY + 64)
            request_count = {'plain': 0}
            count_lock = threading.Lock()

            def big_application(route, context):
                return 200, big_body

            def plain_application(route, context):
                with count_lock:
                    request_count['plain'] += 1
                return 200, b'plain-body'

            with serve(recorder, 'big-service', big_application, server_timing) as big_port, \
                    serve(recorder, 'plain-service', plain_application, None) as plain_port:
                shared_context = Context('a' * 32, 'b' * 16, None, '01')
                with ThreadPoolExecutor(max_workers=2) as pool:
                    big_future = pool.submit(
                        downstream, '127.0.0.1', big_port, '/big', shared_context,
                        client_timing, 'parallel-big')
                    plain_future = pool.submit(
                        downstream, '127.0.0.1', plain_port, '/plain', shared_context,
                        client_timing, 'parallel-plain')
                    big_result = big_future.result()
                    plain_result = plain_future.result()

            # The oversized body makes downstream return a local 502, but the
            # header timing evidence (and the real 200 status) stays complete.
            self.assertEqual(big_result[0], 502)
            self.assertEqual(big_result[1], b'oversized downstream response')
            self.assertEqual(plain_result, (200, b'plain-body'))
            self.assertEqual(request_count['plain'], 1)

            # Reopen the collection from a fresh Timing instance and read items.
            reopened = Timing(timing_path, 'caller', clock=FakeClock(1, 1))
            observations = reopened.observations()
            self.assertEqual(set(observations), {'parallel-big', 'parallel-plain'})

            big = observations['parallel-big']
            self.assertEqual(big['state'], 'complete')
            self.assertEqual(big['trace'], 'a' * 32)
            self.assertEqual(big['caller_span'], 'b' * 16)
            self.assertEqual(big['caller_domain'], 'caller')
            self.assertEqual(big['server_domain'], 'receiver')
            self.assertEqual(big['http_status'], 200)
            self.assertIsNotNone(big['server_span'])
            self.assertEqual(len(big['server_span']), 16)
            self.assertIsNotNone(big['a0'])
            self.assertGreater(big['a3'], big['a0'])
            # Independent server clock starts at its own zero-ish base.
            self.assertEqual(big['b1'], 10_000_000)
            self.assertEqual(big['b2'], 10_000_017)
            self.assertGreaterEqual(big['b2'], big['b1'])

            plain = observations['parallel-plain']
            self.assertEqual(plain['state'], 'no_server_timing')
            self.assertEqual(plain['trace'], 'a' * 32)
            self.assertEqual(plain['caller_span'], 'b' * 16)
            self.assertEqual(plain['caller_domain'], 'caller')
            self.assertEqual(plain['http_status'], 200)
            self.assertIsNotNone(plain['a0'])
            self.assertIsNotNone(plain['a3'])
            self.assertIsNone(plain['server_span'])
            self.assertIsNone(plain['server_domain'])
            self.assertIsNone(plain['b1'])
            self.assertIsNone(plain['b2'])

            # Recorder span ledger keeps the shared trace and real parent links.
            trace_rows = recorder.trace('a' * 32)
            by_service = {row[2]: row for row in trace_rows}
            self.assertEqual(set(by_service), {'big-service', 'plain-service'})
            big_row = by_service['big-service']
            plain_row = by_service['plain-service']
            self.assertEqual(big_row[1], 'b' * 16)
            self.assertEqual(big_row[3], 200)
            self.assertNotEqual(big_row[0], 'b' * 16)
            self.assertEqual(plain_row[1], 'b' * 16)
            self.assertEqual(plain_row[3], 200)

            # The observation format is directly consumable by diagnose.
            diagnosis = diagnose(
                observations,
                [('big-request', 'parallel-big', 'request', 1)],
                threshold=2 ** 63 - 1, budget=10)
            self.assertIn(diagnosis['state'],
                          {'indeterminate', 'proved', 'over_budget', 'inconsistent'})
            self.assertIn('big-request', diagnosis['bounds'])

    def test_closed_connection_is_no_headers(self):
        with TemporaryDirectory() as temp:
            timing_path = Path(temp) / 't.db'
            timing = Timing(timing_path, 'caller', clock=FakeClock(0, 5))
            with closing_socket_server() as port:
                result = downstream('127.0.0.1', port, '/',
                                    Context('d' * 32, 'e' * 16, None, '01'),
                                    timing, 'closed-one')
            self.assertEqual(result[0], 502)
            observations = Timing(timing_path, 'caller').observations()
            item = observations['closed-one']
            self.assertEqual(item['state'], 'no_headers')
            self.assertEqual(item['trace'], 'd' * 32)
            self.assertEqual(item['caller_span'], 'e' * 16)
            self.assertEqual(item['caller_domain'], 'caller')
            self.assertIsNotNone(item['a0'])
            self.assertIsNone(item['a3'])
            self.assertIsNone(item['http_status'])
            self.assertIsNone(item['server_span'])
            self.assertIsNone(item['server_domain'])
            self.assertIsNone(item['b1'])
            self.assertIsNone(item['b2'])

    def test_untimed_requests_and_bad_traceparent_still_served(self):
        import sqlite3
        with TemporaryDirectory() as temp:
            temp_path = Path(temp)
            timing_path = temp_path / 't.db'
            spans_path = temp_path / 'spans.db'
            recorder = Recorder(spans_path)
            timing = Timing(timing_path, 'receiver', clock=FakeClock())

            def app(route, context):
                return (503, b'busy') if route == '/busy' else (200, b'ok')

            with serve(recorder, 'svc', app, timing) as port:
                status, body = raw_get(port, '/ok')
                self.assertEqual((status, body), (200, b'ok'))
                status, _ = raw_get(port, '/busy')
                self.assertEqual(status, 503)
                bad = raw_get(port, '/ok', {'Traceparent': '00-invalid'})
                self.assertEqual(bad[0], 400)

            # No exchange header means no server timing rows at all.
            self.assertEqual(timing.observations(), {})
            # Only the two dispatched calls reached the span ledger; the 400
            # invalid-traceparent request was rejected before recording.
            with sqlite3.connect(spans_path) as db:
                rows = db.execute('SELECT service, status FROM spans').fetchall()
            self.assertIn(('svc', 200), rows)
            self.assertIn(('svc', 503), rows)
            self.assertEqual(len(rows), 2)

    def test_validation_failures_raise_value_error_and_send_nothing(self):
        with TemporaryDirectory() as temp:
            timing_path = Path(temp) / 't.db'
            recorder = Recorder(Path(temp) / 'spans.db')
            timing = Timing(timing_path, 'caller')

            for bad_domain in ('', 'a' * 33, 'has space', 'a.b', 'doméne', 'bad!'):
                with self.assertRaises(ValueError):
                    Timing(timing_path, bad_domain)

            hits = {'n': 0}

            def counting_app(route, context):
                hits['n'] += 1
                return 200, b'counted'

            with serve(recorder, 'count', counting_app) as port:
                ctx = Context('f' * 32, '1' * 16, None, '01')
                with self.assertRaises(ValueError):
                    downstream('127.0.0.1', port, '/', ctx, timing)
                with self.assertRaises(ValueError):
                    downstream('127.0.0.1', port, '/', ctx, timing, 'bad exchange!')
                with self.assertRaises(ValueError):
                    downstream('127.0.0.1', port, '/', ctx, timing, 'x' * 65)
                self.assertEqual(hits['n'], 0)

                first = downstream('127.0.0.1', port, '/', ctx, timing, 'dup-ex')
                self.assertEqual(first, (200, b'counted'))
                before = timing.observations()['dup-ex']
                with self.assertRaises(ValueError):
                    downstream('127.0.0.1', port, '/', ctx, timing, 'dup-ex')
                after = timing.observations()['dup-ex']
                self.assertEqual(hits['n'], 1)  # rejected duplicate never reached server
                self.assertEqual(before['a3'], after['a3'])
                self.assertEqual(before['state'], after['state'])

            with self.assertRaises(ValueError):
                handler(recorder, 'svc', counting_app, timing=object())

    def test_domain_and_call_caps(self):
        import sqlite3
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'caps.db'
            domains = [Timing(path, f'd{i:02d}') for i in range(MAX_DOMAINS)]
            self.assertEqual(len(domains), MAX_DOMAINS)
            with self.assertRaises(ValueError):
                Timing(path, 'thirty-third')

            call_path = Path(temp) / 'calls.db'
            timing = Timing(call_path, 'only-domain')
            ctx = Context('1' * 32, '2' * 16, None, '01')
            # Bulk-load the collection to the call cap in one transaction.
            with sqlite3.connect(call_path) as db:
                db.executemany(
                    'INSERT INTO client_calls(exchange, domain, trace, span) '
                    'VALUES (?, ?, ?, ?)',
                    [(f'ex-{i:05d}', 'only-domain', ctx.trace, ctx.span)
                     for i in range(MAX_CALLS)])
            with self.assertRaises(ValueError):
                timing._begin_client('one-too-many', ctx)  # 4097th call
            with self.assertRaises(ValueError):
                timing._begin_client('ex-00000', ctx)  # duplicate exchange


class DiagnoseScenarioTests(unittest.TestCase):
    def test_one_exchange_pair_sum_ten_threshold_five(self):
        observations = {'e1': complete('e1', caller='C', server='S',
                                       a0=0, a3=10, b1=0, b2=0)}
        legs = [('request-leg', 'e1', 'request', 1),
                ('response-leg', 'e1', 'response', 1)]

        result = diagnose(observations, legs, threshold=5, budget=10)
        self.assertEqual(result['state'], 'proved')
        self.assertEqual(result['selected'], ('request-leg', 'response-leg'))
        self.assertEqual(result['cost'], 2)
        self.assertIsNone(result['alignment'])
        self.assertEqual(result['bounds']['request-leg'], (0, 10))
        self.assertEqual(result['bounds']['response-leg'], (0, 10))

        tight_budget = diagnose(observations, legs, threshold=5, budget=1)
        self.assertEqual(tight_budget['state'], 'over_budget')
        self.assertEqual(tight_budget['cost'], 2)
        self.assertEqual(tight_budget['selected'], ())
        self.assertIsNone(tight_budget['alignment'])
        self.assertEqual(tight_budget['bounds'], result['bounds'])

        self.assertEqual(
            diagnose(observations, legs, threshold=5, budget=2)['state'], 'proved')

    def test_extra_trace_record_tightens_offset_to_single_leg(self):
        observations = {
            'e1': complete('e1', trace='a' * 32, caller='C', server='S',
                            a0=0, a3=10, b1=0, b2=0),
            # Different trace, same two domains: forces off[S]-off[C] >= 5.
            'e2': complete('e2', trace='b' * 32, caller='C', server='S',
                            a0=100, a3=110, b1=95, b2=100),
        }
        legs = [('request-leg', 'e1', 'request', 1),
                ('response-leg', 'e1', 'response', 1)]
        result = diagnose(observations, legs, threshold=5, budget=10)
        self.assertEqual(result['state'], 'proved')
        self.assertEqual(result['selected'], ('request-leg',))
        self.assertEqual(result['cost'], 1)
        self.assertEqual(result['bounds']['request-leg'], (5, 10))
        self.assertEqual(result['bounds']['response-leg'], (0, 5))

    def test_indeterminate_returns_verifiable_alignment(self):
        observations = {'e1': complete('e1', caller='C', server='S',
                                       a0=0, a3=100, b1=0, b2=0)}
        legs = [('req', 'e1', 'request', 1)]
        result = diagnose(observations, legs, threshold=50, budget=10)
        self.assertEqual(result['state'], 'indeterminate')
        self.assertEqual(result['selected'], ())
        self.assertIsNone(result['cost'])
        alignment = result['alignment']
        self.assertEqual(set(alignment), {'C', 'S'})
        # Lexicographically first domain of the component is fixed at zero.
        self.assertEqual(alignment['C'], 0)
        self.assertIsInstance(alignment['S'], int)

        record = observations['e1']
        offset_c = alignment['C']
        offset_s = alignment['S']
        self.assertLessEqual(record['a0'] + offset_c, record['b1'] + offset_s)
        self.assertLessEqual(record['b2'] + offset_s, record['a3'] + offset_c)
        request_value = (record['b1'] - record['a0']) + (offset_s - offset_c)
        self.assertLess(request_value, 50)
        self.assertEqual(result['bounds']['req'], (0, 100))

    def test_indeterminate_normalizes_each_disconnected_component(self):
        observations = {
            'a': complete('a', caller='Z', server='A', a0=0, a3=10, b1=0, b2=0),
            'b': complete('b', caller='M', server='K', a0=0, a3=10, b1=0, b2=0),
        }
        result = diagnose(observations, [('la', 'a', 'request', 1)],
                          threshold=10_000, budget=10)
        self.assertEqual(result['state'], 'indeterminate')
        alignment = result['alignment']
        self.assertEqual(alignment['A'], 0)  # min(Z, A)
        self.assertEqual(alignment['K'], 0)  # min(M, K)
        self.assertEqual(set(alignment), {'Z', 'A', 'M', 'K'})

    def test_inconsistent_calibration_reports_contradiction(self):
        # Ring of three records whose offset intervals cannot be jointly met.
        observations = {
            'a': complete('a', trace='1' * 32, caller='A', server='B',
                          a0=0, a3=10, b1=0, b2=0),
            'b': complete('b', trace='2' * 32, caller='B', server='C',
                          a0=0, a3=10, b1=0, b2=0),
            'c': complete('c', trace='3' * 32, caller='C', server='A',
                          a0=0, a3=1, b1=50, b2=51),
        }
        result = diagnose(observations, [('leg-a', 'a', 'request', 1)],
                          threshold=5, budget=10)
        self.assertEqual(result['state'], 'inconsistent')
        self.assertEqual(result['bounds'], {})
        self.assertEqual(result['selected'], ())
        self.assertIsNone(result['cost'])
        self.assertIsNone(result['alignment'])

    def test_single_record_with_impossible_interval_is_inconsistent(self):
        observations = {'e': complete('e', caller='C', server='S',
                                      a0=0, a3=1, b1=0, b2=10)}
        result = diagnose(observations, [('r', 'e', 'request', 1)],
                          threshold=1, budget=1)
        self.assertEqual(result['state'], 'inconsistent')

    def test_non_complete_records_are_excluded_from_alignment(self):
        observations = {
            'complete-one': complete('complete-one', caller='C', server='S',
                                     a0=0, a3=10, b1=0, b2=0),
            'lost-headers': {
                'trace': 'x' * 32, 'caller_span': 'c' * 16, 'server_span': None,
                'caller_domain': 'C', 'server_domain': None,
                'a0': 5, 'a3': None, 'b1': None, 'b2': None,
                'http_status': None, 'state': 'no_headers'},
            'no-server': {
                'trace': 'y' * 32, 'caller_span': 'd' * 16, 'server_span': None,
                'caller_domain': 'S', 'server_domain': None,
                'a0': 1, 'a3': 9, 'b1': None, 'b2': None,
                'http_status': 200, 'state': 'no_server_timing'},
        }
        result = diagnose(observations, [('r', 'complete-one', 'request', 1)],
                          threshold=100, budget=10)
        self.assertEqual(result['state'], 'indeterminate')
        # Only domains from complete records appear.
        self.assertEqual(set(result['alignment']), {'C', 'S'})


class RingDiagnosisTests(unittest.TestCase):
    """12 clock domains in a closed ring; two independent exchanges per hop."""

    THRESHOLD = 10
    N = 12

    def setUp(self):
        self.observations = {}
        self.legs_cost_diff = []
        self.legs_equal_cost = []
        for i in range(self.N):
            caller = f'd{i:02d}'
            server = f'd{(i + 1) % self.N:02d}'
            cheap_exchange = f'cheap-{i:02d}'
            alt_exchange = f'alt-{i:02d}'
            # Cheap exchange: request leg value = 10 + (off[server]-off[caller]);
            # its threshold arc has weight -1, and the base forward bound is 11,
            # so any proper ring of fewer than 12 such arcs stays feasible while
            # the full 12-arc ring is a negative cycle.
            self.observations[cheap_exchange] = complete(
                cheap_exchange, trace=f'{i:032x}', caller=caller, server=server,
                a0=0, a3=21, b1=10, b2=10)
            # Alternative exchange: same offset constant, looser forward bound.
            self.observations[alt_exchange] = complete(
                alt_exchange, trace='b' * 32, caller=caller, server=server,
                a0=0, a3=30, b1=10, b2=10)
            cheap_name = f'hop-{i:02d}-cheap'
            alt_name = f'hop-{i:02d}-alt'
            self.legs_cost_diff.append((cheap_name, cheap_exchange, 'request', 1))
            self.legs_cost_diff.append((alt_name, alt_exchange, 'request', 2))
            self.legs_equal_cost.append((cheap_name, cheap_exchange, 'request', 1))
            self.legs_equal_cost.append((alt_name, alt_exchange, 'request', 1))

    def test_ring_selects_twelve_cheap_and_hits_8s_budget(self):
        started = time.perf_counter()
        proved = diagnose(self.observations, self.legs_cost_diff,
                          threshold=self.THRESHOLD, budget=12)
        proved_elapsed = time.perf_counter() - started
        self.assertEqual(proved['state'], 'proved')
        self.assertEqual(proved['cost'], 12)
        expected = tuple(f'hop-{i:02d}-cheap' for i in range(self.N))
        self.assertEqual(proved['selected'], expected)
        self.assertIsNone(proved['alignment'])
        self.assertLess(proved_elapsed, 8.0, f'proved diagnosis took {proved_elapsed:.2f}s')

        started = time.perf_counter()
        over = diagnose(self.observations, self.legs_cost_diff,
                        threshold=self.THRESHOLD, budget=11)
        over_elapsed = time.perf_counter() - started
        self.assertEqual(over['state'], 'over_budget')
        self.assertEqual(over['cost'], 12)
        self.assertEqual(over['selected'], ())
        self.assertIsNone(over['alignment'])
        self.assertLess(over_elapsed, 8.0, f'over_budget diagnosis took {over_elapsed:.2f}s')

    def test_input_order_reversal_does_not_change_selection(self):
        forward = diagnose(self.observations, self.legs_cost_diff,
                           threshold=self.THRESHOLD, budget=12)
        reversed_legs = list(reversed(self.legs_cost_diff))
        backward = diagnose(self.observations, reversed_legs,
                            threshold=self.THRESHOLD, budget=12)
        self.assertEqual(backward['state'], 'proved')
        self.assertEqual(backward['selected'], forward['selected'])
        self.assertEqual(backward['cost'], forward['cost'])

    def test_equal_cost_candidates_resolve_by_name_tuple(self):
        result = diagnose(self.observations, self.legs_equal_cost,
                           threshold=self.THRESHOLD, budget=24)
        self.assertEqual(result['state'], 'proved')
        self.assertEqual(result['cost'], 12)
        # Every one-per-hop cover costs 12; the lexicographically smallest
        # sorted tuple picks the '-alt' name at every hop ('alt' < 'cheap').
        self.assertEqual(result['selected'],
                         tuple(f'hop-{i:02d}-alt' for i in range(self.N)))

    def test_all_twenty_four_bounds_present(self):
        result = diagnose(self.observations, self.legs_cost_diff,
                          threshold=self.THRESHOLD, budget=12)
        self.assertEqual(len(result['bounds']), 24)
        for name, (low, high) in result['bounds'].items():
            self.assertIsInstance(low, int)
            self.assertIsInstance(high, int)
            self.assertLessEqual(low, high)
            self.assertGreaterEqual(low, 0)


class DiagnoseValidationTests(unittest.TestCase):
    def setUp(self):
        self.observations = {'e1': complete('e1')}
        self.legs = [('leg', 'e1', 'request', 1)]

    def assertValueError(self, observations=None, legs=None, threshold=5, budget=10):
        with self.assertRaises(ValueError):
            diagnose(self.observations if observations is None else observations,
                     self.legs if legs is None else legs,
                     threshold=threshold, budget=budget)

    def test_bad_observations_shapes(self):
        with self.assertRaises(ValueError):
            diagnose([], self.legs, threshold=5, budget=10)
        bad_key = {'bad exchange!': complete('bad exchange!')}
        with self.assertRaises(ValueError):
            diagnose(bad_key, self.legs, threshold=5, budget=10)
        too_many = {f'e{i}': None for i in range(MAX_CALLS + 1)}
        with self.assertRaises(ValueError):
            diagnose(too_many, self.legs, threshold=5, budget=10)
        too_many_domains = {}
        for i in range(MAX_DOMAINS):
            too_many_domains[f'd{i}'] = complete(
                f'd{i}', caller=f'd{i:02d}', server='shared')
        too_many_domains['extra'] = complete('extra', caller='extra-domain', server='d00')
        with self.assertRaises(ValueError):
            diagnose(too_many_domains, [('l', 'd00', 'request', 1)],
                     threshold=5, budget=10)

    def test_local_time_regression_rejected(self):
        backwards_caller = {'e1': complete('e1', a0=10, a3=9)}
        with self.assertRaises(ValueError):
            diagnose(backwards_caller, self.legs, threshold=5, budget=10)
        backwards_server = {'e1': complete('e1', b1=10, b2=9)}
        with self.assertRaises(ValueError):
            diagnose(backwards_server, self.legs, threshold=5, budget=10)

    def test_bad_leg_fields(self):
        self.assertValueError(legs=[])
        self.assertValueError(legs=[(f'l{i}', 'e1', 'request', 1) for i in range(25)])
        self.assertValueError(legs=[('bad name!', 'e1', 'request', 1)])
        self.assertValueError(legs=[('x' * 65, 'e1', 'request', 1)])
        self.assertValueError(legs=[('same', 'e1', 'request', 1),
                                    ('same', 'e1', 'response', 1)])
        self.assertValueError(legs=[('l', 'missing', 'request', 1)])
        non_complete = {'e1': {
            'trace': 't' * 32, 'caller_span': 'c' * 16, 'server_span': None,
            'caller_domain': 'C', 'server_domain': None,
            'a0': 1, 'a3': None, 'b1': None, 'b2': None,
            'http_status': None, 'state': 'no_headers'}}
        with self.assertRaises(ValueError):
            diagnose(non_complete, [('l', 'e1', 'request', 1)], threshold=5, budget=10)
        self.assertValueError(legs=[('l', 'e1', 'sideways', 1)])
        self.assertValueError(legs=[('l', 'e1', 'request', 0)])
        self.assertValueError(legs=[('l', 'e1', 'request', 17)])
        self.assertValueError(legs=[('l', 'e1', 'request', True)])
        self.assertValueError(legs=[('l', 'e1', 'request', '1')])
        # Same exchange + direction may appear only once.
        self.assertValueError(legs=[('a', 'e1', 'request', 1),
                                    ('b', 'e1', 'request', 2)])

    def test_bad_threshold_and_budget(self):
        self.assertValueError(threshold=0)
        self.assertValueError(threshold=2 ** 63)
        self.assertValueError(threshold=True)
        self.assertValueError(threshold='5')
        self.assertValueError(budget=-1)
        self.assertValueError(budget=385)
        self.assertValueError(budget=1.0)
        self.assertValueError(budget=True)

    def test_boundary_values_accepted(self):
        result = diagnose(self.observations, self.legs,
                         threshold=2 ** 63 - 1, budget=384)
        self.assertIn(result['state'], {'indeterminate', 'proved', 'over_budget'})
        result = diagnose(self.observations, self.legs, threshold=1, budget=0)
        self.assertIn(result['state'], {'indeterminate', 'proved', 'over_budget'})


if __name__ == '__main__':
    unittest.main(verbosity=2)
