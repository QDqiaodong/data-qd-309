"""Acceptance tests for :class:`tracing.BatchGateway`.

Implements the three minimal self-test scenarios from the task brief plus
the validation/cap/quota contract, every batch failure mode, exact optimal
planning with the lexicographic tie-break, Traceparent/Recorder attribution
and cross-round concurrency against a controlled blocking loopback backend.

Run::

    python3 -B -m unittest test_batch -v
"""
import base64
import json
import socket
import threading
import time
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

from tracing import BatchGateway, Recorder


FAR_FUTURE_NS = 60 * 10**12


def b64encode(data):
    return base64.b64encode(data).decode('ascii')


def parent_header(trace_hex, span_hex, flags='01'):
    return f'00-{trace_hex}-{span_hex}-{flags}'


def compact_batch_payload(specs):
    """Independent re-implementation of the prescribed wire serialization."""
    entries = [
        {'request_id': rid, 'path': path, 'body': b64encode(body)}
        for rid, path, body in sorted(specs, key=lambda spec: spec[0])
    ]
    return json.dumps(entries, ensure_ascii=True,
                       separators=(',', ':')).encode('ascii')


def echo_response(raw):
    """Turn a request batch into a legal all-200 response echoing bodies."""
    items = json.loads(raw)
    return json.dumps(
        [{'request_id': item['request_id'],
          'status': 200,
          'body': item['body']} for item in items],
        separators=(',', ':')).encode('ascii')


class BatchBackend:
    """Threaded loopback POST /batch backend with a scripted handler.

    ``handler(tenant, traceparent, raw_body, parsed_items)`` returns
    ``(http_status, response_bytes)`` and may block on threading events.
    Every received request is recorded under :attr:`requests`.
    """

    def __init__(self, handler):
        self._handler = handler
        self.requests = []
        self.lock = threading.Lock()
        self._server = None
        self._thread = None
        self.port = None

    def start(self):
        backend = self

        class BatchHandler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get('Content-Length', '0') or 0)
                raw = self.rfile.read(length)
                tenant = self.headers.get('X-Batch-Tenant')
                traceparent = self.headers.get('Traceparent')
                try:
                    parsed = json.loads(raw)
                except (ValueError, TypeError):
                    parsed = None
                with backend.lock:
                    backend.requests.append({
                        'tenant': tenant,
                        'traceparent': traceparent,
                        'raw': raw,
                        'items': parsed,
                    })
                try:
                    status, body = backend._handler(
                        tenant, traceparent, raw, parsed)
                except Exception as exc:  # pragma: no cover - harness safety
                    status, body = 500, f'handler error: {exc}'.encode()
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, fmt, *args):
                pass

        self._server = ThreadingHTTPServer(('127.0.0.1', 0), BatchHandler)
        self.port = self._server.server_port
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={'poll_interval': 0.01}, daemon=True)
        self._thread.start()
        return self.port

    def stop(self):
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._thread.join(timeout=5)

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.stop()

    def snapshots(self):
        with self.lock:
            return list(self.requests)

    def wait_request_count(self, count, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                if len(self.requests) >= count:
                    return True
            time.sleep(0.005)
        return False


@contextmanager
def closing_socket_server():
    """Accept connections, consume headers, then close without replying."""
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


def free_tcp_port():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(('127.0.0.1', 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_for_state(gateway, request_id, states, timeout=5.0):
    deadline = time.monotonic() + timeout
    result = None
    while time.monotonic() < deadline:
        result = gateway.result(request_id)
        if result is not None and result['state'] in states:
            return result
        time.sleep(0.005)
    return result


class ManualClock:
    def __init__(self, value=1000):
        self.value = value

    def __call__(self):
        return self.value

    def set(self, value):
        self.value = value


class ScenarioOnePlanningAndTraceTests(unittest.TestCase):
    """Minimal self-test 1: six 162/135/81/54/54/54 items, two batches."""

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.recorder = Recorder(Path(self.temp.name) / 'spans.db')
        self.backend = BatchBackend(
            lambda tenant, tp, raw, items: (200, echo_response(raw)))
        self.port = self.backend.start()
        self.gateway = BatchGateway(self.recorder, '127.0.0.1', self.port)

    def tearDown(self):
        self.backend.stop()
        self.temp.cleanup()

    def test_six_items_pack_into_exactly_two_canonical_batches(self):
        sizes = [162, 135, 81, 54, 54, 54]
        upstream = {}
        for index, size in enumerate(sizes, start=1):
            request_id = f'id{index:06d}'
            trace = f'{index:032x}'
            span = f'{0x1000000000000000 + index:016x}'
            upstream[request_id] = (trace, span)
            self.gateway.submit(
                request_id, 'tenant-a', '/p', b'z' * size,
                deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS,
                parent=parent_header(trace, span))

        # Another tenant: one live item, one already due, one cancelled.
        self.gateway.submit(
            'tb-ok', 'tenant-b', '/p', b'good',
            deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS, parent=None)
        self.gateway.submit('tb-exp', 'tenant-b', '/p', b'expired',
                            deadline_ns=0, parent=None)
        self.gateway.submit(
            'tb-cancel', 'tenant-b', '/p', b'cancelled',
            deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS, parent=None)
        self.assertTrue(self.gateway.cancel('tb-cancel'))
        self.assertTrue(self.gateway.cancel('tb-cancel'))  # duplicate cancel

        batch_ids = self.gateway.flush()

        # Tenant order concatenation: tenant-a's two batches then tenant-b's.
        self.assertEqual(len(batch_ids), 3)
        self.assertTrue(self.backend.wait_request_count(3))
        snapshots = self.backend.snapshots()
        self.assertEqual(len(snapshots), 3)

        a_requests = [r for r in snapshots if r['tenant'] == 'tenant-a']
        b_requests = [r for r in snapshots if r['tenant'] == 'tenant-b']
        self.assertEqual(len(a_requests), 2)
        self.assertEqual(len(b_requests), 1)

        # The exact lexicographically smallest optimal partition found by
        # the size proof: {162,54,54} and {135,81,54}, each 505 bytes.
        size_by_id = {f'id{i:06d}': size
                      for i, size in enumerate(sizes, start=1)}
        expected_groups = [
            ('id000001', 'id000004', 'id000005'),
            ('id000002', 'id000003', 'id000006'),
        ]
        a_records_sorted = sorted(
            a_requests,
            key=lambda r: tuple(it['request_id'] for it in r['items']))
        actual_groups = [tuple(it['request_id'] for it in r['items'])
                         for r in a_records_sorted]
        self.assertEqual(actual_groups, expected_groups)

        for record, group in zip(a_records_sorted, expected_groups):
            specs = [(rid, '/p', b'z' * size_by_id[rid]) for rid in group]
            self.assertEqual(record['raw'], compact_batch_payload(specs))
            self.assertLessEqual(len(record['raw']), 512)
            self.assertIn(record['traceparent'].split('-')[1], batch_ids)

        # Every six items came back done with its exact application body.
        for index, size in enumerate(sizes, start=1):
            request_id = f'id{index:06d}'
            result = self.gateway.result(request_id)
            self.assertEqual(result['state'], 'done', request_id)
            self.assertEqual(result['status'], 200)
            self.assertEqual(result['body'], b'z' * size)
            self.assertIsNotNone(result['batch_id'])

        # The extra tenant only delivered its live item.
        self.assertEqual(self.gateway.result('tb-ok')['state'], 'done')
        self.assertEqual(self.gateway.result('tb-ok')['body'], b'good')
        self.assertEqual(self.gateway.result('tb-exp')['state'], 'expired')
        self.assertIsNone(self.gateway.result('tb-exp')['batch_id'])
        self.assertEqual(self.gateway.result('tb-cancel')['state'], 'cancelled')
        self.assertIsNone(self.gateway.result('tb-cancel')['batch_id'])
        delivered_b_ids = {it['request_id'] for r in b_requests for it in r['items']}
        self.assertEqual(delivered_b_ids, {'tb-ok'})

        # Exactly one real POST per planned batch and distinct physical traces.
        physical_traces = [r['traceparent'].split('-')[1] for r in snapshots]
        self.assertEqual(len(set(physical_traces)), 3)
        self.assertEqual(set(physical_traces), set(batch_ids))

    def test_trace_links_and_recorder_keep_each_original_parent(self):
        sizes = [162, 135, 81, 54, 54, 54]
        upstream = {}
        for index, size in enumerate(sizes, start=1):
            request_id = f'id{index:06d}'
            trace = f'{index:032x}'
            span = f'{0x1000000000000000 + index:016x}'
            upstream[request_id] = (trace, span)
            self.gateway.submit(
                request_id, 'tenant-a', '/p', b'z' * size,
                deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS,
                parent=parent_header(trace, span))
        self.gateway.submit(
            'root-item', 'tenant-c', '/p', b'root',
            deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS, parent=None)

        batch_ids = self.gateway.flush()
        self.backend.wait_request_count(3)

        snapshots = self.backend.snapshots()
        for batch_id in batch_ids:
            links = self.gateway.batch_links(batch_id)
            self.assertIsNotNone(links)
            member_ids = [rid for rid, _ in links['members']]
            self.assertEqual(member_ids, sorted(member_ids))

            # The link traceparent is exactly the physical header sent.
            wire = next(r for r in snapshots
                        if r['traceparent'].split('-')[1] == batch_id)
            self.assertEqual(wire['traceparent'], links['traceparent'])
            self.assertEqual(wire['tenant'],
                             self.gateway.result(links['members'][0][0])['tenant'])

            # Exactly one root span per physical batch: batch-http with the
            # real backend status (200 here).
            physical_rows = self.recorder.trace(batch_id)
            self.assertEqual(
                [row for row in physical_rows if row[2] == 'batch-http'],
                [(links['traceparent'].split('-')[2], None,
                  'batch-http', 200)])
            self.assertEqual(
                [row for row in physical_rows if row[1] is None],
                [(links['traceparent'].split('-')[2], None,
                  'batch-http', 200)])

            for request_id, logical_header in links['members']:
                result = self.gateway.result(request_id)
                self.assertEqual(result['traceparent'], logical_header)
                parts = logical_header.split('-')
                self.assertEqual(len(parts), 4)
                logical_trace, logical_span = parts[1], parts[2]
                trace_rows = self.recorder.trace(logical_trace)
                gateway_rows = [row for row in trace_rows
                                if row[2] == 'batch-gateway']
                if request_id in upstream:
                    up_trace, up_span = upstream[request_id]
                    self.assertEqual(logical_trace, up_trace)
                    self.assertEqual(
                        gateway_rows,
                        [(logical_span, up_span, 'batch-gateway', 200)])
                else:
                    # parent=None -> the logical span is a fresh root.
                    self.assertEqual(
                        gateway_rows,
                        [(logical_span, None, 'batch-gateway', 200)])


class ScenarioTwoResponseTests(unittest.TestCase):
    """Minimal self-test 2: duplicate id failure and partial shuffled results."""

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.recorder = Recorder(Path(self.temp.name) / 'spans.db')
        self.backend = BatchBackend(self.scripted_handler)
        self.port = self.backend.start()
        self.gateway = BatchGateway(self.recorder, '127.0.0.1', self.port)

    def tearDown(self):
        self.backend.stop()
        self.temp.cleanup()

    @staticmethod
    def scripted_handler(tenant, traceparent, raw, items):
        ids = [item['request_id'] for item in items] if items else []
        if 'd1' in ids:
            # One legal element followed by a duplicate of the same id.
            body = json.dumps([
                {'request_id': 'd1', 'status': 200, 'body': b64encode(b'one')},
                {'request_id': 'd1', 'status': 200, 'body': b64encode(b'dup')},
            ]).encode('ascii')
            return 200, body
        if 'p1' in ids:
            # Shuffled partial array, including a real 503 application status.
            body = json.dumps([
                {'request_id': 'p2', 'status': 503, 'body': b64encode(b'busy')},
                {'request_id': 'p1', 'status': 200, 'body': b64encode(b'ok-body')},
            ]).encode('ascii')
            return 200, body
        return 200, b'[]'

    def test_duplicate_id_fails_whole_batch_and_partial_results_hold(self):
        for request_id in ('d1', 'd2'):
            self.gateway.submit(
                request_id, 'tenant-d', '/p', b'd-body',
                deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)
        for request_id in ('p1', 'p2', 'p3'):
            self.gateway.submit(
                request_id, 'tenant-p', '/p', b'p-body',
                deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)

        batch_ids = self.gateway.flush()
        self.assertEqual(len(batch_ids), 2)
        self.backend.wait_request_count(2)

        # Duplicate response id -> every member transport_error, no winners.
        for request_id in ('d1', 'd2'):
            result = self.gateway.result(request_id)
            self.assertEqual(result['state'], 'transport_error')
            self.assertIsNone(result['status'])
            self.assertIsNone(result['body'])
            self.assertIsNotNone(result['batch_id'])
            logical_trace = result['traceparent'].split('-')[1]
            rows = [r for r in self.recorder.trace(logical_trace)
                    if r[2] == 'batch-gateway']
            self.assertEqual(rows[0][3], 502)

        failed_batch = self.gateway.result('d1')['batch_id']
        self.assertEqual(
            [row for row in self.recorder.trace(failed_batch)
             if row[2] == 'batch-http'],
            [(self.gateway.batch_links(failed_batch)['traceparent']
              .split('-')[2], None, 'batch-http', 200)])
        self.assertEqual(
            self.gateway.batch_links(failed_batch)['members'],
            (('d1', self.gateway.result('d1')['traceparent']),
             ('d2', self.gateway.result('d2')['traceparent'])))

        # Partial shuffled results with a 503 are preserved per member.
        p1 = self.gateway.result('p1')
        p2 = self.gateway.result('p2')
        p3 = self.gateway.result('p3')
        self.assertEqual((p1['state'], p1['status'], p1['body']),
                         ('done', 200, b'ok-body'))
        self.assertEqual((p2['state'], p2['status'], p2['body']),
                         ('done', 503, b'busy'))
        self.assertEqual((p3['state'], p3['status'], p3['body']),
                         ('missing_result', None, None))
        p_batch = p1['batch_id']
        self.assertEqual(p_batch, p2['batch_id'])
        self.assertEqual(p_batch, p3['batch_id'])
        self.assertEqual(
            self.gateway.batch_links(p_batch)['members'],
            (('p1', p1['traceparent']),
             ('p2', p2['traceparent']),
             ('p3', p3['traceparent'])))
        # Logical span statuses follow the real outcomes.
        expected_status = {'p1': 200, 'p2': 503, 'p3': 502}
        for request_id, expected in expected_status.items():
            result = self.gateway.result(request_id)
            logical_span = result['traceparent'].split('-')[2]
            rows = [r for r in self.recorder.trace(
                result['traceparent'].split('-')[1]) if r[2] == 'batch-gateway']
            self.assertEqual(rows, [(logical_span, None,
                                     'batch-gateway', expected)])

        # A follow-up flush with no new submissions sends nothing.
        self.assertEqual(self.gateway.flush(), ())
        time.sleep(0.1)
        self.assertEqual(len(self.backend.snapshots()), 2)

    def test_empty_response_array_marks_all_missing(self):
        backend = BatchBackend(lambda *args: (200, b'[]'))
        port = backend.start()
        try:
            recorder = Recorder(Path(self.temp.name) / 'r2.db')
            gateway = BatchGateway(recorder, '127.0.0.1', port)
            gateway.submit('m1', 't', '/p', b'a',
                           deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)
            gateway.submit('m2', 't', '/p', b'b',
                           deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)
            gateway.flush()
            self.assertEqual(gateway.result('m1')['state'], 'missing_result')
            self.assertEqual(gateway.result('m2')['state'], 'missing_result')
        finally:
            backend.stop()


class BatchFailureModeTests(unittest.TestCase):
    def _gateway_with(self, handler, recorder):
        backend = BatchBackend(handler)
        port = backend.start()
        gateway = BatchGateway(recorder, '127.0.0.1', port)
        return backend, gateway

    def _submit_two(self, gateway):
        for rid in ('f1', 'f2'):
            gateway.submit(rid, 'tenant-f', '/p', b'body',
                           deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)

    def test_http_non_200_fails_batch_with_real_status_span(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        recorder = Recorder(Path(temp.name) / 's.db')
        backend, gateway = self._gateway_with(
            lambda *args: (500, b'internal error'), recorder)
        self.addCleanup(backend.stop)
        self._submit_two(gateway)
        batch_ids = gateway.flush()
        self.assertEqual(len(batch_ids), 1)
        for rid in ('f1', 'f2'):
            self.assertEqual(gateway.result(rid)['state'], 'transport_error')
        rows = recorder.trace(batch_ids[0])
        self.assertEqual([r for r in rows if r[2] == 'batch-http'],
                         [(rows[0][0], None, 'batch-http', 500)])

    def test_connection_refused_is_transport_error_and_502_span(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        recorder = Recorder(Path(temp.name) / 's.db')
        dead_port = free_tcp_port()
        gateway = BatchGateway(recorder, '127.0.0.1', dead_port)
        self._submit_two(gateway)
        batch_ids = gateway.flush()
        self.assertEqual(len(batch_ids), 1)
        for rid in ('f1', 'f2'):
            self.assertEqual(gateway.result(rid)['state'], 'transport_error')
        rows = recorder.trace(batch_ids[0])
        self.assertEqual([r for r in rows if r[2] == 'batch-http'],
                         [(rows[0][0], None, 'batch-http', 502)])

    def test_server_closes_without_response_is_transport_error(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        recorder = Recorder(Path(temp.name) / 's.db')
        with closing_socket_server() as port:
            gateway = BatchGateway(recorder, '127.0.0.1', port)
            self._submit_two(gateway)
            batch_ids = gateway.flush()
            self.assertEqual(len(batch_ids), 1)
            for rid in ('f1', 'f2'):
                self.assertEqual(gateway.result(rid)['state'],
                                 'transport_error')
            rows = recorder.trace(batch_ids[0])
            self.assertEqual([r for r in rows if r[2] == 'batch-http'][0][3],
                             502)

    def test_oversized_response_fails_batch(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        recorder = Recorder(Path(temp.name) / 's.db')
        backend, gateway = self._gateway_with(
            lambda *args: (200, b'x' * 2049), recorder)
        self.addCleanup(backend.stop)
        self._submit_two(gateway)
        gateway.flush()
        for rid in ('f1', 'f2'):
            self.assertEqual(gateway.result(rid)['state'], 'transport_error')

    def test_malformed_and_structurally_invalid_responses_fail_batch(self):
        bad_responses = [
            (200, b'not json'),
            (200, b'{"not": "an array"}'),
            (200, json.dumps([{'request_id': 'f1', 'status': 200,
                              'body': b64encode(b'x'), 'extra': 1}]).encode()),
            (200, json.dumps([{'request_id': 'f1', 'status': 199,
                              'body': b64encode(b'x')}]).encode()),
            (200, json.dumps([{'request_id': 'f1', 'status': 600,
                              'body': b64encode(b'x')}]).encode()),
            (200, json.dumps([{'request_id': 'f1', 'status': True,
                              'body': b64encode(b'x')}]).encode()),
            (200, json.dumps([{'request_id': 'unknown', 'status': 200,
                              'body': b64encode(b'x')}]).encode()),
            (200, json.dumps([{'request_id': 'f1', 'status': 200,
                              'body': 'not base64!!'}]).encode()),
            (200, json.dumps([{'request_id': 'f1', 'status': 200,
                              'body': b64encode(b'x' * 193)}]).encode()),
            (200, json.dumps([{'request_id': 'f1', 'status': '200',
                              'body': b64encode(b'x')}]).encode()),
        ]
        for index, (status, body) in enumerate(bad_responses):
            temp = TemporaryDirectory()
            try:
                recorder = Recorder(Path(temp.name) / f's{index}.db')
                backend = BatchBackend(lambda *a, _s=status, _b=body: (_s, _b))
                port = backend.start()
                gateway = BatchGateway(recorder, '127.0.0.1', port)
                try:
                    self._submit_two(gateway)
                    gateway.flush()
                    for rid in ('f1', 'f2'):
                        state = gateway.result(rid)['state']
                        self.assertEqual(
                            state, 'transport_error',
                            f'case {index}: {body[:80]!r} -> {state}')
                finally:
                    backend.stop()
            finally:
                temp.cleanup()

    def test_one_batch_failure_does_not_change_other_batch(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        recorder = Recorder(Path(temp.name) / 's.db')

        def handler(tenant, tp, raw, items):
            ids = [it['request_id'] for it in items]
            if 'good1' in ids:
                return 200, echo_response(raw)
            return 503, b'backend down'

        backend = BatchBackend(handler)
        port = backend.start()
        self.addCleanup(backend.stop)
        gateway = BatchGateway(recorder, '127.0.0.1', port)
        gateway.submit('good1', 'tenant-good', '/p', b'ok',
                       deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)
        gateway.submit('bad1', 'tenant-bad', '/p', b'x',
                       deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)
        gateway.flush()
        self.assertEqual(gateway.result('good1')['state'], 'done')
        self.assertEqual(gateway.result('good1')['status'], 200)
        self.assertEqual(gateway.result('bad1')['state'], 'transport_error')


class ScenarioThreeConcurrencyTests(unittest.TestCase):
    """Minimal self-test 3: blocked round overlaps a second flush."""

    def test_new_round_completes_while_previous_batch_is_blocked(self):
        gate = threading.Event()
        blocked_seen = threading.Event()

        def handler(tenant, traceparent, raw, items):
            ids = [item['request_id'] for item in items] if items else []
            if 'slow1' in ids:
                blocked_seen.set()
                gate.wait(15)
                body = json.dumps([{
                    'request_id': 'slow1', 'status': 200,
                    'body': b64encode(b'slow-application-result')}]).encode()
                return 200, body
            return 200, echo_response(raw)

        with TemporaryDirectory() as temp:
            recorder = Recorder(Path(temp) / 's.db')
            with BatchBackend(handler) as backend:
                gateway = BatchGateway(recorder, '127.0.0.1', backend.port)
                gateway.submit(
                    'slow1', 'tenant-slow', '/p', b'slow-request',
                    deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)

                first_flush = threading.Thread(target=gateway.flush)
                first_flush.start()
                self.assertTrue(blocked_seen.wait(5))

                slow = wait_for_state(gateway, 'slow1', {'sent', 'done'}, 5)
                self.assertEqual(slow['state'], 'sent')
                blocked_batch = slow['batch_id']
                self.assertIsNotNone(blocked_batch)

                # Claimed items cannot be cancelled.
                self.assertFalse(gateway.cancel('slow1'))
                # Links remain usable while the response is blocked.
                links = gateway.batch_links(blocked_batch)
                self.assertEqual(links['members'],
                                 (('slow1', slow['traceparent']),))

                # A new submission is registered and served by a second round.
                gateway.submit(
                    'fast1', 'tenant-fast', '/p', b'fast-request',
                    deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)
                second_ids = gateway.flush()
                self.assertEqual(len(second_ids), 1)
                fast = gateway.result('fast1')
                self.assertEqual(fast['state'], 'done')
                self.assertEqual(fast['status'], 200)
                self.assertEqual(fast['body'], b'fast-request')
                self.assertNotEqual(fast['batch_id'], blocked_batch)

                # The first round is still blocked and has sent its batch once.
                self.assertTrue(first_flush.is_alive())
                gate.set()
                first_flush.join(timeout=5)
                self.assertFalse(first_flush.is_alive())

                slow_final = gateway.result('slow1')
                self.assertEqual(slow_final['state'], 'done')
                self.assertEqual(slow_final['status'], 200)
                self.assertEqual(slow_final['body'],
                                 b'slow-application-result')

                snapshots = backend.snapshots()
                self.assertEqual(len(snapshots), 2)
                slow_hits = [r for r in snapshots
                             if any(it['request_id'] == 'slow1'
                                    for it in (r['items'] or []))]
                fast_hits = [r for r in snapshots
                             if any(it['request_id'] == 'fast1'
                                    for it in (r['items'] or []))]
                self.assertEqual(len(slow_hits), 1)
                self.assertEqual(len(fast_hits), 1)

                # The now-terminal item still cannot be cancelled.
                self.assertFalse(gateway.cancel('slow1'))

    def test_parallel_flush_sends_each_item_once(self):
        def handler(tenant, tp, raw, items):
            return 200, echo_response(raw)

        with TemporaryDirectory() as temp:
            recorder = Recorder(Path(temp) / 's.db')
            with BatchBackend(handler) as backend:
                gateway = BatchGateway(recorder, '127.0.0.1', backend.port)
                for index in range(10):
                    gateway.submit(
                        f'p{index:02d}', f'tenant-{index % 3}', '/p',
                        b'x' * (index + 1),
                        deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)

                results = []
                results_lock = threading.Lock()

                def call_flush():
                    ids = gateway.flush()
                    with results_lock:
                        results.append(ids)

                threads = [threading.Thread(target=call_flush)
                           for _ in range(6)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(timeout=10)

                non_empty = [ids for ids in results if ids]
                self.assertEqual(len(non_empty), 1)
                total_batches = len(non_empty[0])
                self.assertGreaterEqual(total_batches, 1)
                self.assertTrue(backend.wait_request_count(total_batches))
                snapshots = backend.snapshots()
                all_ids = [it['request_id']
                           for r in snapshots for it in r['items']]
                self.assertEqual(sorted(all_ids),
                                 [f'p{i:02d}' for i in range(10)])
                self.assertEqual(len(all_ids), len(set(all_ids)))
                for index in range(10):
                    self.assertEqual(
                        gateway.result(f'p{index:02d}')['state'], 'done')


class ValidationAndCapTests(unittest.TestCase):
    # Fixed clock well below every "live" deadline used in this class.
    CLOCK_NOW = 1_000_000
    LIVE_DEADLINE = 10_000_000

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.recorder = Recorder(Path(self.temp.name) / 'spans.db')
        # No server is needed: validation/cap paths never perform I/O.
        self.clock = ManualClock(self.CLOCK_NOW)
        self.gateway = BatchGateway(
            self.recorder, '127.0.0.1', free_tcp_port(), clock=self.clock)

    def tearDown(self):
        self.temp.cleanup()

    def assertValueErrorOnSubmit(self, **overrides):
        kwargs = dict(
            request_id='req-1', tenant='tenant', path='/p', body=b'body',
            deadline_ns=self.LIVE_DEADLINE, parent=None)
        kwargs.update(overrides)
        with self.assertRaises(ValueError):
            self.gateway.submit(**kwargs)

    def test_parameter_validation(self):
        for bad_id in ('', 'a' * 17, 'has space', 'a.b', 'réq', 'id/1',
                       123, None):
            self.assertValueErrorOnSubmit(request_id=bad_id)
        for bad_tenant in ('', 't' * 17, 'ten.ant', 't enant'):
            self.assertValueErrorOnSubmit(tenant=bad_tenant)
        for bad_path in ('', 'p', '/' + 'a' * 33, '/bad.dot',
                         '/has space', 'a/path', 42):
            self.assertValueErrorOnSubmit(path=bad_path)
        for bad_body in (b'x' * 193, 'not-bytes', 123, [b'x']):
            self.assertValueErrorOnSubmit(body=bad_body)
        for bad_deadline in (-1, 1.0, True, '100', None):
            self.assertValueErrorOnSubmit(deadline_ns=bad_deadline)
        for bad_parent in ('00-invalid', '01-' + 'a' * 32 + '-' + 'b' * 16
                           + '-01', '00-' + '0' * 32 + '-' + 'b' * 16
                           + '-01', 123):
            self.assertValueErrorOnSubmit(parent=bad_parent)

        # Boundary-legal values are accepted.
        self.gateway.submit('a' * 16, 'A_z-0', '/a/b_c-d', b'',
                            deadline_ns=0,
                            parent='00-' + 'a' * 32 + '-' + 'b' * 16 + '-00')
        self.assertEqual(self.gateway.result('a' * 16)['state'], 'expired')

    def test_duplicate_id_raises_and_registers_nothing_new(self):
        self.gateway.submit('dup', 't', '/p', b'a', deadline_ns=self.LIVE_DEADLINE)
        with self.assertRaises(ValueError):
            self.gateway.submit('dup', 't', '/p', b'b', deadline_ns=self.LIVE_DEADLINE)
        self.assertIsNotNone(self.gateway.result('dup'))
        self.assertEqual(self.gateway.result('dup')['body'], None)
        self.assertEqual(self.gateway.result('dup')['state'], 'queued')

    def test_256_registered_id_cap(self):
        for index in range(256):
            rid = f'id{index:08d}'
            # Spread across tenants only to keep this about the id cap; the
            # per-tenant quota turns most into rejected_quota registrations,
            # which still consume an registered-id slot.
            self.gateway.submit(rid, f't{index % 8}', '/p', b'x',
                                deadline_ns=self.LIVE_DEADLINE)
        with self.assertRaises(ValueError):
            self.gateway.submit('one-too-many', 't0', '/p', b'x',
                                deadline_ns=self.LIVE_DEADLINE)
        self.assertIsNone(self.gateway.result('one-too-many'))

    def test_8_tenant_cap(self):
        for index in range(8):
            self.gateway.submit(f'r{index}', f'tenant-{index}', '/p', b'x',
                                deadline_ns=self.LIVE_DEADLINE)
        with self.assertRaises(ValueError):
            self.gateway.submit('r9', 'tenant-8', '/p', b'x',
                                deadline_ns=self.LIVE_DEADLINE)

    def test_per_tenant_candidate_quota_and_release_on_cancel(self):
        for index in range(12):
            self.gateway.submit(f'q{index:02d}', 'quota-tenant', '/p', b'x',
                                deadline_ns=self.LIVE_DEADLINE)
        thirteenth = self.gateway.submit('q12', 'quota-tenant', '/p', b'x',
                                         deadline_ns=self.LIVE_DEADLINE)
        self.assertEqual(thirteenth, 'q12')
        self.assertEqual(self.gateway.result('q12')['state'],
                         'rejected_quota')
        # Rejected quota items do not occupy a candidate slot and cannot cancel.
        self.assertFalse(self.gateway.cancel('q12'))

        # Cancelling one queued item frees exactly one slot.
        self.assertTrue(self.gateway.cancel('q00'))
        self.assertEqual(self.gateway.result('q00')['state'], 'cancelled')
        self.gateway.submit('q13', 'quota-tenant', '/p', b'x',
                            deadline_ns=self.LIVE_DEADLINE)
        self.assertEqual(self.gateway.result('q13')['state'], 'queued')

        # The slot is full again: another live submission is rejected quota.
        self.gateway.submit('q14', 'quota-tenant', '/p', b'x',
                            deadline_ns=self.LIVE_DEADLINE)
        self.assertEqual(self.gateway.result('q14')['state'],
                         'rejected_quota')

    def test_cancel_unknown_and_non_queued_states(self):
        self.assertFalse(self.gateway.cancel('ghost'))
        self.gateway.submit('due', 't', '/p', b'x', deadline_ns=0)
        self.assertEqual(self.gateway.result('due')['state'], 'expired')
        self.assertFalse(self.gateway.cancel('due'))
        self.gateway.submit('rej', 't2', '/p', b'x', deadline_ns=self.LIVE_DEADLINE)
        # Fill t2's quota to force rejected_quota.
        for index in range(12):
            self.gateway.submit(f'q{index}', 't2', '/p', b'x',
                                deadline_ns=self.LIVE_DEADLINE)
        # 'rej' was the first t2 item and is queued; the next 11 fill it.
        # The 13th t2 submission is rejected.
        self.gateway.submit('rej-extra', 't2', '/p', b'x',
                             deadline_ns=self.LIVE_DEADLINE)
        self.assertEqual(self.gateway.result('rej-extra')['state'],
                         'rejected_quota')
        self.assertFalse(self.gateway.cancel('rej-extra'))

    def test_clock_boundary_used_at_submit_and_claim(self):
        clock = ManualClock(1000)
        with TemporaryDirectory() as temp:
            recorder = Recorder(Path(temp) / 's.db')
            with BatchBackend(lambda t, tp, raw, items: (200, echo_response(raw))) as backend:
                gateway = BatchGateway(recorder, '127.0.0.1', backend.port,
                                       clock=clock)
                # deadline == clock at submit -> immediately expired (>=).
                gateway.submit('at-submit', 't', '/p', b'a', deadline_ns=1000)
                self.assertEqual(gateway.result('at-submit')['state'],
                                 'expired')
                # deadline one tick ahead -> queued.
                gateway.submit('at-claim', 't', '/p', b'b', deadline_ns=1001)
                self.assertEqual(gateway.result('at-claim')['state'], 'queued')
                # Advance to the deadline before flush: claim-time expiry.
                clock.set(1001)
                self.assertEqual(gateway.flush(), ())
                self.assertEqual(gateway.result('at-claim')['state'],
                                 'expired')
                # Nothing was sent.
                self.assertEqual(backend.snapshots(), [])

                # A fresh item with a future deadline is sent with claim time.
                clock.set(2000)
                gateway.submit('live', 't', '/p', b'c', deadline_ns=5000)
                ids = gateway.flush()
                self.assertEqual(len(ids), 1)
                self.assertEqual(gateway.result('live')['state'], 'done')

    def test_bad_clock_return_raises_value_error(self):
        def bad_clock():
            return -1

        gateway = BatchGateway(self.recorder, '127.0.0.1',
                              free_tcp_port(), clock=bad_clock)
        with self.assertRaises(ValueError):
            gateway.submit('x', 't', '/p', b'a', deadline_ns=10)

    def test_constructor_validation(self):
        with self.assertRaises(ValueError):
            BatchGateway(object(), '127.0.0.1', 1)
        with self.assertRaises(ValueError):
            BatchGateway(self.recorder, '', 1)
        with self.assertRaises(ValueError):
            BatchGateway(self.recorder, '127.0.0.1', 0)
        with self.assertRaises(ValueError):
            BatchGateway(self.recorder, '127.0.0.1', 65536)
        with self.assertRaises(ValueError):
            BatchGateway(self.recorder, '127.0.0.1', 1, clock=42)


class PlanningTieBreakUnitTests(unittest.TestCase):
    def test_individual_oversize_combination_rules(self):
        # 192-byte bodies are still legal as singleton batches (307 bytes
        # wire), but two maximal bodies cannot share a 512-byte batch.
        with TemporaryDirectory() as temp:
            recorder = Recorder(Path(temp) / 's.db')
            with BatchBackend(lambda t, tp, raw, items: (200, echo_response(raw))) as backend:
                gateway = BatchGateway(recorder, '127.0.0.1', backend.port)
                gateway.submit('big1', 't', '/p', b'a' * 192,
                               deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)
                gateway.submit('big2', 't', '/p', b'b' * 192,
                               deadline_ns=time.monotonic_ns() + FAR_FUTURE_NS)
                ids = gateway.flush()
                self.assertEqual(len(ids), 2)
                snapshots = backend.snapshots()
                self.assertEqual(len(snapshots), 2)
                for record in snapshots:
                    self.assertLessEqual(len(record['raw']), 512)
                    self.assertEqual(len(record['items']), 1)
                for rid in ('big1', 'big2'):
                    result = gateway.result(rid)
                    self.assertEqual(result['state'], 'done')
                    self.assertEqual(len(result['body']), 192)


if __name__ == '__main__':
    unittest.main(verbosity=2)
