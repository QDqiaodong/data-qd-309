"""Acceptance tests for :class:`tracing.WorkflowGate`.

Covers the mandated loopback scenarios:

* opposite A→B and B→A workflows submitted behind an explicit synchronization
  point both complete with correct parent/child span links, while an
  independent D workflow (no shared service) finishes first;
* a second B-only workflow waits while a B application is blocked, then
  completes once the first B application ends even though its HTTP response
  is still held; a real complete 503 drives the declared fallback C;
* a 503 whose declared Content-Length exceeds the actual body collapses to a
  local 502, never invokes C, yet the original B span still records 503.

It also covers plan/registration validation, the instance caps, the call()
guard, unhandled application exceptions (500), disconnect and oversized-body
transport failures (502 without fallback), and trace/span attribution.

Run::

    python3 -B -m unittest test_workflow -v
"""
import socket
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

from tracing import MAX_BODY, Recorder, WorkflowGate


FAR_WAIT = 10.0


def wait_result(gate, workflow_id, timeout=FAR_WAIT):
    """Block until a workflow reaches a terminal state and return its result."""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = gate.result(workflow_id)
        if result is not None:
            return result
        time.sleep(0.005)
    raise AssertionError(f'workflow {workflow_id} did not finish')


def wait_event(event, name, timeout=FAR_WAIT):
    if not event.wait(timeout):
        raise AssertionError(f'timed out waiting for {name}')


def serve(gate, service, application):
    """Start a ThreadingHTTPServer using the gate's handler class."""
    server = ThreadingHTTPServer(
        ('127.0.0.1', 0), gate.handler(service, application))
    thread = threading.Thread(
        target=server.serve_forever, kwargs={'poll_interval': 0.01},
        daemon=True)
    thread.start()
    return server, server.server_port, thread


def shutdown(server, thread):
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


class CountingApp:
    """A leaf-style application that counts invocations and signals finish."""

    def __init__(self, name, body=None, done=None):
        self.name = name
        self.body = body if body is not None else name.encode()
        self.done = done
        self.lock = threading.Lock()
        self.calls = 0

    def __call__(self, path, context, call):
        with self.lock:
            self.calls += 1
        if self.done is not None:
            self.done.set()
        return 200, self.body


class OppositeWorkflowTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.recorder = Recorder(Path(self._temp.name) / 'spans.db')
        self.gate = WorkflowGate(self.recorder)
        self.servers = []

    def tearDown(self):
        for server, thread in self.servers:
            shutdown(server, thread)
        self._temp.cleanup()

    def _start(self, service, app):
        server, port, thread = serve(self.gate, service, app)
        self.gate.register(service, port)
        self.servers.append((server, thread))
        return port

    def test_opposite_workflows_complete_and_independent_d_finishes_first(self):
        entry_a = threading.Event()
        entry_b = threading.Event()
        release_entries = threading.Event()
        submitted_ab = threading.Event()
        submitted_ba = threading.Event()
        done_a = threading.Event()
        done_b = threading.Event()
        done_d = threading.Event()

        c_app = CountingApp('C')

        def a_app(path, context, call):
            if path == '/a-root':
                entry_a.set()
                wait_event(submitted_ab, 'A→B submitted')
                wait_event(release_entries, 'entry release')
                status, body = call()          # declared primary B, fallback C
                done_a.set()
                return status, body
            return 200, b'a-other'

        def b_app(path, context, call):
            if path == '/b-root':
                entry_b.set()
                wait_event(submitted_ba, 'B→A submitted')
                wait_event(release_entries, 'entry release')
                status, body = call()          # declared primary A
                done_b.set()
                return status, body
            return 200, b'b-other'

        def d_app(path, context, call):
            done_d.set()
            return 200, b'd'

        self._start('A', a_app)
        self._start('B', b_app)
        self._start('C', c_app)
        self._start('D', d_app)

        # A's primary is B and its fallback is C.
        plan_ab = ('A', '/a-root',
                   ('B', '/b-child', None, None),
                   ('C', '/c-child', None, None))
        # B's primary is A (no fallback).
        plan_ba = ('B', '/b-root',
                   ('A', '/a-child', None, None),
                   None)
        plan_d = ('D', '/d-root', None, None)

        wf_ab, state_ab = self.gate.submit(plan_ab)
        self.assertEqual(state_ab, 'dispatched')
        wait_event(entry_a, 'A entry')
        submitted_ab.set()

        errors = []

        def submit_ba():
            try:
                wf_ba, state_ba = self.gate.submit(plan_ba)
                self.assertEqual(state_ba, 'dispatched')
                submitted_ba.set()
                wait_event(entry_b, 'B entry')
                result_ba.append(self.gate.result(wf_ba)
                                 if False else wait_result(self.gate, wf_ba))
            except Exception as exc:  # pragma: no cover - harness safety
                errors.append(exc)

        result_ba = []
        thread_ba = threading.Thread(target=submit_ba, daemon=True)
        thread_ba.start()
        wait_event(submitted_ba, 'B→A submission')
        # Both submissions have happened before either entry point proceeds.
        self.assertTrue(submitted_ab.is_set() and submitted_ba.is_set())

        wf_d, state_d = self.gate.submit(plan_d)
        self.assertIn(state_d, ('dispatched', 'queued'))
        result_d = wait_result(self.gate, wf_d)

        release_entries.set()
        thread_ba.join(timeout=FAR_WAIT)
        self.assertFalse(thread_ba.is_alive())
        self.assertEqual(errors, [])

        result_ab = wait_result(self.gate, wf_ab)

        # The independent D workflow (no service in common with A/B/C)
        # finished while the two opposite entries were still synchronized.
        self.assertTrue(done_d.is_set())
        self.assertEqual(result_d, (200, b'd', result_d[2]))
        self.assertTrue(done_a.is_set() and done_b.is_set())

        # Both opposite workflows completed successfully (no deadlock).
        self.assertEqual(result_ab[0], 200)
        self.assertEqual(result_ba[0][0], 200)
        # The fallback C was never needed because both primaries answered 200.
        self.assertEqual(c_app.calls, 0)

        # Parent/child span links are correct within each trace.
        trace_ab = result_ab[2].split('-')[1]
        trace_ba = result_ba[0][2].split('-')[1]
        self.assertNotEqual(trace_ab, trace_ba)

        spans_ab = {row[0]: row for row in self.recorder.trace(trace_ab)}
        spans_ba = {row[0]: row for row in self.recorder.trace(trace_ba)}
        self.assertEqual(set(row[2] for row in spans_ab.values()), {'A', 'B'})
        self.assertEqual(set(row[2] for row in spans_ba.values()), {'A', 'B'})

        # The root is the one span whose recorded parent is None.
        root_a = next(span for span, row in spans_ab.items() if row[1] is None)
        self.assertEqual(spans_ab[root_a][2], 'A')
        child_b = next(span for span, row in spans_ab.items()
                       if row[2] == 'B')
        self.assertEqual(spans_ab[child_b][1], root_a)

        root_b = next(span for span, row in spans_ba.items() if row[1] is None)
        self.assertEqual(spans_ba[root_b][2], 'B')
        child_a = next(span for span, row in spans_ba.items()
                       if row[2] == 'A')
        self.assertEqual(spans_ba[child_a][1], root_b)

        # One span per actual application; every span carries the real status.
        self.assertTrue(all(row[3] == 200 for row in spans_ab.values()))
        self.assertTrue(all(row[3] == 200 for row in spans_ba.values()))


class FallbackAndBlockingTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.recorder = Recorder(Path(self._temp.name) / 'spans.db')
        self.gate = WorkflowGate(self.recorder)
        self.servers = []

    def tearDown(self):
        for server, thread in self.servers:
            shutdown(server, thread)
        self._temp.cleanup()

    def _start(self, service, app, handler_class=None):
        if handler_class is None:
            handler_class = self.gate.handler(service, app)
        server = ThreadingHTTPServer(('127.0.0.1', 0), handler_class)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        thread.start()
        self.gate.register(service, server.server_port)
        self.servers.append((server, thread))
        return server.server_port

    def test_blocked_b_waits_then_real_503_invokes_fallback_c(self):
        """Mandated fallback scenario with the B response held after app end."""
        block = threading.Event()
        b_entered = threading.Event()
        original_ended = threading.Event()
        release_original = threading.Event()
        second_app_done = threading.Event()
        c_calls = threading.Event()

        c_app = CountingApp('C', done=c_calls)

        def a_app(path, context, call):
            return call()              # primary B with fallback C

        def b_app(path, context, call):
            with b_state['lock']:
                b_state['count'] += 1
                ordinal = b_state['count']
            if ordinal == 1:
                # The original B application blocks while occupying its slot.
                b_entered.set()
                block.wait(FAR_WAIT)
                return 503, b'busy'
            # The second B workflow runs immediately once the slot frees.
            second_app_done.set()
            return 503, b'busy-second'

        b_state = {'lock': threading.Lock(), 'count': 0}

        class HoldingBHandler(self.gate.handler('B', b_app)):
            def _frame_response(self, context, status, body):
                if b_state['count'] == 1 and not original_ended.is_set():
                    # Application finished: the B slot is already released, but
                    # we keep the original HTTP response held on purpose.
                    original_ended.set()
                    release_original.wait(FAR_WAIT)
                super()._frame_response(context, status, body)

        self._start('A', a_app)
        self._start('B', b_app, handler_class=HoldingBHandler)
        self._start('C', c_app)

        plan = ('A', '/a',
                ('B', '/b', None, None),
                ('C', '/c', None, None))
        plan_b_only = ('B', '/b-only', None, None)

        # Submit the A→B (fallback C) workflow; B blocks.
        wf1, state1 = self.gate.submit(plan)
        self.assertEqual(state1, 'dispatched')
        wait_event(b_entered, 'blocked B application')

        # A second B-only workflow must queue behind the occupied B slot.
        wf2, state2 = self.gate.submit(plan_b_only)
        self.assertEqual(state2, 'queued')
        self.assertIsNone(self.gate.result(wf2))

        # End the original B application.  It returns 503 but keeps holding its
        # response; its slot is nevertheless free now.
        block.set()
        wait_event(original_ended, 'original B application ended')

        # The second B workflow completes while the first response is held.
        result2 = wait_result(self.gate, wf2)
        self.assertTrue(second_app_done.is_set())
        self.assertEqual(result2[0], 503)
        self.assertEqual(result2[1], b'busy-second')
        # wf1 is still blocked on the held original response.
        self.assertIsNone(self.gate.result(wf1))

        # Releasing the held response delivers a complete, valid 503, so the
        # declared fallback C is actually invoked and its result returned.
        release_original.set()
        result1 = wait_result(self.gate, wf1)
        self.assertEqual(result1[0], 200)
        self.assertEqual(result1[1], b'C')
        self.assertTrue(c_calls.is_set())

        trace1 = result1[2].split('-')[1]
        rows = self.recorder.trace(trace1)
        spans1 = {row[2]: row for row in rows}
        self.assertEqual(set(spans1), {'A', 'B', 'C'})
        # The A service is the root; identify it by its recorded None parent.
        root_a = next(row for row in rows if row[1] is None)
        self.assertEqual(root_a[2], 'A')
        self.assertEqual(spans1['B'][1], root_a[0])
        self.assertEqual(spans1['C'][1], root_a[0])
        self.assertEqual(spans1['B'][3], 503)
        self.assertEqual(spans1['C'][3], 200)

    def test_truncated_503_returns_502_skips_fallback_keeps_b_span_503(self):
        """A 503 whose declared length exceeds its body yields 502, no C call."""
        gate = WorkflowGate(self.recorder)
        block = threading.Event()
        b_entered = threading.Event()
        b_ended = threading.Event()
        release_b = threading.Event()

        def b_app(path, context, call):
            b_entered.set()
            block.wait(FAR_WAIT)
            return 503, b'busy'

        class TruncatingBHandler(gate.handler('B', b_app)):
            def _frame_response(self, context, status, body):
                # Span committed and slot released before this seam runs.
                b_ended.set()
                release_b.wait(FAR_WAIT)
                self.send_response(status)
                self.send_header('Traceparent', context.header())
                # Declare more bytes than are actually written.
                self.send_header('Content-Length', str(len(body) + 5))
                self.end_headers()
                self.wfile.write(body)

        c_app = CountingApp('C')

        def a_app(path, context, call):
            return call()

        for service, app, handler_class in (
                ('A', a_app, None),
                ('B', b_app, TruncatingBHandler),
                ('C', c_app, None)):
            self._start_gate(gate, service, app, handler_class)

        wf, _ = gate.submit(
            ('A', '/a', ('B', '/b', None, None), ('C', '/c', None, None)))
        wait_event(b_entered, 'truncating B application')
        block.set()
        wait_event(b_ended, 'truncating B application ended')
        # A cannot finish while the B response is held.
        self.assertIsNone(gate.result(wf))
        release_b.set()

        result = wait_result(gate, wf)
        self.assertEqual(result, (502, b'', None))
        # The malformed 503 never reaches the fallback.
        self.assertEqual(c_app.calls, 0)

        trace = gate._workflows[wf].root_context.trace
        spans = {row[2]: row for row in self.recorder.trace(trace)}
        # C never started (no span); B still recorded its real 503.
        self.assertEqual(set(spans), {'A', 'B'})
        self.assertEqual(spans['B'][3], 503)
        self.assertEqual(spans['A'][3], 502)

    def _start_gate(self, gate, service, app, handler_class=None):
        if handler_class is None:
            handler_class = gate.handler(service, app)
        server = ThreadingHTTPServer(('127.0.0.1', 0), handler_class)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        thread.start()
        gate.register(service, server.server_port)
        self.servers.append((server, thread))
        return server.server_port

class ValidationAndCapTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.recorder = Recorder(Path(self._temp.name) / 'spans.db')
        self.gate = WorkflowGate(self.recorder)

    def tearDown(self):
        self._temp.cleanup()

    def _register(self, service):
        server = ThreadingHTTPServer(
            ('127.0.0.1', 0),
            self.gate.handler(service, CountingApp(service)))
        thread = threading.Thread(
            target=server.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        thread.start()
        self.gate.register(service, server.server_port)
        self.addCleanup(shutdown, server, thread)
        return server.server_port

    def test_plan_validation(self):
        self._register('A')
        self._register('B')
        self._register('C')

        bad_plans = [
            None,
            ('A',),                                  # not a 4-tuple
            ('A', '/a', ('B', '/b', None, None),),   # 3-tuple root
            ('A', '/a', None, ('C', '/c', None, None)),  # fallback w/o primary
            ('bad name!', '/a', None, None),         # bad service name
            ('A', 'no-leading-slash', None, None),   # bad path
            ('A', '/a', ('A', '/a2', None, None), None),  # duplicate service
        ]
        for plan in bad_plans:
            with self.assertRaises(ValueError):
                self.gate.submit(plan)

    def test_node_depth_and_count_caps(self):
        for i in range(8):
            self._register(f'S{i}')
        # 9 nodes exceeds the cap (a linear chain of depth 5 also exceeds 4).
        deep = ('S0', '/0',
                ('S1', '/1',
                 ('S2', '/2',
                  ('S3', '/3',
                   ('S4', '/4', None, None), None), None), None), None)
        with self.assertRaises(ValueError):
            self.gate.submit(deep)

        # Exactly 8 nodes at depth 4 is legal structurally.
        wide = ('S0', '/0',
                ('S1', '/1',
                 ('S2', '/2',
                  ('S3', '/3', None, None),
                  ('S4', '/4', None, None)),
                 ('S5', '/5',
                  ('S6', '/6', None, None),
                  ('S7', '/7', None, None))),
                None)
        wf, _ = self.gate.submit(wide)
        result = wait_result(self.gate, wf)
        self.assertEqual(result[0], 200)

    def test_registration_rules_and_service_cap(self):
        self._register('A')
        with self.assertRaises(ValueError):
            self.gate.register('A', 12345)         # duplicate
        with self.assertRaises(ValueError):
            self.gate.register('bad name', 1234)
        for i in range(7):
            self._register(f'T{i}')
        # 9th distinct service exceeds the 8-service cap.
        with self.assertRaises(ValueError):
            self.gate.register('overflow', 1234)

    def test_submission_cap(self):
        self._register('A')
        plan = ('A', '/a', None, None)
        # Submissions that fail the cap raise before any state is stored, so
        # only the 64 accepted submissions count.
        for _ in range(64):
            self.gate.submit(plan)
        with self.assertRaises(ValueError):
            self.gate.submit(plan)
        # Let every accepted workflow settle before the recorder is removed.
        for workflow_id in range(1, 65):
            wait_result(self.gate, workflow_id)

    def test_result_unknown_id_and_pending_none(self):
        self._register('A')
        with self.assertRaises(ValueError):
            self.gate.result(999)
        with self.assertRaises(ValueError):
            self.gate.result('not-an-int')

        hold = threading.Event()

        def slow(path, context, call):
            hold.wait(FAR_WAIT)
            return 200, b'ok'

        gate = WorkflowGate(self.recorder)
        server = ThreadingHTTPServer(
            ('127.0.0.1', 0), gate.handler('A', slow))
        thread = threading.Thread(
            target=server.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        thread.start()
        gate.register('A', server.server_port)
        self.addCleanup(shutdown, server, thread)
        wf, _ = gate.submit(('A', '/a', None, None))
        self.assertIsNone(gate.result(wf))
        hold.set()
        self.assertEqual(wait_result(gate, wf)[0], 200)

    def test_invalid_traceparent_parent_rejected(self):
        self._register('A')
        with self.assertRaises(ValueError):
            self.gate.submit(('A', '/a', None, None), parent='00-invalid')


class TransportFailureTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.recorder = Recorder(Path(self._temp.name) / 'spans.db')
        self.addCleanup(self._temp.cleanup)

    def _raw_server(self, behavior):
        """A minimal raw loopback server that deliberately misbehaves."""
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
                    conn.settimeout(2)
                    data = b''
                    while b'\r\n\r\n' not in data:
                        chunk = conn.recv(4096)
                        if not chunk:
                            break
                        data += chunk
                    if behavior == 'close':
                        conn.close()
                        continue
                    if behavior == 'oversized':
                        conn.sendall(
                            b'HTTP/1.1 503 Busy\r\n'
                            b'Content-Length: ' + str(MAX_BODY + 1).encode()
                            + b'\r\n\r\n')
                    elif behavior == 'no-length':
                        conn.sendall(b'HTTP/1.1 200 OK\r\n\r\nhello')
                    conn.close()
                except OSError:
                    try:
                        conn.close()
                    except OSError:
                        pass

        thread = threading.Thread(target=accept_loop, daemon=True)
        thread.start()

        def cleanup():
            stop.set()
            sock.close()
            thread.join(timeout=5)

        self.addCleanup(cleanup)
        return port

    def test_disconnect_oversize_and_missing_length_return_502(self):
        for behavior in ('close', 'oversized', 'no-length'):
            gate = WorkflowGate(self.recorder)
            port = self._raw_server(behavior)
            gate.register('B', port)

            c_app = CountingApp('C')
            server_c = ThreadingHTTPServer(
                ('127.0.0.1', 0), gate.handler('C', c_app))
            thread_c = threading.Thread(
                target=server_c.serve_forever,
                kwargs={'poll_interval': 0.01}, daemon=True)
            thread_c.start()
            gate.register('C', server_c.server_port)
            self.addCleanup(shutdown, server_c, thread_c)

            def a_app(path, context, call):
                return call()

            server_a = ThreadingHTTPServer(
                ('127.0.0.1', 0), gate.handler('A', a_app))
            thread_a = threading.Thread(
                target=server_a.serve_forever,
                kwargs={'poll_interval': 0.01}, daemon=True)
            thread_a.start()
            gate.register('A', server_a.server_port)
            self.addCleanup(shutdown, server_a, thread_a)

            wf, _ = gate.submit(
                ('A', '/a', ('B', '/b', None, None),
                 ('C', '/c', None, None)))
            result = wait_result(gate, wf)
            self.assertEqual(result, (502, b'', None), msg=behavior)
            # A transport failure must never trigger the fallback.
            self.assertEqual(c_app.calls, 0, msg=behavior)

    def test_application_exception_is_500_and_ends_node(self):
        gate = WorkflowGate(self.recorder)

        def boom(path, context, call):
            raise RuntimeError('application blew up')

        server = ThreadingHTTPServer(
            ('127.0.0.1', 0), gate.handler('A', boom))
        thread = threading.Thread(
            target=server.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        thread.start()
        gate.register('A', server.server_port)
        self.addCleanup(shutdown, server, thread)

        wf, _ = gate.submit(('A', '/a', None, None))
        result = wait_result(gate, wf)
        self.assertEqual(result[0], 500)
        self.assertEqual(result[1], b'')
        trace = result[2].split('-')[1]
        spans = self.recorder.trace(trace)
        self.assertEqual(len(spans), 1)
        self.assertEqual(spans[0][2], 'A')
        self.assertEqual(spans[0][3], 500)

    def test_call_guard_rejects_repeat_and_primary_less_call(self):
        gate = WorkflowGate(self.recorder)
        seen = []

        def child(path, context, call):
            return 200, b'child'

        def greedy(path, context, call):
            first = call()
            seen.append(first)
            with self.assertRaises(ValueError):
                call()                 # second call is forbidden
            return first

        server_p = ThreadingHTTPServer(
            ('127.0.0.1', 0), gate.handler('P', greedy))
        thread_p = threading.Thread(
            target=server_p.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        thread_p.start()
        gate.register('P', server_p.server_port)
        self.addCleanup(shutdown, server_p, thread_p)

        server_c = ThreadingHTTPServer(
            ('127.0.0.1', 0), gate.handler('C', child))
        thread_c = threading.Thread(
            target=server_c.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        thread_c.start()
        gate.register('C', server_c.server_port)
        self.addCleanup(shutdown, server_c, thread_c)

        wf, _ = gate.submit(('P', '/p', ('C', '/c', None, None), None))
        result = wait_result(gate, wf)
        self.assertEqual(result, (200, b'child', result[2]))

        # A node without a primary raises ValueError from call() and the
        # unhandled exception ends the node as 500 without sending a request.
        def no_primary(path, context, call):
            call()
            return 200, b'x'

        gate2 = WorkflowGate(self.recorder)
        server_n = ThreadingHTTPServer(
            ('127.0.0.1', 0), gate2.handler('N', no_primary))
        thread_n = threading.Thread(
            target=server_n.serve_forever, kwargs={'poll_interval': 0.01},
            daemon=True)
        thread_n.start()
        gate2.register('N', server_n.server_port)
        self.addCleanup(shutdown, server_n, thread_n)

        wf2, _ = gate2.submit(('N', '/n', None, None))
        result2 = wait_result(gate2, wf2)
        self.assertEqual(result2[0], 500)
        self.assertEqual(result2[1], b'')


if __name__ == '__main__':
    unittest.main()
