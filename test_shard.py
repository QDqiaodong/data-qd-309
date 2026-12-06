"""Acceptance tests for :class:`tracing.ShardedRecorder`.

Covers the mandated online-migration walkthrough over real loopback HTTP
spans (four original spans, two paged scan handles, two-step migration with
in-flight writes, cut-over ownership, old-shard emptiness, parent
preservation and duplicate-span rejection), the 256-span scan scenario with
the 128-row shared-view budget, and the full validation / cap / handle
contract.

Run::

    python3 -B -m unittest test_shard -v
"""
import threading
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from tracing import (
    Context, Recorder, ShardedRecorder, downstream, handler,
)


def hexid(length):
    value = 'a' * (length - 1) + '1'
    return value


TRACE = 'a' * 32


def span_id(i):
    """Non-zero 16-hex-char span id; distinct for every non-negative ``i``."""
    return f'{i + 1:016x}'


def trace_id(i):
    """Non-zero 32-hex-char trace id."""
    return f'{i + 1:032x}'


@contextmanager
def serve(recorder, service, application):
    server = ThreadingHTTPServer(
        ('127.0.0.1', 0), handler(recorder, service, application))
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
    thread.start()
    try:
        yield server.server_port
    finally:
        server.shutdown()
        thread.join()


def get(port, traceparent=None):
    conn = HTTPConnection('127.0.0.1', port, timeout=3)
    try:
        conn.request('GET', '/',
                     headers={'Traceparent': traceparent} if traceparent else {})
        response = conn.getresponse()
        return response.status, response.getheader('Traceparent'), response.read()
    finally:
        conn.close()


class ShardMigrationAcceptance(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.old_path = self.tmp / 'old.db'
        self.new_path = self.tmp / 'new.db'
        self.rec = ShardedRecorder(
            {'old': self.old_path, 'new': self.new_path}, default='old')

    def tearDown(self):
        self._tmp.cleanup()

    def test_mandated_loopback_walkthrough(self):
        rec = self.rec

        def storage(route, context):
            return 200, b'block'

        with serve(rec, 'storage', storage) as child:
            def gateway(route, context):
                return downstream('127.0.0.1', child, route, context)

            with serve(rec, 'gateway', gateway) as front:
                # Four original spans: two requests, gateway + storage each.
                h1 = f'00-{TRACE}-{hexid(16)}-01'
                status, reply1, _ = get(front, h1)
                self.assertEqual(status, 200)
                h2 = f'00-{TRACE}-{hexid(16)[::-1]}-01'
                status, reply2, _ = get(front, h2)
                self.assertEqual(status, 200)

            original = rec.trace(TRACE)
            self.assertEqual(len(original), 4)
            # Recorder.trace orders rows by (service, span).
            self.assertEqual(
                original,
                tuple(sorted(original, key=lambda row: (row[2], row[0]))))

            # Two handles, each consumes one page of one row.
            scan_a = rec.open_scan(TRACE)
            scan_b = rec.open_scan(TRACE)
            first_a = rec.read_scan(scan_a, 1)
            first_b = rec.read_scan(scan_b, 1)
            self.assertEqual(len(first_a), 1)
            self.assertEqual(first_a, first_b)
            self.assertEqual(rec.scan_usage(), 0)

            # Migration starts with exactly four pre-existing spans.
            self.assertEqual(rec.begin_move(TRACE, 'new'), 4)
            copied, remaining, owner = rec.step_move(TRACE, 2)
            self.assertEqual((copied, remaining, owner), (2, 2, 'old'))

            # In-flight writes keep landing; 'aaa' sorts before every row the
            # handles already read (existing services are gateway/storage).
            with serve(rec, 'aaa', lambda *_: (200, b'x')) as early_port:
                status, _, _ = get(early_port, f'00-{TRACE}-{hexid(16)}-01')
                self.assertEqual(status, 200)
            with serve(rec, 'gateway', lambda *_: (201, b'y')) as late_port:
                status, late_header, _ = get(
                    late_port, f'00-{TRACE}-{"c" * 16}-01')
                self.assertEqual(status, 201)

            current = rec.trace(TRACE)
            self.assertEqual(len(current), 6)
            self.assertEqual(current[0][2], 'aaa')
            # The two handles share one stash copy per displaced original row;
            # new spans never enter the stash or inflate the remainder.
            self.assertEqual(rec.scan_usage(), 2)

            # The second round copies the last two original rows and cuts over.
            copied, remaining, owner = rec.step_move(TRACE, 2)
            self.assertEqual(copied, 2)
            self.assertEqual(remaining, 0)
            self.assertEqual(owner, 'new')

        # The old shard keeps no row of the trace; the new shard has them all.
        old_db = Recorder(self.old_path)
        new_db = Recorder(self.new_path)
        self.assertEqual(old_db.trace(TRACE), ())
        new_rows = new_db.trace(TRACE)
        self.assertEqual(len(new_rows), 6)
        self.assertEqual(set(new_rows), set(current))

        # Old handles still page exactly the four-row opening view.
        rest_a = rec.read_scan(scan_a, 128)
        rest_b = rec.read_scan(scan_b, 128)
        view_a = first_a + rest_a
        view_b = first_b + rest_b
        self.assertEqual(view_a, original)
        self.assertEqual(view_b, original)
        self.assertEqual(rec.read_scan(scan_a, 128), ())
        rec.close_scan(scan_a)
        rec.close_scan(scan_b)

        # A fresh query sees every span so far, in canonical order.
        fresh = rec.open_scan(TRACE)
        fresh_rows = rec.read_scan(fresh, 128)
        self.assertEqual(fresh_rows, current)
        rec.close_scan(fresh)

        # Another same-trace request lands in the new shard.  The incoming
        # span id becomes the recorded server span's parent.
        with serve(rec, 'gateway', lambda *_: (200, b'z')) as port:
            status, _header, _ = get(
                port, f'00-{TRACE}-{"d" * 16}-01')
            self.assertEqual(status, 200)
        parented = [row for row in rec.trace(TRACE) if row[1] == 'd' * 16]
        self.assertEqual(len(parented), 1)
        self.assertIn(parented[0], Recorder(self.new_path).trace(TRACE))
        # Explicit parent propagation through a real downstream hop preserves
        # the upstream parent on the child span stored in the new shard.
        with serve(rec, 'storage', lambda *_: (200, b'k')) as child:
            def gw(route, context):
                return downstream('127.0.0.1', child, route, context)

            with serve(rec, 'gateway', gw) as front:
                status, header, _ = get(
                    front, f'00-{TRACE}-{"e" * 16}-01')
                self.assertEqual(status, 200)
                child_span = header.split('-')[2]
        rows = rec.trace(TRACE)
        child_row = next(row for row in rows if row[0] == child_span)
        self.assertEqual(child_row[1], 'e' * 16)
        self.assertEqual(len(Recorder(self.new_path).trace(TRACE)), len(rows))
        self.assertEqual(Recorder(self.old_path).trace(TRACE), ())

        # A logic-layer duplicate span is rejected without changing any view.
        dup_span = rows[0][0]
        with self.assertRaises(ValueError):
            rec.finish(Context(TRACE, dup_span, None, '01'), 'gateway', 200)
        self.assertEqual(rec.trace(TRACE), rows)
        scan_check = rec.open_scan(TRACE)
        self.assertEqual(rec.read_scan(scan_check, 128), rows)
        rec.close_scan(scan_check)

    def test_256_span_views_survive_migration_within_scan_budget(self):
        rec = self.rec
        contexts = [
            Context(TRACE, span_id(i),
                    None if i == 0 else span_id(i - 1), '01')
            for i in range(256)
        ]
        for i, context in enumerate(contexts):
            rec.finish(context, f'svc-{i % 4:02d}', 200)
        original = rec.trace(TRACE)
        self.assertEqual(len(original), 256)

        handle_a = rec.open_scan(TRACE)
        handle_b = rec.open_scan(TRACE)
        seen_a = ()
        seen_b = ()
        self.assertEqual(rec.scan_usage(), 0)

        rec.begin_move(TRACE, 'new')
        # The migration runs in 128-row rounds; the shared stash holds one
        # copy per displaced row regardless of the two open handles.
        first = rec.step_move(TRACE, 128)
        self.assertEqual(first, (128, 128, 'old'))
        self.assertLessEqual(rec.scan_usage(), 128)

        # Both handles page one row at a time through the copied region.
        for _ in range(64):
            seen_a += rec.read_scan(handle_a, 1)
            seen_b += rec.read_scan(handle_b, 1)
            self.assertLessEqual(rec.scan_usage(), 128)

        # The second round finishes the cut-over and clears the stash.
        second = rec.step_move(TRACE, 128)
        self.assertEqual(second, (128, 0, 'new'))
        self.assertEqual(rec.scan_usage(), 0)

        # Keep paging one row at a time across the switch; the views stay
        # complete, in order and free of duplicates.
        while True:
            page_a = rec.read_scan(handle_a, 1)
            page_b = rec.read_scan(handle_b, 1)
            if not page_a and not page_b:
                break
            self.assertTrue(page_a and page_b)
            seen_a += page_a
            seen_b += page_b
            self.assertLessEqual(rec.scan_usage(), 128)
        self.assertEqual(seen_a, original)
        self.assertEqual(seen_b, original)
        self.assertEqual(rec.read_scan(handle_a, 1), ())
        rec.close_scan(handle_a)
        rec.close_scan(handle_b)
        self.assertEqual(rec.scan_usage(), 0)

        self.assertEqual(Recorder(self.old_path).trace(TRACE), ())
        self.assertEqual(len(Recorder(self.new_path).trace(TRACE)), 256)


class ShardValidationAndCaps(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def make(self, **kwargs):
        paths = {name: self.tmp / f'{name}.db'
                 for name in kwargs.get('names', ('old', 'new'))}
        return ShardedRecorder(paths, default=kwargs.get('default', 'old'))

    def test_construction_rules(self):
        with self.assertRaises(ValueError):
            ShardedRecorder({'only': self.tmp / 'a.db'}, default='only')
        with self.assertRaises(ValueError):
            ShardedRecorder({str(i): self.tmp / f'{i}.db' for i in range(5)},
                            default='0')
        with self.assertRaises(ValueError):
            ShardedRecorder({'bad name': self.tmp / 'a.db',
                             'two': self.tmp / 'b.db'}, default='two')
        shared = self.tmp / 'shared.db'
        with self.assertRaises(ValueError):
            ShardedRecorder({'a': shared, 'b': shared}, default='a')
        with self.assertRaises(ValueError):
            ShardedRecorder({'a': self.tmp / 'a.db',
                             'b': self.tmp / 'b.db'}, default='missing')

    def test_finish_validation_and_duplicate(self):
        rec = self.make()
        good = Context(TRACE, 'a' * 16, None, '01')
        rec.finish(good, 'svc', 200)
        with self.assertRaises(ValueError):
            rec.finish(good, 'svc', 200)
        with self.assertRaises(ValueError):
            rec.finish(Context('z' * 32, 'a' * 16, None, '01'), 'svc', 200)
        with self.assertRaises(ValueError):
            rec.finish(Context(TRACE, 'g' * 16, None, '01'), 'bad name', 200)
        with self.assertRaises(ValueError):
            rec.finish(Context(TRACE, 'g' * 16, None, '01'), 'svc', 99)
        with self.assertRaises(ValueError):
            rec.finish(Context(TRACE, 'g' * 16, None, '01'), 'svc', True)
        with self.assertRaises(ValueError):
            rec.finish('not-a-context', 'svc', 200)
        # Only the first good row exists.
        self.assertEqual(len(rec.trace(TRACE)), 1)

    def test_trace_and_move_validation(self):
        rec = self.make()
        with self.assertRaises(ValueError):
            rec.trace('nope')
        with self.assertRaises(ValueError):
            rec.begin_move(TRACE, 'missing')
        # An empty trace may be migrated.
        self.assertEqual(rec.begin_move(TRACE, 'new'), 0)
        with self.assertRaises(ValueError):
            rec.begin_move(TRACE, 'new')
        self.assertEqual(rec.step_move(TRACE, 1), (0, 0, 'new'))
        # Once the move completes, stepping again is invalid.
        with self.assertRaises(ValueError):
            rec.step_move(TRACE, 1)
        # Bad limits raise without disturbing the in-progress migration.
        rec.begin_move(TRACE, 'old')
        for bad in (0, 129, '2', True):
            with self.assertRaises(ValueError):
                rec.step_move(TRACE, bad)
        self.assertEqual(rec.step_move(TRACE, 128), (0, 0, 'old'))
        # Same-shard destination is always rejected.
        with self.assertRaises(ValueError):
            rec.begin_move(TRACE, 'old')

    def test_move_destination_must_differ_from_current(self):
        rec = self.make()
        rec.finish(Context(TRACE, 'a' * 16, None, '01'), 'svc', 200)
        with self.assertRaises(ValueError):
            rec.begin_move(TRACE, 'old')

    def test_new_spans_during_move_route_to_destination(self):
        rec = self.make()
        for i in range(3):
            rec.finish(Context(TRACE, span_id(i), None, '01'), 'svc', 200)
        self.assertEqual(rec.begin_move(TRACE, 'new'), 3)
        rec.finish(Context(TRACE, 'f' * 16, None, '01'), 'late', 202)
        self.assertEqual(rec.step_move(TRACE, 2), (2, 1, 'old'))
        rec.finish(Context(TRACE, 'e' * 16, None, '01'), 'late', 202)
        self.assertEqual(rec.step_move(TRACE, 2), (1, 0, 'new'))
        self.assertEqual(Recorder(self.tmp / 'old.db').trace(TRACE), ())
        rows = Recorder(self.tmp / 'new.db').trace(TRACE)
        self.assertEqual(len(rows), 5)
        self.assertEqual({row[0] for row in rows},
                         {span_id(i) for i in range(3)} | {'f' * 16, 'e' * 16})

    def test_step_uses_full_limit_when_enough_rows(self):
        rec = self.make()
        for i in range(5):
            rec.finish(Context(TRACE, span_id(i), None, '01'), 'svc', 200)
        rec.begin_move(TRACE, 'new')
        self.assertEqual(rec.step_move(TRACE, 2), (2, 3, 'old'))
        self.assertEqual(rec.step_move(TRACE, 128), (3, 0, 'new'))

    def test_scan_handle_lifecycle_and_caps(self):
        rec = self.make()
        for i in range(3):
            rec.finish(Context(TRACE, span_id(i), None, '01'), 'svc', 200)
        handles = [rec.open_scan(TRACE) for _ in range(8)]
        with self.assertRaises(ValueError):
            rec.open_scan(TRACE)
        for bad in (0, 129, True, '1'):
            with self.assertRaises(ValueError):
                rec.read_scan(handles[0], bad)
        page = rec.read_scan(handles[0], 2)
        self.assertEqual(len(page), 2)
        self.assertEqual(rec.read_scan(handles[0], 2)[0],
                         rec.trace(TRACE)[2])
        self.assertEqual(rec.read_scan(handles[0], 2), ())
        rec.close_scan(handles[0])
        with self.assertRaises(ValueError):
            rec.read_scan(handles[0], 1)
        with self.assertRaises(ValueError):
            rec.close_scan(handles[0])
        with self.assertRaises(ValueError):
            rec.read_scan(9999, 1)
        # Freed slot can be reused.
        new_handle = rec.open_scan(TRACE)
        for handle in handles[1:]:
            rec.close_scan(handle)
        rec.close_scan(new_handle)

    def test_scan_freezes_the_view_at_open_time(self):
        rec = self.make()
        rec.finish(Context(TRACE, span_id(0), None, '01'), 'svc', 200)
        handle = rec.open_scan(TRACE)
        rec.finish(Context(TRACE, span_id(1), None, '01'), 'svc', 200)
        view = rec.read_scan(handle, 128)
        self.assertEqual([row[0] for row in view], [span_id(0)])
        rec.close_scan(handle)
        self.assertEqual(len(rec.trace(TRACE)), 2)

    def test_scan_opened_mid_migration_uses_stash(self):
        rec = self.make()
        for i in range(4):
            rec.finish(Context(TRACE, span_id(i), None, '01'), 'svc', 200)
        original = rec.trace(TRACE)
        rec.begin_move(TRACE, 'new')
        rec.step_move(TRACE, 2)
        handle = rec.open_scan(TRACE)
        self.assertGreater(rec.scan_usage(), 0)
        self.assertEqual(rec.read_scan(handle, 128), original)
        rec.step_move(TRACE, 2)
        self.assertEqual(rec.scan_usage(), 0)
        self.assertEqual(rec.read_scan(handle, 128), ())
        rec.close_scan(handle)

    def test_trace_caps(self):
        rec = self.make()
        for i in range(32):
            rec.finish(Context(trace_id(i), 'a' * 16, None, '01'), 'svc', 200)
        with self.assertRaises(ValueError):
            rec.finish(Context('f' * 32, 'a' * 16, None, '01'), 'svc', 200)

        rec2 = self.make(names=('a', 'b'), default='a')
        for i in range(4096):
            rec2.finish(Context(TRACE, span_id(i), None, '01'), 'svc', 200)
        with self.assertRaises(ValueError):
            rec2.finish(Context(TRACE, 'f' * 16, None, '01'), 'svc', 200)
        self.assertEqual(len(rec2.trace(TRACE)), 4096)

    def test_concurrent_finish_trace_and_scan(self):
        rec = self.make()
        errors = []

        def writer(start):
            try:
                for i in range(start, start + 100):
                    rec.finish(Context(TRACE, span_id(i), None, '01'),
                               'svc', 200)
            except ValueError as exc:
                errors.append(exc)

        threads = [Thread(target=writer, args=(base,))
                   for base in (0, 100, 200, 300)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(rec.trace(TRACE)), 400)
        handle = rec.open_scan(TRACE)
        rows = rec.read_scan(handle, 128)
        self.assertEqual(len(rows), 128)
        rec.close_scan(handle)


if __name__ == '__main__':
    unittest.main()
