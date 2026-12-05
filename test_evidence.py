"""Acceptance tests for incident evidence selection and cross-trace recurrence.

Covers the two new public entry points :func:`pack_trace` and
:func:`find_recurrence`:

* real loopback HTTP spans split across several :class:`Recorder` stores,
  duplicate rows, missing-parent branches, shared-vs-independent target costs,
  exact ``over_budget`` sizing and multi-root packs;
* shuffled, cross-store recurrence matching with remade span ids, the
  ``located`` / ``ambiguous`` / ``not_repeated`` / ``source_conflict`` states
  and full pattern validation;
* the 9-target / 96-candidate scale case with the stable equal-cost rule and
  the 12-leaf pattern against a 24-leaf trace, each inside the 8-second
  interaction budget.
"""
import json
import time
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from tracing import (
    Recorder, handler, downstream, pack_trace, find_recurrence,
)


TRACE = 'a' * 32
TRACE2 = 'b' * 32


def sid(value):
    return f'{value:016x}'


def line_size(row):
    span, parent, service, status = row
    return len(json.dumps([span, parent, service, status],
                          ensure_ascii=True, separators=(',', ':')).encode('ascii')
               + b'\n')


def write_recorder(path, rows):
    recorder = Recorder(path)
    with recorder._db() as db:
        for trace, span, parent, service, status in rows:
            db.execute('INSERT OR IGNORE INTO spans VALUES (?,?,?,?,?)',
                       (trace, span, parent, service, status))
    return recorder


@contextmanager
def serve(recorder, service, application):
    server = ThreadingHTTPServer(
        ('127.0.0.1', 0), handler(recorder, service, application))
    thread = Thread(target=server.serve_forever,
                    kwargs={'poll_interval': 0.01}, daemon=True)
    thread.start()
    try:
        yield server.server_port
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def insert(recorder, trace, span, parent, service, status):
    with recorder._db() as db:
        db.execute('INSERT OR IGNORE INTO spans VALUES (?,?,?,?,?)',
                   (trace, span, parent, service, status))


class PackTraceLoopbackTests(unittest.TestCase):
    """Evidence selection over spans produced by real loopback HTTP hops."""

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.tmp = Path(self.temp.name)
        self.front_db = self.tmp / 'front.db'
        self.back_db = self.tmp / 'back.db'
        self.front = Recorder(self.front_db)
        self.back = Recorder(self.back_db)

    def tearDown(self):
        self.temp.cleanup()

    def _build_trace(self):
        """One trace, gateway -> west -> east, recorded in two stores.

        The gateway span lands in the front store, west/east in the back
        store, exactly as a real cross-service call would distribute them.
        """
        def east_app(route, context):
            return 200, b'east'

        with serve(self.back, 'east', east_app) as east_port:
            def west_app(route, context):
                return downstream('127.0.0.1', east_port, '/', context)

            with serve(self.back, 'west', west_app) as west_port:
                def gateway_app(route, context):
                    return downstream('127.0.0.1', west_port, '/', context)

                with serve(self.front, 'gateway', gateway_app) as front_port:
                    # A request without any traceparent makes the gateway
                    # start the trace and record a true root span.
                    conn = HTTPConnection('127.0.0.1', front_port, timeout=3)
                    try:
                        conn.request('GET', '/incident')
                        response = conn.getresponse()
                        status = response.status
                        response.read()
                    finally:
                        conn.close()
                    self.assertEqual(status, 200)

        with self.front._db() as db:
            self.trace_id = db.execute(
                'SELECT trace FROM spans LIMIT 1').fetchone()[0]
        front_rows = Recorder(self.front_db).trace(self.trace_id)
        back_rows = Recorder(self.back_db).trace(self.trace_id)
        self.assertEqual(len(front_rows), 1)
        self.assertEqual(len(back_rows), 2)
        # Rows are ordered by (service, span); index by service explicitly.
        back_by_service = {row[2]: row for row in back_rows}
        gateway_span = front_rows[0][0]
        west_span = back_by_service['west'][0]
        east_span = back_by_service['east'][0]
        self.assertEqual(front_rows[0][1:], (None, 'gateway', 200))
        self.assertEqual(back_by_service['west'][1:],
                         (gateway_span, 'west', 200))
        self.assertEqual(back_by_service['east'][1:],
                         (west_span, 'east', 200))
        return gateway_span, west_span, east_span

    def test_shared_path_and_independent_alternatives(self):
        gateway_span, west_span, east_span = self._build_trace()

        # Relabel the shared chain's west/east with long 64-char services so
        # both the shared chain and the independent roots carry the target
        # labels.  Both stores are updated to identical content.
        long_west = 'w' * 64
        long_east = 'e' * 64
        with self.back._db() as db:
            db.execute('UPDATE spans SET service=? WHERE span=?',
                       (long_west, west_span))
            db.execute('UPDATE spans SET service=? WHERE span=?',
                       (long_east, east_span))
        # Exact duplicate of the relabeled west row, stored in the front
        # store as well: merging must count it only once.
        insert(self.front, self.trace_id, west_span, gateway_span,
               long_west, 200)
        insert(self.front, self.trace_id, east_span, west_span,
               long_east, 200)

        # Missing-parent branch: present but unusable for any evidence goal.
        insert(self.front, self.trace_id, sid(0xdead), sid(0xbeef),
               long_east, 200)

        # Independent alternatives: each target also has its own two-row
        # chain rooted outside the shared path.  One independent chain is
        # cheaper than the shared-chain prefix a single target would need,
        # while both independent chains together cost more than the whole
        # shared chain that covers both targets at once.
        long_west = 'w' * 64
        long_east = 'e' * 64
        indep_west_root = sid(0x21)
        indep_west_leaf = sid(0x22)
        indep_east_root = sid(0x23)
        indep_east_leaf = sid(0x24)
        insert(self.front, self.trace_id, indep_west_root, None,
               'rw', 200)
        insert(self.front, self.trace_id, indep_west_leaf, indep_west_root,
               long_west, 200)
        insert(self.front, self.trace_id, indep_east_root, None,
               're', 200)
        insert(self.front, self.trace_id, indep_east_leaf, indep_east_root,
               long_east, 200)

        target_west = (long_west, 200)
        target_east = (long_east, 200)

        shared_rows = (
            (gateway_span, None, 'gateway', 200),
            (west_span, gateway_span, long_west, 200),
            (east_span, west_span, long_east, 200),
        )
        shared_size = sum(line_size(row) for row in shared_rows)
        west_independent = (
            (indep_west_root, None, 'rw', 200),
            (indep_west_leaf, indep_west_root, long_west, 200),
        )
        east_independent = (
            (indep_east_root, None, 're', 200),
            (indep_east_leaf, indep_east_root, long_east, 200),
        )
        independent_size = (sum(line_size(row) for row in west_independent)
                            + sum(line_size(row) for row in east_independent))
        single_independent = sum(line_size(row) for row in west_independent)

        # Crafted economics: the shared chain covers both targets more cheaply
        # than the two independent chains, while one independent chain beats
        # the shared prefix a single target would require.
        self.assertLess(shared_size, independent_size)
        self.assertLess(single_independent,
                        line_size(shared_rows[0]) + line_size(shared_rows[1]))

        sources = [self.front, self.back]

        # Two targets: the shared ancestor chain wins as one complete pack.
        both = pack_trace(self.trace_id, sources, [target_west, target_east],
                          budget_bytes=1048576)
        self.assertEqual(both['state'], 'ready')
        self.assertEqual(both['size'], shared_size)
        self.assertEqual(tuple(row[0] for row in both['rows']),
                         tuple(sorted((gateway_span, west_span, east_span))))
        # The pack is ancestor-closed and rows are span-id sorted.
        ids = [row[0] for row in both['rows']]
        self.assertEqual(ids, sorted(ids))
        for row in both['rows']:
            if row[1] is not None:
                self.assertIn(row[1], ids)

        # Single targets take the cheaper independent two-row chain instead
        # of the shared prefix they would otherwise require.
        only_west = pack_trace(self.trace_id, sources, [target_west],
                               budget_bytes=1048576)
        self.assertEqual(only_west['state'], 'ready')
        self.assertEqual([row[0] for row in only_west['rows']],
                         [indep_west_root, indep_west_leaf])
        only_east = pack_trace(self.trace_id, sources, [target_east],
                               budget_bytes=1048576)
        self.assertEqual([row[0] for row in only_east['rows']],
                         [indep_east_root, indep_east_leaf])

        # One byte short of the minimum: exact minimum size is reported.
        short = pack_trace(self.trace_id, sources, [target_west, target_east],
                           budget_bytes=shared_size - 1)
        self.assertEqual(short, {'state': 'over_budget',
                                 'size': shared_size, 'rows': ()})
        exact = pack_trace(self.trace_id, sources, [target_west, target_east],
                           budget_bytes=shared_size)
        self.assertEqual(exact['state'], 'ready')
        self.assertEqual(exact['size'], shared_size)

        # Target order must not change the result.
        swapped = pack_trace(self.trace_id, sources, [target_east, target_west],
                             budget_bytes=1048576)
        self.assertEqual(swapped['rows'], both['rows'])
        self.assertEqual(swapped['size'], both['size'])

        # Source order must not change the result either.
        swapped_sources = pack_trace(self.trace_id, list(reversed(sources)),
                                     [target_west, target_east],
                                     budget_bytes=1048576)
        self.assertEqual(swapped_sources['rows'], both['rows'])

    def test_unavailable_target_and_multi_root_pack(self):
        gateway_span, west_span, east_span = self._build_trace()

        # A second, fully independent legal tree matching one of the goals.
        second_root = sid(0x30)
        second_child = sid(0x31)
        insert(self.front, self.trace_id, second_root, None, 'orphan-service', 503)
        insert(self.front, self.trace_id, second_child, second_root,
               'orphan-child', 503)

        sources = [self.front, self.back]

        # One satisfiable target plus one nobody matches: unavailable, even
        # though a legal multi-root pack exists for the satisfiable goal.
        res = pack_trace(self.trace_id, sources,
                         [('orphan-service', 503), ('missing', 410)],
                         budget_bytes=1048576)
        self.assertEqual(res, {'state': 'unavailable', 'size': None,
                               'rows': ()})

        # Two goals on two disjoint trees produce a legal multi-root pack.
        res2 = pack_trace(self.trace_id, sources,
                          [('gateway', 200), ('orphan-child', 503)],
                          budget_bytes=1048576)
        self.assertEqual(res2['state'], 'ready')
        chosen = {row[0] for row in res2['rows']}
        self.assertEqual(chosen,
                         {gateway_span, second_root, second_child})
        expected_size = sum(line_size(row) for row in res2['rows'])
        self.assertEqual(res2['size'], expected_size)
        self.assertEqual(tuple(row[0] for row in res2['rows']),
                         tuple(sorted(chosen)))

    def test_source_conflict_and_validation(self):
        self._build_trace()
        # Same span id with different status in another store.
        other = Recorder(self.tmp / 'other.db')
        any_row = self.back.trace(self.trace_id)[0]
        insert(other, self.trace_id, any_row[0], any_row[1], any_row[2], 503)

        res = pack_trace(self.trace_id, [self.front, self.back, other],
                         [('gateway', 200)], budget_bytes=1048576)
        self.assertEqual(res, {'state': 'source_conflict', 'size': None,
                               'rows': ()})

        with self.assertRaises(ValueError):
            pack_trace(self.trace_id, [self.front], [], budget_bytes=1048576)
        with self.assertRaises(ValueError):
            pack_trace(self.trace_id, [self.front], [('gateway', 200)],
                       budget_bytes=-1)
        with self.assertRaises(ValueError):
            pack_trace(self.trace_id, [self.front], [('gateway', 200)],
                       budget_bytes=1048577)
        with self.assertRaises(ValueError):
            pack_trace(self.trace_id, [self.front], [('gateway', 99)],
                       budget_bytes=0)
        with self.assertRaises(ValueError):
            pack_trace(self.trace_id, [self.front], [('bad service', 200)],
                       budget_bytes=0)
        with self.assertRaises(ValueError):
            pack_trace(self.trace_id, [self.front], [('gateway', 200),
                                             ('gateway', 200)],
                       budget_bytes=0)
        with self.assertRaises(ValueError):
            pack_trace('not-a-trace', [self.front], [('gateway', 200)],
                       budget_bytes=0)
        with self.assertRaises(ValueError):
            pack_trace(self.trace_id, [object()], [('gateway', 200)],
                       budget_bytes=0)


class RecurrenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.tmp = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def _recorders(self, rows_a, rows_b):
        ra = write_recorder(self.tmp / 'a.db', rows_a)
        rb = write_recorder(self.tmp / 'b.db', rows_b)
        return ra, rb

    def test_located_ambiguous_and_contention(self):
        # Old evidence: gateway -> west -> east, with east as the anchor.
        pattern = [
            (sid(1), None, 'gateway', 200),
            (sid(2), sid(1), 'west', 500),
            (sid(3), sid(2), 'east', 500),
        ]
        anchor = sid(3)

        # New trace, all span ids changed, split across two stores, rows
        # deliberately shuffled.
        good_chain = [
            (TRACE2, sid(0xa0), None, 'gateway', 200),
            (TRACE2, sid(0xa1), sid(0xa0), 'west', 500),
            (TRACE2, sid(0xa2), sid(0xa1), 'east', 500),
        ]
        decoy_chain = [
            (TRACE2, sid(0xc0), None, 'root-x', 200),
            (TRACE2, sid(0xc1), sid(0xc0), 'east', 500),
        ]
        rows_a = [good_chain[2], decoy_chain[0]]
        rows_b = [decoy_chain[1], good_chain[0], good_chain[1]]
        ra, rb = self._recorders(rows_a, rows_b)

        shuffled_pattern = [pattern[2], pattern[0], pattern[1]]
        result = find_recurrence(shuffled_pattern, anchor, TRACE2, [ra, rb])
        self.assertEqual(result, {'state': 'located',
                                  'candidates': (sid(0xa2),)})

        # Give the decoy east a matching west direct parent as well: both
        # embeddings now exist, so the anchor is ambiguous.  The new rows use
        # fresh span ids so the merged sources stay conflict-free.
        rc = write_recorder(self.tmp / 'c.db', [
            (TRACE2, sid(0xc2), None, 'gateway', 200),
            (TRACE2, sid(0xc3), sid(0xc2), 'west', 500),
            (TRACE2, sid(0xc4), sid(0xc3), 'east', 500),
        ])
        result2 = find_recurrence(pattern, anchor, TRACE2, [ra, rb, rc])
        self.assertEqual(result2['state'], 'ambiguous')
        self.assertEqual(set(result2['candidates']),
                         {sid(0xa2), sid(0xc4)})
        self.assertEqual(result2['candidates'], tuple(sorted(result2['candidates'])))

        # Two old trees competing for one new tree: each tree fits on its own
        # but no single mapping covers the whole forest.
        two_tree_pattern = [
            (sid(1), None, 'gateway', 200), (sid(2), sid(1), 'west', 500),
            (sid(4), None, 'gateway', 200), (sid(5), sid(4), 'west', 500),
        ]
        single_tree_store = write_recorder(self.tmp / 'd.db', [
            (TRACE2, sid(0x10), None, 'gateway', 200),
            (TRACE2, sid(0x11), sid(0x10), 'west', 500),
        ])
        result3 = find_recurrence(two_tree_pattern, sid(2), TRACE2,
                                  [single_tree_store])
        self.assertEqual(result3, {'state': 'not_repeated',
                                   'candidates': ()})

    def test_extra_parents_children_and_siblings_allowed(self):
        # The old root may map below a new root, and extra siblings/children
        # are harmless.
        pattern = [
            (sid(1), None, 'svc', 200),
            (sid(2), sid(1), 'leaf', 201),
        ]
        rows = [
            (TRACE2, sid(100), None, 'top', 200),
            (TRACE2, sid(101), sid(100), 'svc', 200),
            (TRACE2, sid(102), sid(101), 'leaf', 201),
            (TRACE2, sid(103), sid(101), 'leaf', 201),
            (TRACE2, sid(104), sid(101), 'leaf', 201),
            (TRACE2, sid(105), sid(102), 'extra-child', 200),
        ]
        store = write_recorder(self.tmp / 'e.db', rows)
        result = find_recurrence(pattern, sid(2), TRACE2, [store])
        self.assertEqual(result['state'], 'ambiguous')
        self.assertEqual(set(result['candidates']),
                         {sid(102), sid(103), sid(104)})

    def test_conflicting_new_sources_and_pattern_validation(self):
        pattern = [(sid(1), None, 'svc', 200)]
        ra = write_recorder(self.tmp / 'f.db',
                            [(TRACE2, sid(1), None, 'svc', 200)])
        rb = write_recorder(self.tmp / 'g.db',
                            [(TRACE2, sid(1), None, 'svc', 503)])
        self.assertEqual(
            find_recurrence(pattern, sid(1), TRACE2, [ra, rb]),
            {'state': 'source_conflict', 'candidates': ()})

        good_store = write_recorder(self.tmp / 'h.db',
                                    [(TRACE2, sid(1), None, 'svc', 200)])
        cases = [
            ([], sid(1)),                                            # empty
            ([(sid(1), None, 'svc', 600)], sid(1)),                 # bad status
            ([(sid(1), None, 'bad service', 200)], sid(1)),         # bad service
            ([('z' * 16, None, 'svc', 200)], 'z' * 16),             # bad span id
            ([(sid(1), sid(2), 'svc', 200)], sid(1)),               # not closed
            ([(sid(1), None, 'svc', 200),
              (sid(1), None, 'x', 200)], sid(1)),                   # duplicate
        ]
        for bad_pattern, bad_anchor in cases:
            with self.assertRaises(ValueError):
                find_recurrence(bad_pattern, bad_anchor, TRACE2, [good_store])
        with self.assertRaises(ValueError):
            find_recurrence(pattern, sid(9), TRACE2, [good_store])
        with self.assertRaises(ValueError):
            find_recurrence([(sid(i), None, 's', 200) for i in range(65)],
                            sid(0), TRACE2, [good_store])
        with self.assertRaises(ValueError):
            find_recurrence([(sid(i), None, 's', 200) for i in range(9)],
                            sid(0), TRACE2, [good_store])


class ScaleTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.tmp = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def test_nine_targets_ninety_six_candidates_stable_tie_break(self):
        start = time.monotonic()
        targets = [(f'svc{i}', 200) for i in range(9)]
        filler = 'fill-' + 'q' * 59  # 64 chars, never a target label
        self.assertEqual(len(filler), 64)

        rows = []
        # Two shared trees with identical total weight; every target appears
        # once in each tree.
        for tree_prefix, root_id in (('a', 0x1000), ('b', 0x2000)):
            rows.append((TRACE, sid(root_id), None, filler, 200))
            rows.append((TRACE, sid(root_id + 1), sid(root_id), filler, 200))
            for i in range(9):
                rows.append((TRACE, sid(root_id + 10 + i),
                             sid(root_id + 1), f'svc{i}', 200))
        # One long, expensive independent root line per target.
        for i in range(9):
            long_target = f'svc{i}-' + 'q' * (64 - len(f'svc{i}-'))
            self.assertEqual(len(long_target), 64)
            rows.append((TRACE, sid(0x3000 + i), None, long_target, 200))

        # 93 extra decoy spans per target so each target really has 96
        # candidate rows (2 shared + 1 independent + 93 decoys).  Every decoy
        # hangs off the deepest node of a three-row filler prefix, so any
        # decoy-based full cover pays three filler rows and is strictly
        # pricier than a shared tree (which pays only two).
        for i in range(9):
            for j in range(93):
                rows.append((TRACE, sid(0x4000 + i * 100 + j),
                             sid(0x5002), f'svc{i}', 200))
        # Three-row filler chain; its labels never match a target.
        for k in range(3):
            rows.append((TRACE, sid(0x5000 + k),
                         None if k == 0 else sid(0x5000 + k - 1),
                         filler, 200))

        # Distribute across two recorders, interleaved.
        rows_a = [row for idx, row in enumerate(rows) if idx % 2 == 0]
        rows_b = [row for idx, row in enumerate(rows) if idx % 2 == 1]
        ra = write_recorder(self.tmp / 'scale-a.db', rows_a)
        rb = write_recorder(self.tmp / 'scale-b.db', rows_b)

        result = pack_trace(TRACE, [ra, rb], targets,
                            budget_bytes=1048576)
        self.assertEqual(result['state'], 'ready')
        chosen = tuple(row[0] for row in result['rows'])

        # The two shared trees cost the same; the lexicographically smallest
        # span-id tuple always selects tree 'a', independent of input order.
        expected = tuple(sorted([sid(0x1000), sid(0x1001)]
                                + [sid(0x1000 + 10 + i) for i in range(9)]))
        self.assertEqual(chosen, expected)

        reversed_sources = pack_trace(TRACE, [rb, ra],
                                      list(reversed(targets)),
                                      budget_bytes=1048576)
        self.assertEqual(tuple(row[0] for row in reversed_sources['rows']),
                         expected)
        self.assertEqual(reversed_sources['size'], result['size'])

        # Budget one byte short reports the exact minimum.
        short = pack_trace(TRACE, [ra, rb], targets,
                           budget_bytes=result['size'] - 1)
        self.assertEqual(short['state'], 'over_budget')
        self.assertEqual(short['size'], result['size'])

        self.assertLess(time.monotonic() - start, 8.0)

    def test_twelve_leaf_pattern_against_twenty_four_leaf_trace(self):
        start = time.monotonic()
        pattern = [(sid(1), None, 'root', 200)]
        for i in range(12):
            pattern.append((sid(2 + i), sid(1), 'leaf', 200))

        rows = [(TRACE2, sid(0x100), None, 'root', 200)]
        for i in range(24):
            rows.append((TRACE2, sid(0x200 + i), sid(0x100), 'leaf', 200))
        store = write_recorder(self.tmp / 'star.db', rows)

        # Every leaf can serve as the anchor; 24 distinct candidates.
        result = find_recurrence(pattern, sid(2), TRACE2, [store])
        self.assertEqual(result['state'], 'ambiguous')
        self.assertEqual(len(result['candidates']), 24)
        self.assertEqual(len(set(result['candidates'])), 24)
        self.assertEqual(result['candidates'], tuple(sorted(result['candidates'])))
        self.assertLess(time.monotonic() - start, 8.0)


if __name__ == '__main__':
    unittest.main()
