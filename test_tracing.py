import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise, request, serve
from tracing import Recorder


class TraceTests(unittest.TestCase):
    def test_real_success_and_failure_hops_share_trace_with_distinct_spans(self):
        with TemporaryDirectory() as temp:
            good, bad, invalid, traces = exercise(Path(temp) / 'spans.db')
            self.assertEqual((good[0], bad[0], invalid[0]), (200, 503, 400))
            self.assertNotEqual(good[1].split('-')[1], bad[1].split('-')[1])
            for (gateway, storage), status in zip(traces, (200, 503)):
                self.assertEqual(gateway[1:], (None, 'gateway', status))
                self.assertEqual(storage[1:], (gateway[0], 'storage', status))
                self.assertNotEqual(storage[0], gateway[0])

    def test_explicit_remote_parent_survives_and_zero_id_is_rejected(self):
        with TemporaryDirectory() as temp:
            recorder = Recorder(Path(temp) / 'spans.db')
            trace, parent = 'a' * 32, 'b' * 16
            with serve(recorder, 'test', lambda *_: (200, b'hello')) as port:
                status, header, _ = request(port, '/', f'00-{trace}-{parent}-00')
                self.assertEqual(status, 200)
                span = header.split('-')[2]
                self.assertEqual(header, f'00-{trace}-{span}-00')
                self.assertEqual(request(port, '/', f'00-{trace}-{"0" * 16}-01')[0], 400)
            self.assertEqual(recorder.trace(trace), ((span, parent, 'test', 200),))
