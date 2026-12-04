"""Runnable end-to-end example for cross-host timing evidence and diagnosis.

Run with::

    python3 -B timing_demo.py

It spins up trusted loopback HTTP servers, collects timing evidence with two
independent clock domains (the server clock has a fixed nonzero offset, as on
a separate host with its own zero), reopens the collection file, and then runs
``diagnose`` on synthetic calibrations that show a proved investigation group,
an over-budget group, an indeterminate alignment and a contradiction.
"""
import socket
import threading
import time
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

from tracing import Context, Recorder, Timing, diagnose, downstream, handler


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
def closing_port():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(('127.0.0.1', 0))
    sock.listen(5)
    port = sock.getsockname()[1]
    stop = threading.Event()

    def accept_and_close():
        sock.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                conn.close()
            except OSError:
                pass

    thread = threading.Thread(target=accept_and_close, daemon=True)
    thread.start()
    try:
        yield port
    finally:
        stop.set()
        sock.close()
        thread.join(timeout=5)


def record(exchange, caller, server, a0, a3, b1, b2, status=200):
    return {
        'trace': 'a' * 32, 'caller_span': 'c' * 16, 'server_span': 's' * 16,
        'caller_domain': caller, 'server_domain': server,
        'a0': a0, 'a3': a3, 'b1': b1, 'b2': b2,
        'http_status': status, 'state': 'complete',
    }


def show_evidence():
    print('== 1. Real loopback evidence ==')
    with TemporaryDirectory() as temp:
        temp = Path(temp)
        timing_path = temp / 'timing.db'
        recorder = Recorder(temp / 'spans.db')

        # Two domains with independent zeros: the receiver clock is the same
        # monotonic unit but shifted by a constant offset.
        client_clock = time.monotonic_ns
        server_offset = 12_345_678_901
        server_clock = lambda: time.monotonic_ns() + server_offset  # noqa: E731

        client_timing = Timing(timing_path, 'caller', clock=client_clock)
        server_timing = Timing(timing_path, 'receiver', clock=server_clock)

        def timed_app(route, context):
            return 200, b'answered by a timing-enabled service'

        def plain_app(route, context):
            return 200, b'answered by an untimed service'

        with serve(recorder, 'timed-service', timed_app, server_timing) as timed_port, \
                serve(recorder, 'plain-service', plain_app) as plain_port, \
                closing_port() as closed_port:
            shared = Context('a' * 32, 'b' * 16, None, '01')
            r1 = downstream('127.0.0.1', timed_port, '/timed', shared,
                            client_timing, 'call-complete')
            r2 = downstream('127.0.0.1', plain_port, '/plain', shared,
                            client_timing, 'call-no-server-timing')
            r3 = downstream('127.0.0.1', closed_port, '/closed', shared,
                            client_timing, 'call-no-headers')

        print('downstream returns:', r1[0], r2[0], r3[0])

        # Reopen the exclusive collection file with a fresh Timing instance.
        observations = Timing(timing_path, 'caller').observations()
        for exchange in ('call-complete', 'call-no-server-timing', 'call-no-headers'):
            item = observations[exchange]
            print(f'  {exchange:24s} state={item["state"]:<20s} '
                  f'status={item["http_status"]} '
                  f'domains={item["caller_domain"]}<-{item["server_domain"]} '
                  f'a0={item["a0"]} a3={item["a3"]} b1={item["b1"]} b2={item["b2"]}')
        print('  -> complete keeps all four times and the real status; '
              'no_server_timing lacks server evidence; no_headers keeps only a0.')


def show_diagnosis():
    print()
    print('== 2. Diagnosis over synthetic calibrations ==')

    # One complete exchange fixes request + response legs to sum to 10; each
    # leg can individually be zero. Threshold 5: neither leg alone guarantees,
    # but the pair always has at least one leg >= 5.
    observations = {'e1': record('e1', 'clock-A', 'clock-B', 0, 10, 0, 0)}
    legs = [('request-hop', 'e1', 'request', 1),
            ('response-hop', 'e1', 'response', 1)]

    proved = diagnose(observations, legs, threshold=5, budget=10)
    print('pair with budget 10 :', proved['state'],
          'selected=', proved['selected'], 'cost=', proved['cost'],
          'bounds=', proved['bounds'])

    over = diagnose(observations, legs, threshold=5, budget=1)
    print('pair with budget 1  :', over['state'],
          'minimum cost=', over['cost'], 'selected=', over['selected'])

    # An extra complete record from another trace tightens the relative offset
    # so the request leg is always >= 5; the group shrinks to that one leg.
    tightened = dict(observations)
    tightened['e2'] = record('e2', 'clock-A', 'clock-B', 100, 110, 95, 100,
                            status=503)
    shrunk = diagnose(tightened, legs, threshold=5, budget=10)
    print('tightened calibration:', shrunk['state'],
          'selected=', shrunk['selected'], 'cost=', shrunk['cost'],
          'request bounds=', shrunk['bounds']['request-hop'])

    # A calibration whose offset intervals contradict each other.
    contradictory = {
        'a': record('a', 'A', 'B', 0, 10, 0, 0),
        'b': record('b', 'B', 'C', 0, 10, 0, 0),
        'c': record('c', 'C', 'A', 0, 1, 50, 51),
    }
    bad = diagnose(contradictory, [('leg-a', 'a', 'request', 1)],
                   threshold=5, budget=10)
    print('contradictory calibration:', bad['state'],
          'bounds=', bad['bounds'], 'alignment=', bad['alignment'])

    # A calibration with a common alignment that keeps every candidate below
    # threshold yields an explicit, re-checkable offset assignment.
    loose = {'e1': record('e1', 'C', 'S', 0, 100, 0, 0)}
    indeterminate = diagnose(loose, [('req', 'e1', 'request', 1)],
                            threshold=50, budget=10)
    print('loose calibration    :', indeterminate['state'],
          'alignment=', indeterminate['alignment'])
    print('  -> read a proved group as the cheapest set whose guarantee holds '
          'for EVERY feasible alignment; over_budget reports that minimum cost; '
          'indeterminate supplies a witness alignment; inconsistent means the '
          'calibration itself has no joint alignment.')


if __name__ == '__main__':
    show_evidence()
    show_diagnosis()
    print()
    print('timing demo finished.')
