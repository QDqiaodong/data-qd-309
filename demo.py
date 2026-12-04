from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

from tracing import Recorder, downstream, handler


@contextmanager
def serve(recorder, service, application):
    with ThreadingHTTPServer(('127.0.0.1', 0), handler(recorder, service, application)) as server:
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


def request(port, path, parent=None):
    conn = HTTPConnection('127.0.0.1', port, timeout=3)
    try:
        conn.request('GET', path, headers={'Traceparent': parent} if parent else {})
        response = conn.getresponse()
        return response.status, response.getheader('Traceparent'), response.read()
    finally:
        conn.close()


def exercise(path):
    recorder = Recorder(path)

    def storage(route, context):
        return (200, b'block') if route == '/ok' else (503, b'busy')

    with serve(recorder, 'storage', storage) as child:
        def gateway(route, context):
            return downstream('127.0.0.1', child, route, context)

        with serve(recorder, 'gateway', gateway) as front:
            good = request(front, '/ok')
            bad = request(front, '/busy')
            invalid = request(front, '/ok', '00-invalid')
    reopened = Recorder(path)
    return good, bad, invalid, tuple(reopened.trace(reply[1].split('-')[1]) for reply in (good, bad))


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        good, bad, invalid, traces = exercise(Path(temp) / 'spans.db')
        assert (good[0], good[2], bad[0], bad[2], invalid[0]) == (200, b'block', 503, b'busy', 400)
        assert all(gateway[0] == storage[1] and gateway[0] != storage[0] for gateway, storage in traces)
        print('gateway=200,503 storage=200,503 child_parent=linked invalid_context=400')
