"""Carry trace context across HTTP hops and persist completed spans."""
import re
import secrets
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler
from typing import Optional


PARENT = re.compile(r'00-([0-9a-f]{32})-([0-9a-f]{16})-(00|01)')
MAX_BODY = 65536


def _identifier(size):
    while True:
        value = secrets.token_hex(size)
        if int(value, 16):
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


def handler(recorder, service, application):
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
            status, body = application(self.path, context)
            recorder.finish(context, service, status)
            self.send_response(status)
            self.send_header('Traceparent', context.header())
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt, *args):
            pass

    return Service


def downstream(host, port, path, context):
    conn = HTTPConnection(host, port, timeout=2)
    try:
        conn.request('GET', path, headers={'Traceparent': context.header()})
        response = conn.getresponse()
        body = response.read(MAX_BODY + 1)
        if len(body) > MAX_BODY:
            return 502, b'oversized downstream response'
        return response.status, body
    except (OSError, HTTPException):
        return 502, b'downstream unavailable'
    finally:
        conn.close()
