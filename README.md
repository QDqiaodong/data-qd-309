# Trace context across HTTP hops

The reference handler accepts GET requests and creates a server span under the supplied `traceparent` or starts a fresh trace. `downstream` sends the active span as the parent of the receiving service. Each successful handler dispatch writes its own span ID, parent ID, service name and outcome status to a SQLite recorder before sending the response. The recorder can reconstruct parent-child relationships by trace ID. A downstream non-success status remains visible in both spans. Malformed input returns 400 before dispatch.

The prototype serves trusted local endpoints and supports version `00`, lowercase IDs and flags `00` or `01`. It preserves the flags across hops and records spans under either value. Use the recorder API for lookup. Spans accumulate in the supplied store, and only requests that reach the recording step are visible.

## Run locally

Python 3.9+ and the standard library. Two real loopback servers persist spans from synthetic success and failure requests.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
gateway=200,503 storage=200,503 child_parent=linked invalid_context=400
```
