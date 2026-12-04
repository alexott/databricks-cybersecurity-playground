"""A HEC stub for testing the pipeline without a Falcon tenant: a Databricks App that keeps received events in memory.

The Databricks Apps proxy accepts a request only with `Authorization: Bearer <Databricks OAuth token>`, so a
request that reaches the app has used Bearer auth (like a Falcon HEC connector).  The proxy adds the caller
identity in `X-Forwarded-Email`.

- POST /services/collector    HEC events (JSON objects separated by whitespace), answers like HEC
- GET  /stats                 counts by sourcetype, requests, callers
- GET  /events?sourcetype=&limit=   the last received events
- POST /reset                 forget everything
"""

import json
import threading
from collections import Counter, deque

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

app = FastAPI()
_lock = threading.Lock()
_events: deque = deque(maxlen=20000)
_stats = {"requests": 0, "events": 0, "bad_requests": 0, "by_sourcetype": Counter(), "callers": Counter()}
_decoder = json.JSONDecoder()


def _split_events(body: str) -> list[dict]:
    """Parse whitespace-separated JSON objects, as HEC does."""
    events, pos = [], 0
    while True:
        while pos < len(body) and body[pos].isspace():
            pos += 1
        if pos >= len(body):
            return events
        obj, pos = _decoder.raw_decode(body, pos)
        events.append(obj)


@app.post("/services/collector")
@app.post("/services/collector/event")
async def collector(request: Request):
    body = (await request.body()).decode("utf-8")
    try:
        events = _split_events(body)
    except ValueError as e:
        with _lock:
            _stats["bad_requests"] += 1
        return JSONResponse({"text": f"Invalid data format: {e}", "code": 6}, status_code=400)
    caller = request.headers.get("x-forwarded-email") or request.headers.get("x-forwarded-user") or "unknown"
    with _lock:
        _stats["requests"] += 1
        _stats["events"] += len(events)
        _stats["callers"][caller] += 1
        for e in events:
            _stats["by_sourcetype"][e.get("sourcetype", "")] += 1
            _events.append(e)
    return {"text": "Success", "code": 0}


@app.get("/stats")
def stats():
    with _lock:
        return {k: (dict(v) if isinstance(v, Counter) else v) for k, v in _stats.items()}


@app.get("/events")
def events(sourcetype: str = "", limit: int = 20):
    with _lock:
        selected = [e for e in _events if not sourcetype or e.get("sourcetype") == sourcetype]
    return selected[-limit:]


@app.post("/reset")
def reset():
    with _lock:
        _events.clear()
        for k in ("requests", "events", "bad_requests"):
            _stats[k] = 0
        _stats["by_sourcetype"].clear()
        _stats["callers"].clear()
    return {"text": "reset"}


if __name__ == "__main__":
    import os

    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", "8000")))
