import json
import logging
import sys
import time
import uuid
from datetime import datetime, timezone


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps(record.msg, ensure_ascii=False, default=str)


logger = logging.getLogger("api")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(JsonFormatter())
logger.addHandler(handler)


def mask(body):
    if isinstance(body, dict):
        return {k: "***" if k in ("password", "refresh_token") else v for k, v in body.items()}
    return body


async def log_requests(request, call_next):
    request_id = str(uuid.uuid4())
    timestamp = datetime.now(timezone.utc).isoformat()
    start = time.time()

    body = None
    if request.method in ("POST", "PUT", "DELETE"):
        raw = await request.body()
        try:
            body = mask(json.loads(raw))
        except ValueError:
            body = raw.decode(errors="replace")

    response = await call_next(request)
    response.headers["X-Request-Id"] = request_id

    entry = {
        "request_id": request_id,
        "method": request.method,
        "endpoint": request.url.path,
        "status_code": response.status_code,
        "duration_ms": round((time.time() - start) * 1000, 2),
        "user_id": getattr(request.state, "user_id", None),
        "timestamp": timestamp,
    }
    if body is not None:
        entry["request_body"] = body
    logger.info(entry)
    return response
