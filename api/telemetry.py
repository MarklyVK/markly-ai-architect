"""Process-local Prometheus metrics and privacy-preserving JSON logs."""

import json
import logging
import sys
from time import perf_counter

from prometheus_client import CollectorRegistry, Counter, Histogram
from starlette.requests import Request
from starlette.responses import Response


def log(event: str, **fields: object) -> None:
    print(json.dumps({"event": event, **fields}), file=sys.stdout, flush=True)


class ServerLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        fields = {"level": record.levelname, "message": record.getMessage()}
        if record.exc_info and record.exc_info[0]:
            fields["error"] = record.exc_info[0].__name__
        return json.dumps({"event": "server", **fields})


class Telemetry:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.requests = Counter(
            "ml_service_requests_total", "HTTP requests",
            ("method", "endpoint", "status"), registry=self.registry,
        )
        self.duration = Histogram(
            "ml_service_request_duration_seconds", "HTTP response time in seconds",
            ("method", "endpoint"),
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 1, 2.5, 5),
            registry=self.registry,
        )
        self.scores = Histogram(
            "ml_service_model_score", "Distribution of scores returned by each model",
            ("model", "version"), buckets=tuple(i / 10 for i in range(11)),
            registry=self.registry,
        )

    async def observe_request(self, request: Request, call_next) -> Response:
        started = perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            # Route templates keep label cardinality bounded, including for 404s.
            route = request.scope.get("route")
            endpoint = getattr(route, "path", "unmatched")
            method = request.method
            elapsed = perf_counter() - started
            self.requests.labels(method, endpoint, str(status)).inc()
            self.duration.labels(method, endpoint).observe(elapsed)
            log(
                "http_request",
                method=method,
                endpoint=endpoint,
                status=status,
                duration_ms=round(elapsed * 1000, 3),
            )
