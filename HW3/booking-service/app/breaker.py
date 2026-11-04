import logging
import os
import time

import grpc

CB_FAILURE_THRESHOLD = int(os.environ.get("CB_FAILURE_THRESHOLD", "5"))
CB_WINDOW_SECONDS = float(os.environ.get("CB_WINDOW_SECONDS", "30"))
CB_OPEN_TIMEOUT_SECONDS = float(os.environ.get("CB_OPEN_TIMEOUT_SECONDS", "15"))
FAILURE_CODES = (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED)

logger = logging.getLogger("circuit-breaker")


class CircuitOpenError(Exception):
    pass


class CircuitBreakerInterceptor(grpc.aio.UnaryUnaryClientInterceptor):

    def __init__(self):
        self.state = "CLOSED"
        self.failures = []
        self.opened_at = 0
        self.trial_in_progress = False

    def set_state(self, state):
        logger.warning("Circuit breaker: %s -> %s", self.state, state)
        self.state = state
        if state == "OPEN":
            self.opened_at = time.monotonic()
        self.failures = []

    def on_failure(self):
        if self.state == "HALF_OPEN":
            self.set_state("OPEN")
            return
        now = time.monotonic()
        self.failures = [t for t in self.failures if now - t < CB_WINDOW_SECONDS] + [now]
        if len(self.failures) >= CB_FAILURE_THRESHOLD:
            self.set_state("OPEN")

    def on_success(self):
        if self.state == "HALF_OPEN":
            self.set_state("CLOSED")

    async def intercept_unary_unary(self, continuation, client_call_details, request):
        if self.state == "OPEN" and time.monotonic() - self.opened_at >= CB_OPEN_TIMEOUT_SECONDS:
            self.set_state("HALF_OPEN")
        if self.state == "OPEN" or (self.state == "HALF_OPEN" and self.trial_in_progress):
            raise CircuitOpenError()

        self.trial_in_progress = self.state == "HALF_OPEN"
        try:
            call = await continuation(client_call_details, request)
            response = await call
        except grpc.aio.AioRpcError as e:
            if e.code() in FAILURE_CODES:
                self.on_failure()
            else:
                self.on_success()
            raise
        finally:
            self.trial_in_progress = False
        self.on_success()
        return response
