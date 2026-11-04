import os

import grpc

from generated import flight_pb2_grpc

from app.breaker import CircuitBreakerInterceptor, CircuitOpenError
from app.errors import ApiError
from app.retry import RetryInterceptor

FLIGHT_SERVICE_ADDR = os.environ.get("FLIGHT_SERVICE_ADDR", "localhost:50051")
FLIGHT_API_KEY = os.environ.get("FLIGHT_API_KEY", "secret")
FLIGHT_TIMEOUT_SECONDS = float(os.environ.get("FLIGHT_TIMEOUT_SECONDS", "2"))

HTTP_CODES = {
    grpc.StatusCode.INVALID_ARGUMENT: 400,
    grpc.StatusCode.NOT_FOUND: 404,
    grpc.StatusCode.RESOURCE_EXHAUSTED: 409,
    grpc.StatusCode.UNAVAILABLE: 503,
    grpc.StatusCode.DEADLINE_EXCEEDED: 504,
}

stub = None


def get_stub():
    global stub
    if stub is None:
        channel = grpc.aio.insecure_channel(
            FLIGHT_SERVICE_ADDR,
            interceptors=[CircuitBreakerInterceptor(), RetryInterceptor()],
        )
        stub = flight_pb2_grpc.FlightServiceStub(channel)
    return stub


async def call(method, request):
    try:
        return await getattr(get_stub(), method)(
            request,
            metadata=[("x-api-key", FLIGHT_API_KEY)],
            timeout=FLIGHT_TIMEOUT_SECONDS,
        )
    except CircuitOpenError:
        raise ApiError(503, "FLIGHT_SERVICE_UNAVAILABLE", "Flight Service is unavailable, try again later")
    except grpc.aio.AioRpcError as e:
        raise ApiError(HTTP_CODES.get(e.code(), 500), e.code().name, e.details())
