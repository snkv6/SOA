import asyncio
import logging

import grpc

MAX_ATTEMPTS = 3
BASE_DELAY_SECONDS = 0.1
RETRY_CODES = (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED)

logger = logging.getLogger("retry")


class RetryInterceptor(grpc.aio.UnaryUnaryClientInterceptor):

    async def intercept_unary_unary(self, continuation, client_call_details, request):
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                call = await continuation(client_call_details, request)
                return await call
            except grpc.aio.AioRpcError as e:
                if e.code() not in RETRY_CODES or attempt == MAX_ATTEMPTS:
                    raise
                delay = BASE_DELAY_SECONDS * 2 ** (attempt - 1)
                logger.warning("%s failed with %s (attempt %s/%s), retry in %sms",
                               client_call_details.method.decode(), e.code().name, attempt, MAX_ATTEMPTS, int(delay * 1000))
                await asyncio.sleep(delay)
