import os

import grpc

API_KEY = os.environ.get("FLIGHT_API_KEY", "secret")


async def deny(request, context):
    await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid or missing API key")


class AuthInterceptor(grpc.aio.ServerInterceptor):

    async def intercept_service(self, continuation, handler_call_details):
        metadata = dict(handler_call_details.invocation_metadata)
        if metadata.get("x-api-key") != API_KEY:
            return grpc.unary_unary_rpc_method_handler(deny)
        return await continuation(handler_call_details)
