import asyncio
import logging
import os

import grpc

from generated import flight_pb2_grpc

from app.auth import AuthInterceptor
from app.flights import FlightService

PORT = os.environ.get("PORT", "50051")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger("flight-service")


async def main():
    server = grpc.aio.server(interceptors=[AuthInterceptor()])
    flight_pb2_grpc.add_FlightServiceServicer_to_server(FlightService(), server)
    server.add_insecure_port(f"[::]:{PORT}")
    await server.start()
    logger.info("Flight Service started on port %s", PORT)
    await server.wait_for_termination()


if __name__ == "__main__":
    asyncio.run(main())
