from decimal import Decimal
from uuid import UUID

import grpc
from google.protobuf.timestamp_pb2 import Timestamp
from sqlalchemy import func, select

from generated import flight_pb2, flight_pb2_grpc

from app import cache
from app.db import Flight, SeatReservation, SessionLocal


def to_timestamp(dt):
    ts = Timestamp()
    ts.FromDatetime(dt)
    return ts


def flight_to_proto(f):
    return flight_pb2.Flight(
        id=str(f.id),
        flight_number=f.flight_number,
        airline_code=f.airline_code,
        airline_name=f.airline.name,
        origin=f.origin,
        destination=f.destination,
        departure_time=to_timestamp(f.departure_time),
        arrival_time=to_timestamp(f.arrival_time),
        total_seats=f.total_seats,
        available_seats=f.available_seats,
        price=float(f.price),
        status=flight_pb2.FlightStatus.Value(f.status),
    )


def reservation_to_proto(r):
    return flight_pb2.Reservation(
        id=str(r.id),
        flight_id=str(r.flight_id),
        booking_id=str(r.booking_id),
        seat_count=r.seat_count,
        status=flight_pb2.ReservationStatus.Value(r.status),
        created_at=to_timestamp(r.created_at),
    )


class FlightService(flight_pb2_grpc.FlightServiceServicer):

    async def SearchFlights(self, request, context):
        if not request.origin or not request.destination:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "origin and destination are required")

        date = request.date.ToDatetime().date() if request.HasField("date") else None
        key = cache.search_key(request.origin, request.destination, date)
        cached = await cache.get(key)
        if cached is not None:
            return flight_pb2.SearchFlightsResponse.FromString(cached)

        async with SessionLocal() as session:
            query = select(Flight).where(
                Flight.origin == request.origin,
                Flight.destination == request.destination,
                Flight.status == "SCHEDULED",
            )
            if date:
                query = query.where(func.date(func.timezone("UTC", Flight.departure_time)) == date)
            rows = await session.scalars(query.order_by(Flight.departure_time))
            response = flight_pb2.SearchFlightsResponse(flights=[flight_to_proto(f) for f in rows])

        await cache.put(key, response.SerializeToString())
        return response

    async def GetFlight(self, request, context):
        key = cache.flight_key(request.id)
        cached = await cache.get(key)
        if cached is not None:
            return flight_pb2.Flight.FromString(cached)

        async with SessionLocal() as session:
            flight = await session.get(Flight, UUID(request.id))
        if not flight:
            await context.abort(grpc.StatusCode.NOT_FOUND, "Flight not found")

        response = flight_to_proto(flight)
        await cache.put(key, response.SerializeToString())
        return response

    async def ReserveSeats(self, request, context):
        if request.seat_count <= 0:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "seat_count must be positive")

        async with SessionLocal() as session:
            flight = await session.get(Flight, UUID(request.flight_id), with_for_update=True)
            if not flight:
                await context.abort(grpc.StatusCode.NOT_FOUND, "Flight not found")

            reservation = await session.scalar(
                select(SeatReservation).where(SeatReservation.booking_id == UUID(request.booking_id))
            )
            if reservation:
                return reservation_to_proto(reservation)

            if flight.available_seats < request.seat_count:
                await context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "Not enough available seats")

            flight.available_seats -= request.seat_count
            reservation = SeatReservation(
                flight_id=flight.id,
                booking_id=UUID(request.booking_id),
                seat_count=request.seat_count,
            )
            session.add(reservation)
            await session.commit()
            await session.refresh(reservation)

        await cache.invalidate_flight(flight)
        return reservation_to_proto(reservation)

    async def ReleaseReservation(self, request, context):
        async with SessionLocal() as session:
            reservation = await session.scalar(
                select(SeatReservation)
                .where(SeatReservation.booking_id == UUID(request.booking_id), SeatReservation.status == "ACTIVE")
                .with_for_update()
            )
            if not reservation:
                await context.abort(grpc.StatusCode.NOT_FOUND, "Active reservation not found")

            flight = await session.get(Flight, reservation.flight_id, with_for_update=True)
            flight.available_seats += reservation.seat_count
            reservation.status = "RELEASED"
            await session.commit()

        await cache.invalidate_flight(flight)
        return reservation_to_proto(reservation)

    async def UpdateFlight(self, request, context):
        async with SessionLocal() as session:
            flight = await session.get(Flight, UUID(request.id), with_for_update=True)
            if not flight:
                await context.abort(grpc.StatusCode.NOT_FOUND, "Flight not found")

            if request.status:
                flight.status = flight_pb2.FlightStatus.Name(request.status)
            if request.HasField("price"):
                flight.price = Decimal(str(request.price))
            await session.commit()

        await cache.invalidate_flight(flight)
        return flight_to_proto(flight)
