import uuid
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select

from generated import flight_pb2

from app import flight_client
from app.db import Booking, SessionLocal
from app.errors import ApiError

router = APIRouter()


class BookingCreate(BaseModel):
    user_id: UUID
    flight_id: UUID
    passenger_name: str
    passenger_email: str
    seat_count: int = Field(gt=0)


class BookingResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    user_id: UUID
    flight_id: UUID
    passenger_name: str
    passenger_email: str
    seat_count: int
    total_price: float
    status: str
    created_at: datetime


async def get_or_404(session, booking_id, lock=False):
    booking = await session.get(Booking, booking_id, with_for_update=lock)
    if not booking:
        raise ApiError(404, "BOOKING_NOT_FOUND", "Booking not found")
    return booking


@router.post("/bookings", status_code=201, response_model=BookingResponse)
async def create_booking(data: BookingCreate):
    flight = await flight_client.call("GetFlight", flight_pb2.GetFlightRequest(id=str(data.flight_id)))

    booking_id = uuid.uuid4()
    await flight_client.call("ReserveSeats", flight_pb2.ReserveSeatsRequest(
        flight_id=str(data.flight_id),
        seat_count=data.seat_count,
        booking_id=str(booking_id),
    ))

    booking = Booking(
        id=booking_id,
        user_id=data.user_id,
        flight_id=data.flight_id,
        passenger_name=data.passenger_name,
        passenger_email=data.passenger_email,
        seat_count=data.seat_count,
        total_price=Decimal(str(flight.price)) * data.seat_count,
        status="CONFIRMED",
    )
    async with SessionLocal() as session:
        session.add(booking)
        try:
            await session.commit()
        except Exception:
            await flight_client.call("ReleaseReservation", flight_pb2.ReleaseReservationRequest(booking_id=str(booking_id)))
            raise
        await session.refresh(booking)
    return booking


@router.get("/bookings/{id}", response_model=BookingResponse)
async def get_booking(id: UUID):
    async with SessionLocal() as session:
        return await get_or_404(session, id)


@router.post("/bookings/{id}/cancel", response_model=BookingResponse)
async def cancel_booking(id: UUID):
    async with SessionLocal() as session:
        booking = await get_or_404(session, id, lock=True)
        if booking.status != "CONFIRMED":
            raise ApiError(409, "BOOKING_NOT_CONFIRMED", f"Can't cancel booking in status {booking.status}")

        await flight_client.call("ReleaseReservation", flight_pb2.ReleaseReservationRequest(booking_id=str(id)))

        booking.status = "CANCELLED"
        await session.commit()
        return booking


@router.get("/bookings", response_model=list[BookingResponse])
async def list_bookings(user_id: UUID):
    async with SessionLocal() as session:
        rows = await session.scalars(select(Booking).where(Booking.user_id == user_id).order_by(Booking.created_at))
        return list(rows)
