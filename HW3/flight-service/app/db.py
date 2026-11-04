import os
import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import DateTime, Enum, ForeignKey, Numeric, String, func
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql+psycopg://flight:flight@localhost:5432/flight",
)

engine = create_async_engine(DATABASE_URL)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


class Base(DeclarativeBase):
    pass


class Airline(Base):
    __tablename__ = "airlines"

    code: Mapped[str] = mapped_column(String(2), primary_key=True)
    name: Mapped[str] = mapped_column(String(255))


class Flight(Base):
    __tablename__ = "flights"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, server_default=func.gen_random_uuid())
    flight_number: Mapped[str] = mapped_column(String(10))
    airline_code: Mapped[str] = mapped_column(ForeignKey("airlines.code"))
    origin: Mapped[str] = mapped_column(String(3))
    destination: Mapped[str] = mapped_column(String(3))
    departure_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    arrival_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    total_seats: Mapped[int]
    available_seats: Mapped[int]
    price: Mapped[Decimal] = mapped_column(Numeric(12, 2))
    status: Mapped[str] = mapped_column(
        Enum("SCHEDULED", "DEPARTED", "CANCELLED", "COMPLETED", name="flight_status", create_type=False)
    )

    airline: Mapped[Airline] = relationship(lazy="selectin")


class SeatReservation(Base):
    __tablename__ = "seat_reservations"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, server_default=func.gen_random_uuid())
    flight_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("flights.id"))
    booking_id: Mapped[uuid.UUID] = mapped_column(unique=True)
    seat_count: Mapped[int]
    status: Mapped[str] = mapped_column(
        Enum("ACTIVE", "RELEASED", "EXPIRED", name="reservation_status", create_type=False),
        server_default="ACTIVE",
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
