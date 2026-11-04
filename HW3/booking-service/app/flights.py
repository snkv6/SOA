from datetime import date as Date, datetime, time, timezone
from uuid import UUID

from fastapi import APIRouter
from google.protobuf.json_format import MessageToDict

from generated import flight_pb2

from app import flight_client

router = APIRouter()


def flight_to_dict(f):
    return MessageToDict(f, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)


@router.get("/flights")
async def search_flights(origin: str, destination: str, date: Date | None = None):
    request = flight_pb2.SearchFlightsRequest(origin=origin, destination=destination)
    if date:
        request.date.FromDatetime(datetime.combine(date, time.min, tzinfo=timezone.utc))
    response = await flight_client.call("SearchFlights", request)
    return [flight_to_dict(f) for f in response.flights]


@router.get("/flights/{id}")
async def get_flight(id: UUID):
    flight = await flight_client.call("GetFlight", flight_pb2.GetFlightRequest(id=str(id)))
    return flight_to_dict(flight)
