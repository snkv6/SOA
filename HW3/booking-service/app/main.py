import logging

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.bookings import router as bookings_router
from app.errors import ApiError
from app.flights import router as flights_router

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

app = FastAPI(title="Booking Service")
app.include_router(flights_router)
app.include_router(bookings_router)


@app.exception_handler(ApiError)
async def api_error_handler(request, exc):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error_code": exc.error_code, "message": exc.message},
    )
