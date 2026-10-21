from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from generated.apis.auth_api import router as auth_router
from generated.apis.orders_api import router as orders_router
from generated.apis.products_api import router as products_router
from generated.apis.promo_codes_api import router as promo_codes_router
from generated.security_api import get_token_bearerAuth

import app.products
import app.promo_codes
import app.orders
from app.auth import check_access_token
from app.errors import ApiError
from app.logs import log_requests

app = FastAPI(title="Marketplace API")
app.include_router(auth_router)
app.include_router(products_router)
app.include_router(promo_codes_router)
app.include_router(orders_router)
app.middleware("http")(log_requests)
app.dependency_overrides[get_token_bearerAuth] = check_access_token


@app.exception_handler(ApiError)
async def api_error_handler(request, exc):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error_code": exc.error_code, "message": exc.message, "details": exc.details},
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request, exc):
    errors = {}
    for e in exc.errors():
        field = ".".join(str(x) for x in e["loc"][1:] if "-" not in str(x))
        errors.setdefault(field, e["msg"])
    return JSONResponse(
        status_code=400,
        content={
            "error_code": "VALIDATION_ERROR",
            "message": "Validation error",
            "details": {"errors": [{"field": f, "message": m} for f, m in errors.items()]},
        },
    )