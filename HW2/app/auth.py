import os
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from uuid import UUID

import bcrypt
import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPBearer
from sqlalchemy import select

from generated.apis.auth_api_base import BaseAuthApi
from generated.models.extra_models import TokenModel
from generated.models.token_pair import TokenPair
from generated.models.user_response import UserResponse

from app.db import SessionLocal, User
from app.errors import ApiError

JWT_SECRET = os.environ.get("JWT_SECRET", "bruhbruhbruhbruhbruhbruhbruhbruhbruhbruhbruhbruhbruhbruhbruhbruh")


def make_token(user, token_type, ttl):
    payload = {
        "sub": str(user.id),
        "role": user.role,
        "type": token_type,
        "exp": datetime.now(timezone.utc) + ttl,
    }
    return jwt.encode(payload, JWT_SECRET, algorithm="HS256")


def make_tokens(user):
    return TokenPair(
        access_token=make_token(user, "access", timedelta(minutes=15)),
        refresh_token=make_token(user, "refresh", timedelta(days=7)),
    )


@dataclass
class CurrentUser:
    id: UUID
    role: str


current_user = ContextVar("current_user")


async def check_access_token(request: Request, credentials=Depends(HTTPBearer(auto_error=False))):
    if not credentials:
        raise ApiError(401, "TOKEN_INVALID", "No access token")
    try:
        payload = jwt.decode(credentials.credentials, JWT_SECRET, algorithms=["HS256"])
    except jwt.ExpiredSignatureError:
        raise ApiError(401, "TOKEN_EXPIRED", "Access token expired")
    except jwt.InvalidTokenError:
        raise ApiError(401, "TOKEN_INVALID", "Invalid access token")
    if payload["type"] != "access":
        raise ApiError(401, "TOKEN_INVALID", "Invalid access token")

    current_user.set(CurrentUser(UUID(payload["sub"]), payload["role"]))
    request.state.user_id = payload["sub"]
    return TokenModel(sub=payload["sub"])


def require_role(*roles):
    user = current_user.get()
    if user.role not in roles:
        raise ApiError(403, "ACCESS_DENIED", "Access denied")
    return user


class AuthApi(BaseAuthApi):

    async def register(self, register_request):
        async with SessionLocal() as session:
            exists = await session.scalar(select(User.id).where(User.email == register_request.email))
            if exists:
                raise ApiError(409, "USER_ALREADY_EXISTS", "User already exists")

            password_hash = bcrypt.hashpw(register_request.password.encode(), bcrypt.gensalt()).decode()
            user = User(email=register_request.email, password_hash=password_hash, role=register_request.role)
            session.add(user)
            await session.commit()
            await session.refresh(user)
            return UserResponse(id=user.id, email=user.email, role=user.role, created_at=user.created_at)

    async def login(self, login_request):
        async with SessionLocal() as session:
            user = await session.scalar(select(User).where(User.email == login_request.email))
        if not user or not bcrypt.checkpw(login_request.password.encode(), user.password_hash.encode()):
            raise ApiError(401, "INVALID_CREDENTIALS", "Wrong email or password")
        return make_tokens(user)

    async def refresh(self, refresh_request):
        try:
            payload = jwt.decode(refresh_request.refresh_token, JWT_SECRET, algorithms=["HS256"])
        except jwt.InvalidTokenError:
            raise ApiError(401, "REFRESH_TOKEN_INVALID", "Invalid refresh token")
        if payload["type"] != "refresh":
            raise ApiError(401, "REFRESH_TOKEN_INVALID", "Invalid refresh token")

        async with SessionLocal() as session:
            user = await session.get(User, UUID(payload["sub"]))
        return make_tokens(user)
