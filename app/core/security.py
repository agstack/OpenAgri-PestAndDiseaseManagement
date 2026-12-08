"""The service's own access tokens (JWT) and password hashing, used when it runs without GateKeeper."""

from datetime import datetime, timedelta

from fastapi import HTTPException
from pydantic import ValidationError

from .config import settings
from passlib.context import CryptContext

import jwt

pwd_context = CryptContext(schemes=["argon2"])


def _create_jwt(
        expiration_time: datetime,
        subject: str
) -> str:
    to_encode = {"exp": expiration_time, "sub": str(subject)}
    jw_token = jwt.encode(payload=to_encode, key=settings.JWT_KEY, algorithm=settings.JWT_ALGORITHM)
    return jw_token


def create_token(
        subject: str,
        expiration_time: int
) -> str:
    """A signed token for the user that expires after the given number of minutes."""
    expire = datetime.now() + timedelta(minutes=expiration_time)

    jw_token = _create_jwt(expiration_time=expire, subject=subject)

    return jw_token


def decode_token(
        access_token: str
) -> int:
    """The user id in a token; 403 when the token isn't valid or has expired."""
    try:
        payload = jwt.decode(
            access_token, settings.JWT_KEY, algorithms=[settings.JWT_ALGORITHM]
        )
    except (jwt.PyJWTError, ValidationError) as error:
        raise HTTPException(
            status_code=403,
            detail="Could not validate credentials",
        ) from error

    return payload["sub"]


def verify_password(plain_password: str, hashed_password: str) -> bool:
    """Whether the password matches the stored hash."""
    return pwd_context.verify(plain_password, hashed_password)


def get_password_hash(password: str) -> str:
    """The hash to store for a password (Argon2)."""
    return pwd_context.hash(password)
