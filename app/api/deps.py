"""What endpoints depend on: a database session, the checked access token, and checks on how the service
is installed (with GateKeeper, without it, or offline).
"""

from typing import Annotated, Generator

from fastapi import Depends, HTTPException
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy.orm import Session

from core.security import decode_token
from models import User
from crud import user

from core.config import settings
from db.session import SessionLocal
from utils import check_token_for_validity

reusable_oauth2 = OAuth2PasswordBearer(tokenUrl="/api/v1/login/access-token/", auto_error=not settings.DISABLE_AUTH)


def get_db() -> Generator:
    """A database session for one request, closed afterwards."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


DbSession = Annotated[Session, Depends(get_db)]


def database_error(action: str) -> HTTPException:
    """The answer when the database refused a change: it was rolled back (and logged), so nothing changed."""
    return HTTPException(
        status_code=500,
        detail=f"The database couldn't {action}; nothing was changed. Please try again.",
    )


def get_jwt(
        token: Annotated[str, Depends(reusable_oauth2)],
        db: DbSession
):
    """The request's access token, after checking it.

    With GateKeeper, GateKeeper checks it; otherwise it must be one of this service's tokens for an existing
    user. 403 without a token, 400 for a token that isn't valid. With DISABLE_AUTH nothing is checked.
    """
    if settings.DISABLE_AUTH:
        return "disabled"
    if not token:
        raise HTTPException(
            status_code=403,
            detail="Not authenticated"
        )

    # If you're using the gatekeeper, check whether the token in question is real
    if settings.USING_GATEKEEPER:
        if not check_token_for_validity(token=token, token_type="access"):
            raise HTTPException(
                status_code=400,
                detail="Error, invalid token"
            )
    else:
        user_id = decode_token(access_token=token)
        user_db = user.get(db=db, id=user_id)
        if not user_db:
            raise HTTPException(
                status_code=400,
                detail="Error, invalid token"
            )

    return token


AccessToken = Annotated[str, Depends(get_jwt)]


def get_refresh_token(
        refresh_token: str = None
):
    """The refresh token from the query, checked by GateKeeper when it is used; 401 without one."""
    if settings.DISABLE_AUTH:
        return "disabled"
    if not refresh_token:
        raise HTTPException(
            status_code=401,
            detail="Not authenticated"
        )

    # If you're using the gatekeeper, check whether the token in question is real
    if settings.USING_GATEKEEPER:
        if not check_token_for_validity(token=refresh_token, token_type="refresh"):
            raise HTTPException(
                status_code=400,
                detail="Error, invalid token"
            )

    return refresh_token


# Only use when you're expecting a token that came from PDM, not GK
def get_current_user(
        token: AccessToken,
        db: DbSession
) -> User:

    """The signed-in user of this service's own accounts; 400 when the token's user doesn't exist."""
    if settings.DISABLE_AUTH:
        return User(email="admin@local")

    user_id = decode_token(token)

    user_db = user.get(db=db, id=user_id)

    if not user_db:
        raise HTTPException(
            status_code=400,
            detail="User ID doesn't exist"
        )

    return user_db


def is_using_gatekeeper():
    """400 unless the service runs with GateKeeper."""
    if not settings.USING_GATEKEEPER:
        raise HTTPException(
            status_code=400,
            detail="Can't use this API without an instance of a gatekeeper"
        )


def is_not_using_gatekeeper():
    """400 when the service runs with GateKeeper."""
    if settings.USING_GATEKEEPER:
        raise HTTPException(
            status_code=400,
            detail="Can't use this API while connected to a gatekeeper"
        )


def is_offline_deployment():
    """403 unless the service is installed for offline use (OFFLINE_DEPLOYMENT)."""
    if not settings.OFFLINE_DEPLOYMENT:
        raise HTTPException(
            status_code=403,
            detail="This endpoint is only available in offline deployment mode."
        )
