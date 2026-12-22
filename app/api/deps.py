"""What endpoints depend on: a database session, the checked access token, and checks on how the service
is installed (with GateKeeper, without it, or offline).
"""

import datetime
from typing import Annotated, Generator, Optional

import jwt

from fastapi import Depends, Form, HTTPException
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


def provenance_form(
    author: Annotated[str, Form(description="Who made the models in the file: company, institute or person.")],
    citation: Annotated[str, Form(description="Where their values come from: a paper (with DOI), a report or a page.")],
    version: Annotated[Optional[str], Form()] = None,
    license: Annotated[Optional[str], Form(description="The models' licence, e.g. Apache-2.0.")] = None,
    validation_status: Annotated[Optional[str], Form(description="unknown, literature, expert_reviewed or "
                                                                 "field_validated")] = None,
    validation_note: Annotated[Optional[str], Form(description="What was checked, where and when.")] = None,
) -> dict:
    """Who made the models of an uploaded file and where their values come from: form fields sent with the file.

    Checked as for a single model (author and citation required); 422 otherwise. Each model then gets its own
    model_uuid.
    """
    from pydantic import ValidationError
    from schemas.provenance import ProvenanceIn

    from schemas.provenance import VERIFIED

    if validation_status in VERIFIED:
        raise HTTPException(
            status_code=422,
            detail="The models of an imported file can be marked at most 'literature'; a platform admin can mark a "
                   "model as reviewed by an expert or checked in the field afterwards, one by one.",
        )
    given = {"author": author, "citation": citation, "version": version, "license": license,
             "validation_note": validation_note}
    if validation_status is not None:
        given["validation_status"] = validation_status
    try:
        checked = ProvenanceIn(**given)
    except ValidationError as e:
        raise HTTPException(
            status_code=422,
            detail=[{"loc": ["body", *map(str, err["loc"])], "msg": err["msg"], "type": err["type"]}
                    for err in e.errors()],
        ) from e
    return checked.model_dump(exclude={"model_uuid"})


def _username(token: str) -> str:
    """Who is signed in, from the access token's claims (already checked by GateKeeper or this service)."""
    if settings.DISABLE_AUTH or token == "disabled":
        return "(sign-in turned off)"
    try:
        claims = jwt.decode(token, options={"verify_signature": False})
    except jwt.PyJWTError:
        return "(unknown)"
    who = claims.get("username") or claims.get("email") or claims.get("user_id") or claims.get("sub")
    return str(who or "(unknown)")


def _is_platform_admin(token: str) -> bool:
    """Whether the signed-in account is a platform admin: GateKeeper says so (api/me/). Without GateKeeper, the
    accounts of this service are its operators' own, and without sign-in there is no one to tell apart."""
    if settings.DISABLE_AUTH or token == "disabled" or not settings.USING_GATEKEEPER:
        return True
    from utils.gatekeeper_client import GatekeeperClient
    account = GatekeeperClient(str(settings.GATEKEEPER_BASE_URL)).me(token)
    return bool(account and account.get("is_platform_admin"))


def require_platform_admin(token: AccessToken) -> str:
    """The checked access token of a platform admin; 403 for anyone else.

    For the routes that delete or import the shared crops, risk models and diseases: every farm on the
    installation uses them, so an editor's account must not be able to remove them.
    """
    if not _is_platform_admin(token):
        raise HTTPException(status_code=403, detail="Only platform admins can delete or import the shared risk models.")
    return token


def validation_change(token: str, status, note, stored=None, fields_set=None) -> dict:
    """Checks a model's validation status as it is added or changed, and says who set it and when.

    stored is the model before a change (None when it is added); fields_set, the fields a change sends. "Reviewed by an
    expert" and "checked in the field" need a note (422) and a platform admin (403). Returns validation_set_by and
    validation_set_at when the status or note is set or changed, else {}.
    """
    from schemas.provenance import VERIFIED, VERIFIED_NOTE_MESSAGE

    sent = fields_set if fields_set is not None else {"validation_status", "validation_note"}
    before_status = getattr(stored, "validation_status", "unknown")
    before_note = getattr(stored, "validation_note", None)
    new_status = status if "validation_status" in sent and status is not None else before_status
    new_note = note if "validation_note" in sent else before_note
    if (new_status, new_note) == (before_status, before_note):
        return {}
    if new_status in VERIFIED:
        if not new_note:
            raise HTTPException(status_code=422, detail=VERIFIED_NOTE_MESSAGE)
        if not _is_platform_admin(token):
            raise HTTPException(
                status_code=403,
                detail="Only platform admins can mark a model as reviewed by an expert or checked in the field.",
            )
    return {"validation_set_by": _username(token)[:150],
            "validation_set_at": datetime.datetime.now(datetime.timezone.utc)}
