"""Pests and diseases with their growing-degree-day stages, used by the GDD calculation."""

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.exc import DataError, IntegrityError, SQLAlchemyError

import crud
from api import deps
from schemas import ListDisease, InputDisease, DiseaseDB, Message, CreateDisease, UpdateDiseaseModel
from schemas.disease import eppo_code_problem
from schemas.provenance import PROVENANCE_FIELDS
from pydantic import UUID4

from http import HTTPStatus

router = APIRouter()


def _save_failed(error: SQLAlchemyError) -> HTTPException:
    """The HTTP error for a failed save; the crud layer has already rolled back, so nothing was stored."""
    if isinstance(error, (DataError, IntegrityError)):
        return HTTPException(
            status_code=422,
            detail="The database refused one of the values; nothing was saved.",
        )
    return HTTPException(
        status_code=500,
        detail="A database error occurred; nothing was saved. Please try again.",
    )


@router.get("/", response_model=ListDisease, dependencies=[Depends(deps.get_jwt)])
def get_all_diseases(
        db: deps.DbSession
) -> ListDisease:
    """
    Returns a list of all diseases
    """

    response = crud.disease.get_all(db=db)

    return ListDisease(diseases=response)

@router.post("/", response_model=DiseaseDB, dependencies=[Depends(deps.get_jwt)])
def create_disease(
        input_obj: InputDisease,
        db: deps.DbSession,
        token: deps.AccessToken,
) -> DiseaseDB:
    """Create a new disease with its GDD points, all in one transaction.

    Name, description and each GDD point's descriptor are trimmed and can't be empty; the EPPO code is
    5 or 6 capital letters or digits. GDD points: start and end between 0 and 100,000, end greater than
    start (checked by the schema).
    """

    extra = deps.validation_change(token, input_obj.validation_status, input_obj.validation_note)
    try:
        disease_db = crud.disease.create_with_gdd_points(
            db=db,
            disease_schema=CreateDisease(
                name=input_obj.name,
                eppo_code=input_obj.eppo_code,
                base_gdd=input_obj.base_gdd,
                description=input_obj.description,
                **input_obj.model_dump(include=set(PROVENANCE_FIELDS)),
            ),
            gdd_points=input_obj.gdd_points,
            extra=extra,
        )
    except SQLAlchemyError as e:
        raise _save_failed(e) from e

    return disease_db


@router.get("/{disease_name}/", response_model=DiseaseDB, dependencies=[Depends(deps.get_jwt)])
def get_by_name(
        disease_name: str,
        db: deps.DbSession
) -> DiseaseDB:
    """
    Returns a disease by name, if it exists
    """

    disease_db = crud.disease.get_by_name(db=db, name=disease_name)

    if not disease_db:
        raise HTTPException(
            status_code=400,
            detail="Error, disease with name {} does not exist".format(disease_name)
        )

    return disease_db

@router.delete("/{disease_id}/", response_model=Message, dependencies=[Depends(deps.require_platform_admin)])
def remove_disease(
        disease_id: UUID4,
        db: deps.DbSession
) -> Message:
    """
    Remove a disease by ID
    """

    disease_db = crud.disease.get(db=db, id=disease_id)

    if not disease_db:
        raise HTTPException(
            status_code=400,
            detail="Error, disease with ID {} does not exist".format(disease_id)
        )

    if not crud.disease.remove(db=db, id=disease_id):
        raise deps.database_error("delete the pest")

    response_obj = Message(message="Successfully removed disease with ID {}".format(disease_id))

    return response_obj

@router.patch("/{disease_id}/", status_code=HTTPStatus.NO_CONTENT, dependencies=[Depends(deps.get_jwt)])
def patch_disease(
        disease_id: UUID4,
        disease_model: UpdateDiseaseModel,
        db: deps.DbSession,
        token: deps.AccessToken,
):
    """
    Patch an existing disease by passing values that should be updated

    The same checks as on create. A changed EPPO code must be 5 or 6 capital letters or digits; an
    unchanged one is kept as it is, so pests saved before this check can still be edited.
    """

    disease_db = crud.disease.get(db=db, id=disease_id)

    if not disease_db:
        raise HTTPException(
            status_code=400,
            detail="Error, cannot update disease model that doesn't exist."
        )

    disease_unpacked = disease_model.model_dump(exclude_unset=True)
    disease_unpacked.update(deps.validation_change(token, disease_model.validation_status,
                                                   disease_model.validation_note, stored=disease_db,
                                                   fields_set=disease_model.model_fields_set))

    new_eppo_code = disease_unpacked.get("eppo_code")
    if new_eppo_code is not None and new_eppo_code != (disease_db.eppo_code or "").strip():
        problem = eppo_code_problem(new_eppo_code)
        if problem:
            raise HTTPException(status_code=422, detail=problem)

    try:
        crud.disease.update_with_gdd_points_overwrite(db=db, db_obj=disease_db, obj_in=disease_unpacked)
    except SQLAlchemyError as e:
        raise _save_failed(e) from e

    return
