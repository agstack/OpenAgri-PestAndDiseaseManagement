"""Crops, which the risk models (threat models) belong to."""

from typing import List
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException

import crud
from api import deps
from schemas.crop import CropCreate, CropDB

router = APIRouter()


@router.get("/", response_model=List[CropDB], dependencies=[Depends(deps.get_jwt)])
def list_crops(db: deps.DbSession):
    """All crops (the whole catalogue, as the calculation reads it)."""
    return crud.crop.get_multi(db=db, limit=crud.CATALOGUE_LIMIT)


@router.post("/", response_model=CropDB, dependencies=[Depends(deps.get_jwt)])
def create_crop(crop_in: CropCreate, db: deps.DbSession):
    """Adds a crop."""
    crop = crud.crop.create(db=db, obj_in=crop_in)
    if not crop:
        raise deps.database_error("save the crop")
    return crop


@router.delete("/{crop_id}/", response_model=CropDB, dependencies=[Depends(deps.require_platform_admin)])
def delete_crop(crop_id: UUID, db: deps.DbSession):
    """Deletes a crop and its risk models; 404 when there is no such crop."""
    obj = crud.crop.get(db=db, id=crop_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Crop not found")
    removed = crud.crop.remove(db=db, id=crop_id)
    if not removed:
        raise deps.database_error("delete the crop")
    return removed
