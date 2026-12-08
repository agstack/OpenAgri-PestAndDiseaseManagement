"""Schemas of the tool endpoints, and reading model ids from the path."""

from fastapi import Path, HTTPException
from pydantic import BaseModel, ValidationError, UUID4


class DatasetIds(BaseModel):
    """Model ids."""
    ids: list[UUID4]

def list_path_param(model_ids: str = Path()):
    """The comma-separated model ids of the path; 400 when one isn't a UUID."""
    try:
        ids = DatasetIds(ids=[x for x in model_ids.split(",")])
    except ValidationError as error:
        raise HTTPException(400, "Dataset IDs must be valid uuids.") from error

    return ids
