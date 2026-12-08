"""Schemas of crops."""

from typing import Optional

from pydantic import BaseModel, ConfigDict, UUID4


class CropCreate(BaseModel):
    """A new crop."""
    name: str
    description: Optional[str] = None


class CropUpdate(BaseModel):
    """Changes to a crop."""
    name: Optional[str] = None
    description: Optional[str] = None


class CropDB(BaseModel):
    """A stored crop."""
    model_config = ConfigDict(from_attributes=True)

    id: UUID4
    name: str
    description: Optional[str] = None
