"""Schemas of the pest models of the rule-based risk index."""

from typing import Optional, List

from pydantic import BaseModel, ConfigDict, UUID4


class CreatePestModel(BaseModel):
    """A new pest model and the cultivations it applies to."""
    name: str
    description: Optional[str]
    geo_areas_of_application: Optional[str]
    cultivations: Optional[List[str]]

class UpdatePestModel(BaseModel):
    """Changes to a pest model."""
    name: Optional[str]
    description: Optional[str]
    geo_areas_of_application: Optional[str]

class PestModelDB(BaseModel):
    """A stored pest model."""
    model_config = ConfigDict(from_attributes=True)

    id: UUID4
    name: str
    description: Optional[str]
    geo_areas_of_application: Optional[str]

class PestModels(BaseModel):
    """A list of pest models."""
    pests: List[PestModelDB]
