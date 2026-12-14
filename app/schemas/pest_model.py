"""Schemas of the pest models of the rule-based risk index."""

from typing import Optional, List

from pydantic import BaseModel, ConfigDict, UUID4

from schemas.provenance import ProvenanceIn, ProvenanceOut, ProvenanceUpdate


class CreatePestModel(ProvenanceIn):
    """A new pest model, the cultivations it applies to, who made it and where its values come from."""
    name: str
    description: Optional[str]
    geo_areas_of_application: Optional[str]
    cultivations: Optional[List[str]]

class UpdatePestModel(ProvenanceUpdate):
    """Changes to a pest model."""
    name: Optional[str]
    description: Optional[str]
    geo_areas_of_application: Optional[str]

class PestModelDB(ProvenanceOut):
    """A stored pest model and where it comes from."""
    model_config = ConfigDict(from_attributes=True)

    id: UUID4
    name: str
    description: Optional[str]
    geo_areas_of_application: Optional[str]

class PestModels(BaseModel):
    """A list of pest models."""
    pests: List[PestModelDB]
