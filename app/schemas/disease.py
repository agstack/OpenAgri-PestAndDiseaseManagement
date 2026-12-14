"""Schemas of pests and diseases and their growing-degree-day stages, with the limits on their values."""

import datetime
import re
from typing import Annotated, Optional, List

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator
from pydantic import UUID4

from schemas.provenance import ProvenanceIn, ProvenanceOut, ProvenanceUpdate

# Accumulated growing degree-days (°C·day) a GDD interval may start or end at.
# A whole year at a 30 °C daily mean above a base of 0 °C adds up to about 11,000, so 100,000
# leaves plenty of room while staying far below the database's 32-bit Integer column
# (2,147,483,647), which used to overflow and leave half-saved pests.
MAX_GDD = 100_000
# Base temperature (°C) below which the pest doesn't develop; the dashboard uses the same range.
MIN_BASE_TEMPERATURE = -10
MAX_BASE_TEMPERATURE = 40

# EPPO codes are 5 or 6 capital letters or digits, e.g. VENTIN for apple scab; the dashboard checks the same.
_EPPO_CODE = re.compile(r"[A-Z0-9]{5,6}")


def eppo_code_problem(code: str) -> Optional[str]:
    """Why `code` (already trimmed) isn't an EPPO code, or None when it is."""
    if not _EPPO_CODE.fullmatch(code):
        return "'{}' isn't an EPPO code: use its 5 or 6 capital letters or digits, e.g. VENTIN.".format(code)
    return None


def _eppo_code(code: str) -> str:
    problem = eppo_code_problem(code)
    if problem:
        raise ValueError(problem)
    return code


# Text that must say something: spaces around it are removed first, so spaces alone count as empty.
FilledText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
EppoCode = Annotated[str, StringConstraints(strip_whitespace=True), AfterValidator(_eppo_code)]


class CreateDisease(ProvenanceIn):
    """A pest as saved, without its stages."""
    name: str
    eppo_code: str
    base_gdd: int
    description: Optional[str]


class GDDIntervalDB(BaseModel):
    """A stored GDD stage."""
    model_config = ConfigDict(from_attributes=True)

    id: int
    start: int
    end: int
    descriptor: str


class DiseaseDB(ProvenanceOut):
    """A stored pest with its GDD stages and where it comes from."""
    model_config = ConfigDict(from_attributes=True)

    id: UUID4
    name: str
    eppo_code: str
    base_gdd: int
    description: Optional[str]
    gdd_points: List[GDDIntervalDB]


class ListDisease(BaseModel):
    """A list of pests."""
    diseases: List[DiseaseDB]


class _GDDBounds(BaseModel):
    start: int = Field(ge=0, le=MAX_GDD)
    end: int = Field(ge=0, le=MAX_GDD)
    descriptor: FilledText

    @model_validator(mode="after")
    def end_after_start(self):
        """A stage must end after it starts."""
        if self.end <= self.start:
            raise ValueError(f"end ({self.end}) must be greater than start ({self.start})")
        return self


class GDDIntervalInput(_GDDBounds):
    """A GDD stage of a new pest."""
    pass


class InputDisease(ProvenanceIn):
    """A new pest: name, EPPO code, base temperature, optional description, at least one GDD stage, and who made
    the model and where its values come from."""
    name: FilledText
    eppo_code: EppoCode
    base_gdd: int = Field(ge=MIN_BASE_TEMPERATURE, le=MAX_BASE_TEMPERATURE)
    description: Optional[FilledText]
    gdd_points: List[GDDIntervalInput] = Field(min_length=1)


class GDDResponseChunk(BaseModel):
    """One day of a GDD calculation: the day's degree days, the total so far and the stage reached."""
    date: datetime.date
    gdd_value: int
    accumulated_gdd: int
    descriptor: str


class DiseaseModel(ProvenanceOut):
    """A pest with its stages, its calculated degree days, and the model that gave them."""
    name: str
    eppo_code: str
    base_gdd: int
    description: Optional[str]
    gdd_points: List[GDDIntervalDB]
    gdd_values: List[GDDResponseChunk]


class UpdateGDDInterval(_GDDBounds):
    """A GDD stage that replaces the stored ones."""
    pass


class UpdateDiseaseModel(ProvenanceUpdate):
    """Only the fields sent are changed.

    A changed EPPO code is checked by the endpoint (eppo_code_problem), so a pest saved earlier with another code can
    still be edited while its code is kept, as in the dashboard.
    """
    name: FilledText | None = None
    eppo_code: FilledText | None = None
    base_gdd: int | None = Field(None, ge=MIN_BASE_TEMPERATURE, le=MAX_BASE_TEMPERATURE)
    description: FilledText | None = None
    gdd_points: List[UpdateGDDInterval] | None = Field(None, min_length=1)

    @field_validator("name", "eppo_code", "base_gdd", "gdd_points")
    @classmethod
    def not_null(cls, value):
        """Refuses null for the fields that can be left out but not emptied."""
        # Leaving a field out keeps it; sending null would break the NOT NULL columns.
        if value is None:
            raise ValueError("can be left out but not set to null")
        return value


class GDDResponse(BaseModel):
    """Degree days for each pest asked for."""
    models: List[DiseaseModel]
