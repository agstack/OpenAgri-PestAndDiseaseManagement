import datetime
from typing import Optional, List

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic import UUID4

# Accumulated growing degree-days (°C·day) a GDD interval may start or end at.
# A whole year at a 30 °C daily mean above a base of 0 °C adds up to about 11,000, so 100,000
# leaves plenty of room while staying far below the database's 32-bit Integer column
# (2,147,483,647), which used to overflow and leave half-saved pests.
MAX_GDD = 100_000
# Base temperature (°C) below which the pest doesn't develop; the dashboard uses the same range.
MIN_BASE_TEMPERATURE = -10
MAX_BASE_TEMPERATURE = 40


class CreateDisease(BaseModel):
    name: str
    eppo_code: str
    base_gdd: int
    description: Optional[str]


class GDDIntervalDB(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    start: int
    end: int
    descriptor: str


class DiseaseDB(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID4
    name: str
    eppo_code: str
    base_gdd: int
    description: Optional[str]
    gdd_points: List[GDDIntervalDB]


class ListDisease(BaseModel):
    diseases: List[DiseaseDB]


class _GDDBounds(BaseModel):
    start: int = Field(ge=0, le=MAX_GDD)
    end: int = Field(ge=0, le=MAX_GDD)
    descriptor: str

    @model_validator(mode="after")
    def end_after_start(self):
        if self.end <= self.start:
            raise ValueError(f"end ({self.end}) must be greater than start ({self.start})")
        return self


class GDDIntervalInput(_GDDBounds):
    pass


class InputDisease(BaseModel):
    name: str
    eppo_code: str
    base_gdd: int = Field(ge=MIN_BASE_TEMPERATURE, le=MAX_BASE_TEMPERATURE)
    description: Optional[str]
    gdd_points: List[GDDIntervalInput] = Field(min_length=1)


class GDDResponseChunk(BaseModel):
    date: datetime.date
    gdd_value: int
    accumulated_gdd: int
    descriptor: str


class DiseaseModel(BaseModel):
    name: str
    eppo_code: str
    base_gdd: int
    description: Optional[str]
    gdd_points: List[GDDIntervalDB]
    gdd_values: List[GDDResponseChunk]


class UpdateGDDInterval(_GDDBounds):
    pass


class UpdateDiseaseModel(BaseModel):
    name: str | None = None
    eppo_code: str | None = None
    base_gdd: int | None = Field(None, ge=MIN_BASE_TEMPERATURE, le=MAX_BASE_TEMPERATURE)
    description: str | None = None
    gdd_points: List[UpdateGDDInterval] | None = Field(None, min_length=1)

    @field_validator("name", "eppo_code", "base_gdd", "gdd_points")
    @classmethod
    def not_null(cls, value):
        # Leaving a field out keeps it; sending null would break the NOT NULL columns.
        if value is None:
            raise ValueError("can be left out but not set to null")
        return value


class GDDResponse(BaseModel):
    models: List[DiseaseModel]
