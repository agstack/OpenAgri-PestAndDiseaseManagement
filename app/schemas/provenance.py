"""Where a model comes from and how far it has been checked, as the API takes and gives it (all kinds of model)."""

import datetime
import uuid
from enum import Enum
from typing import Annotated, Optional

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator


class ValidationStatus(str, Enum):
    """How far a model has been checked, from least to most evidence."""
    unknown = "unknown"                  # nobody has said how the model was checked
    literature = "literature"            # values from published sources, named in the citation; not checked in fields
    expert_reviewed = "expert_reviewed"  # reviewed by an agronomist or plant-protection expert
    field_validated = "field_validated"  # compared with field observations (where and when: the validation note)


def _text(max_length: int):
    return Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=max_length)]


Author, Citation, Version, License, ValidationNote = _text(200), _text(500), _text(30), _text(50), _text(500)


def _blank_as_none(value):
    """Optional text: spaces around it are removed, and text of only spaces counts as not given."""
    if isinstance(value, str):
        return value.strip() or None
    return value


VERIFIED = (ValidationStatus.expert_reviewed.value, ValidationStatus.field_validated.value)
VERIFIED_NOTE_MESSAGE = ("validation_note is required for expert_reviewed and field_validated: say who reviewed the "
                         "model, or where and when it was checked in the field.")


class ProvenanceIn(BaseModel):
    """Who made a new model and where its values come from (both required), with its version, licence and checks."""
    model_config = ConfigDict(use_enum_values=True)

    author: Author = Field(description="Who made the model: company, institute or person.")
    citation: Citation = Field(description="Where its values come from: a paper (with DOI), a report or a web page.")
    version: Optional[Version] = None
    license: Optional[License] = Field(None, description="The model's licence, e.g. Apache-2.0.")
    validation_status: ValidationStatus = ValidationStatus.unknown
    validation_note: Optional[ValidationNote] = Field(None, description="What was checked, where and when.")
    model_uuid: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        description="Names the model on every installation; give the one the model came with, if any.",
    )

    _blank_as_none = field_validator("version", "license", "validation_note", mode="before")(_blank_as_none)

    @model_validator(mode="after")
    def verified_needs_a_note(self):
        """Reviewed by an expert or checked in the field: the note must say by whom, or where and when."""
        if self.validation_status in VERIFIED and not self.validation_note:
            raise ValueError(VERIFIED_NOTE_MESSAGE)
        return self


class ProvenanceUpdate(BaseModel):
    """Only the fields sent are changed. Author, citation and status can't be emptied; model_uuid can't be changed."""
    model_config = ConfigDict(use_enum_values=True)

    author: Optional[Author] = None
    citation: Optional[Citation] = None
    version: Optional[Version] = None
    license: Optional[License] = None
    validation_status: Optional[ValidationStatus] = None
    validation_note: Optional[ValidationNote] = None

    _blank_as_none = field_validator("version", "license", "validation_note", mode="before")(_blank_as_none)

    @field_validator("author", "citation", "validation_status")
    @classmethod
    def provenance_not_null(cls, value):
        """Refuses null for author, citation and validation status (left out, they are kept)."""
        if value is None:
            raise ValueError("can be left out but not set to null")
        return value


class ProvenanceOut(BaseModel):
    """Where a stored model comes from; author and citation are empty for models added before they were asked for."""
    model_uuid: Optional[uuid.UUID] = None
    version: Optional[str] = None
    author: Optional[str] = None
    citation: Optional[str] = None
    license: Optional[str] = None
    validation_status: str = ValidationStatus.unknown.value
    validation_note: Optional[str] = None
    validation_set_by: Optional[str] = None
    validation_set_at: Optional[datetime.datetime] = None


PROVENANCE_FIELDS = tuple(ProvenanceOut.model_fields)


def provenance_of(stored) -> dict:
    """The provenance fields a stored model has (leaving out empty ones), for answers built field by field."""
    values = {name: getattr(stored, name, None) for name in PROVENANCE_FIELDS}
    return {name: value for name, value in values.items() if value is not None}
