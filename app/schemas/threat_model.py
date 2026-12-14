"""Schemas of risk models (threat models): the fuzzy rules, the biological parameters and their limits."""

import math
from typing import Annotated, List, Optional
from enum import Enum

from pydantic import BaseModel, ConfigDict, UUID4, Field, StringConstraints, field_validator, model_validator

from schemas.provenance import ProvenanceIn, ProvenanceOut, ProvenanceUpdate
from utils import iagro_pdm
from utils.threat_model_warnings import collect_warnings


def _nan_as_text(value):
    """For mode="before" validators on numbers of models with allow_inf_nan=False.

    NaN and infinity, which Python's JSON reader accepts, are handed on as text ("nan", "inf"): they are still refused
    ("Input should be a finite number"), but the 422 answer, which repeats the input, can be written as JSON.
    """
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    return value


def _blank_as_none(value):
    """Optional text: spaces around it are removed, and text of only spaces counts as not given."""
    if isinstance(value, str):
        return value.strip() or None
    return value


# Scientific and common names: trimmed, then 1 to 50 characters (the database columns are String(50)).
ThreatModelName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=50)]


class RiskLevel(str, Enum):
    """The risk level a fuzzy rule gives."""
    low      = "low"
    moderate = "moderate"
    high     = "high"
    critical = "critical"


class FuzzyRule(BaseModel):
    """A fuzzy rule: the humidity and temperature ranges and the least rain (over 3 days) in which the
    pest's risk reaches the rule's level.
    """
    hum_lo:     float = Field(0.0,   ge=0.0,   le=100.0)
    hum_hi:     float = Field(100.0, ge=0.0,   le=100.0)
    temp_lo:    float = Field(-999.0)
    temp_hi:    float = Field(999.0)
    rain_min:   float = Field(0.0,   ge=0.0)
    risk_level: RiskLevel
    type:       Optional[str] = None  # "fungal" | "insect" — informational

    @model_validator(mode="after")
    def hum_range_valid(self) -> "FuzzyRule":
        """The humidity range must run from low to high."""
        if self.hum_lo > self.hum_hi:
            raise ValueError("hum_lo must be <= hum_hi")
        return self

    @model_validator(mode="after")
    def temp_range_valid(self) -> "FuzzyRule":
        """The temperature range must run from low to high."""
        if self.temp_lo > self.temp_hi:
            raise ValueError("temp_lo must be <= temp_hi")
        return self


# Pairs where the second value can't be below the first (when both are given): the optimal range lies
# inside the survival range, and each window runs from low to high. The dashboard checks the same.
BIO_PARAM_ORDER = (
    ("t_lethal_min", "t_optimal_min"),
    ("t_optimal_min", "t_optimal_max"),
    ("t_optimal_max", "t_lethal_max"),
    ("t_lethal_min", "t_lethal_max"),
    ("pheno_frac_lo", "pheno_frac_hi"),
    ("pheno_lo", "pheno_hi"),
)


class BioParams(BaseModel):
    """Temperatures (°C) may be any number.

    Hours, streaks, phenology fractions and growing degree-days can't be negative, and a streak is a whole number of
    days. A whole definition is replaced on update, so these checks always see every value that will be stored.
    """
    model_config = ConfigDict(allow_inf_nan=False)

    t_base:                     float           = 5.0
    t_lethal_min:               Optional[float] = None
    t_lethal_max:               Optional[float] = None
    t_optimal_min:              Optional[float] = None
    t_optimal_max:              Optional[float] = None
    min_streak:                 Optional[int]   = Field(None, ge=0)
    pheno_frac_lo:              Optional[float] = Field(None, ge=0)
    pheno_frac_hi:              Optional[float] = Field(None, ge=0)
    pheno_frac_ref_gdd5:        Optional[float] = Field(None, ge=0)
    pheno_lo:                   Optional[float] = Field(None, ge=0)
    pheno_hi:                   Optional[float] = Field(None, ge=0)
    min_wetness_hours_critical: Optional[float] = Field(None, ge=0)
    min_wetness_hours_high:     Optional[float] = Field(None, ge=0)

    _nan_as_text = field_validator("*", mode="before")(_nan_as_text)

    @model_validator(mode="after")
    def ranges_run_from_low_to_high(self) -> "BioParams":
        """Each pair in BIO_PARAM_ORDER must run from low to high when both are given."""
        problems = [
            f"{high} ({getattr(self, high)}) can't be lower than {low} ({getattr(self, low)})"
            for low, high in BIO_PARAM_ORDER
            if getattr(self, low) is not None and getattr(self, high) is not None
            and getattr(self, high) < getattr(self, low)
        ]
        if problems:
            raise ValueError("; ".join(problems))
        return self


class ThreatModelDefinition(BaseModel):
    """A risk model's biological parameters and at least one fuzzy rule."""
    bio_params:  BioParams
    fuzzy_rules: List[FuzzyRule] = Field(..., min_length=1)


class ThreatModelCreate(ProvenanceIn):
    """A new risk model of a pest on a crop, with who made it and where its values come from."""
    scientific_name: ThreatModelName
    common_name:     ThreatModelName
    label:           Optional[str] = Field(None, max_length=50)
    note:            Optional[str] = Field(None, max_length=300)
    definition:      ThreatModelDefinition
    crop_id:         UUID4

    _blank_as_none = field_validator("label", "note", mode="before")(_blank_as_none)


class ThreatModelUpdate(ProvenanceUpdate):
    """Only the fields sent are changed; a definition sent replaces the stored one as a whole.

    The endpoint checks that a changed crop_id names a crop that exists.
    """
    scientific_name: Optional[ThreatModelName] = None
    common_name:     Optional[ThreatModelName] = None
    label:           Optional[str] = Field(None, max_length=50)
    note:            Optional[str] = Field(None, max_length=300)
    definition:      Optional[ThreatModelDefinition] = None
    crop_id:         Optional[UUID4] = None

    _blank_as_none = field_validator("label", "note", mode="before")(_blank_as_none)

    @field_validator("scientific_name", "common_name", "definition", "crop_id")
    @classmethod
    def not_null(cls, value):
        """Refuses null for the fields that can be left out but not emptied."""
        # Leaving a field out keeps it; null would empty a column that must have a value.
        if value is None:
            raise ValueError("can be left out but not set to null")
        return value


class ThreatModelDB(ProvenanceOut):
    """A stored risk model, where it comes from, and warnings about a definition that can't tell weather apart."""
    model_config = ConfigDict(from_attributes=True)

    id:              UUID4
    scientific_name: str
    common_name:     str
    label:           Optional[str] = None
    note:            Optional[str] = None
    definition:      dict
    crop_id:         UUID4
    warnings:        List[str] = []

    @model_validator(mode="after")
    def populate_warnings(self) -> "ThreatModelDB":
        """Adds the warnings of collect_warnings for the stored definition.

        A model of Agrobit's iAgro PDM package shows the package's rules and parameters instead (for reading: the
        package calculates it, see utils.iagro_pdm).
        """
        engine = iagro_pdm.engine_of(self.definition)
        if engine:
            self.definition = iagro_pdm.display_definition(engine)
            return self
        if isinstance(self.definition, dict):
            self.warnings = collect_warnings(self.definition)
        return self
