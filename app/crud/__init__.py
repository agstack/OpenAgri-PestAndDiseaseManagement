"""Database operations, one object per model (crud.parcel, crud.threat_model and so on)."""

from .crud_user import user
from .crud_unit import unit
from .crud_operator import operator
from .crud_data import data
from .crud_condition import condition
from .crud_rule import rule
from .crud_pest_model import pest_model
from .crud_parcel import parcel
from .crud_disease import disease
from .crud_crop import crop
from .crud_threat_model import threat_model

__all__ = [
    "user",
    "unit",
    "operator",
    "data",
    "condition",
    "rule",
    "pest_model",
    "parcel",
    "disease",
    "crop",
    "threat_model",
]
from .base import CATALOGUE_LIMIT  # noqa: E402,F401  the catalogues' row limit
