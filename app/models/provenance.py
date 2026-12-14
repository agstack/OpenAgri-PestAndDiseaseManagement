"""Where a risk model comes from and how far it has been checked: the same columns on every kind of model.

Every model (fuzzy risk model, degree-day pest, rule-based model) says who made it, where its values come from, its
version and licence, and its validation status, and has a model_uuid that names the model on every installation (the
id column is random per database). Risk results name the model_uuid and version that produced them.
"""

import datetime
import uuid
from typing import Optional

from sqlalchemy import DateTime, String
from sqlalchemy.orm import Mapped, mapped_column

# Validation statuses, from least to most evidence; the API accepts only these.
VALIDATION_STATUSES = ("unknown", "literature", "expert_reviewed", "field_validated")
# The two that need a note saying who reviewed the model or where and when it was checked, and a platform admin.
VERIFIED_STATUSES = ("expert_reviewed", "field_validated")

# model_uuid of the models shipped with this service is uuid5(MODEL_NAMESPACE, "<kind>:<what names it>"), so a shipped
# model has the same model_uuid wherever it is installed. Other models get a random one, unless they bring their own.
MODEL_NAMESPACE = uuid.UUID("ab8e2243-6d95-5903-a748-56706d079807")  # uuid5(NAMESPACE_URL, ".../models")


def stable_model_uuid(kind: str, *parts: str) -> uuid.UUID:
    """The model_uuid of a shipped model, e.g. stable_model_uuid("threat_model", "Olive", "Bactrocera oleae")."""
    return uuid.uuid5(MODEL_NAMESPACE, ":".join([kind, *(p.strip() for p in parts)]))


class ModelProvenance:
    """Columns that say where a model comes from; mixed into ThreatModel, Disease and PestModel."""

    model_uuid: Mapped[uuid.UUID] = mapped_column(unique=True, default=uuid.uuid4)
    version: Mapped[Optional[str]] = mapped_column(String(30), nullable=True)
    author: Mapped[Optional[str]] = mapped_column(String(200), nullable=True)
    citation: Mapped[Optional[str]] = mapped_column(String(500), nullable=True)
    license: Mapped[Optional[str]] = mapped_column(String(50), nullable=True)
    validation_status: Mapped[str] = mapped_column(String(20), default="unknown", server_default="unknown")
    validation_note: Mapped[Optional[str]] = mapped_column(String(500), nullable=True)
    # Who last set the validation status or note, and when (from the signed-in account; never sent in a request).
    validation_set_by: Mapped[Optional[str]] = mapped_column(String(150), nullable=True)
    validation_set_at: Mapped[Optional[datetime.datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
