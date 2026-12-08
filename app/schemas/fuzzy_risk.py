"""Requests of the fuzzy risk endpoints."""

from __future__ import annotations

import datetime
import uuid
from typing import List, Optional

from pydantic import BaseModel


class FuzzyRiskCalculateRequest(BaseModel):
    """One of the service's parcels, a period, and the risk models (all when left out), scored from the
    weather stored for the parcel.
    """
    parcel_id:         int
    from_date:         datetime.date
    to_date:           datetime.date
    threat_model_ids:  Optional[List[uuid.UUID]] = None  # None = all


class FuzzyRiskForecastRequest(BaseModel):
    """One of the service's parcels, the risk models (all when left out) and how many days ahead (7 by default)."""
    parcel_id:         int
    threat_model_ids:  Optional[List[uuid.UUID]] = None
    days_ahead:        Optional[int] = 7


class FuzzyRiskFetchRequest(BaseModel):
    """One of the service's parcels, a period and the risk models; the weather is fetched from Open-Meteo and stored."""
    parcel_id:         int
    from_date:         datetime.date
    to_date:           datetime.date
    threat_model_ids:  Optional[List[uuid.UUID]] = None


class FuzzyRiskForecastFcRequest(BaseModel):
    """A Farm Calendar parcel, the risk models (all when left out) and how many days ahead (7 by default)."""
    parcel_id:         str               # UUID string from Farm Calendar
    threat_model_ids:  Optional[List[uuid.UUID]] = None
    days_ahead:        Optional[int] = 7
