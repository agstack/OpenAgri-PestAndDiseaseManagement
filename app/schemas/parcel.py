"""Schemas of the service's own parcels."""

from typing import List

from pydantic import BaseModel, ConfigDict


class ParcelBase(BaseModel):
    """A parcel's name."""
    name: str

class CreateParcel(ParcelBase):
    """A new parcel at a latitude and longitude."""
    latitude: float
    longitude: float

class ParcelWKT(ParcelBase):
    """A new parcel given as a WKT polygon; its centre is stored."""
    wkt_polygon: str

class ParcelDB(CreateParcel):
    """A stored parcel."""
    id: int

    model_config = ConfigDict(from_attributes=True)

class Parcels(BaseModel):
    """A list of parcels."""
    elements: List[ParcelDB]
