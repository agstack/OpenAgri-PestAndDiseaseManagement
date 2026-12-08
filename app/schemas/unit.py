"""Schemas of units of measure."""

from typing import List

from pydantic import BaseModel, ConfigDict


class UnitCreate(BaseModel):
    """A new unit."""
    model_config = ConfigDict(from_attributes=True)

    name: str
    symbol: str


class UnitUpdate(BaseModel):
    """A changed unit symbol."""
    symbol: str


class Unit(BaseModel):
    """A stored unit."""
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    symbol: str


class UnitDelete(BaseModel):
    """The unit to delete."""
    id: int


class Units(BaseModel):
    """A list of units."""
    model_config = ConfigDict(from_attributes=True)

    units: List[Unit]
