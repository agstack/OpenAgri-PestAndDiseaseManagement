"""Schemas of comparison operators."""

from typing import List

from pydantic import BaseModel, ConfigDict


class CreateOperator(BaseModel):
    """A new operator."""
    symbol: str


class UpdateOperator(BaseModel):
    """A changed operator."""
    symbol: str


class OperatorDB(BaseModel):
    """A stored operator."""
    model_config = ConfigDict(from_attributes=True)

    id: int
    symbol: str


class Operators(BaseModel):
    """A list of operators."""
    operators: List[OperatorDB]
