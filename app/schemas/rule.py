"""Schemas of the rules of the rule-based risk index."""

import datetime
from typing import List, Optional, Literal

from pydantic import BaseModel, ConfigDict, UUID4


class Condition(BaseModel):
    """A condition as sent: a unit, an operator and a value."""
    model_config = ConfigDict(from_attributes=True)

    unit_id: int
    operator_id: int
    value: float


class CreateCondition(BaseModel):
    """A condition as saved, with its rule."""
    rule_id: int
    unit_id: int
    operator_id: int
    value: float


class CreateRule(BaseModel):
    """A rule as saved: name, risk level and pest model."""
    name: str
    description: Optional[str] = None
    probability_value: Literal["low", "moderate", "high"]
    pest_model_id: UUID4


class CreateRuleWithConditions(CreateRule):
    """A new rule with its conditions."""
    conditions: List[Condition] = []


class UpdateRule(BaseModel):
    """Changes to a rule."""
    name: Optional[str] = None
    description: Optional[str] = None

    from_time: Optional[datetime.time] = None
    to_time: Optional[datetime.time] = None

    conditions : Optional[List[Condition]] = []


class RuleDB(BaseModel):
    """A stored rule with its conditions."""
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    description: Optional[str]

    conditions: List[Condition]


class RulesDB(BaseModel):
    """A list of rules."""
    rules: List[RuleDB] = []


