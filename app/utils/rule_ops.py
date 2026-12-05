"""Comparisons for risk-model rule conditions, without eval().

The rule engine used to build Python source text from a condition ("x['atmospheric_temperature'] > 20.0",
or "<hourly weather value> > 20.0") and run it with eval(). The hourly path put weather values received from
outside straight into that text, so a malformed or tampered response could run code in the service. Here the
operator symbol is looked up in a fixed table instead; an unknown symbol raises KeyError instead of being run.

Imports only operator and pandas, so both risk_index and wdutils can use it without an import cycle.
"""
from __future__ import annotations

import operator
from typing import Any, Iterable

import pandas as pd

# The level given when no rule applies: lower case, like the levels rules are stored with ("low",
# "moderate", "high"), so a level filter and API clients see one spelling.
NO_RULE_LEVEL = "low"

OPERATORS = {
    ">": operator.gt,
    ">=": operator.ge,
    "<": operator.lt,
    "<=": operator.le,
    "==": operator.eq,
    "!=": operator.ne,
}


def condition_true(value: Any, symbol: str, threshold: Any) -> bool:
    """``value <symbol> threshold`` for one reading. Unknown symbol: KeyError."""
    return bool(OPERATORS[symbol](value, threshold))


def rule_mask(df: pd.DataFrame, conditions: Iterable[Any]) -> pd.Series:
    """Per row, whether every condition holds: ``df[unit] <op> value`` joined with AND.

    The same result as the old ``eval("lambda x: (x['unit'] op value) & ...")``. Callers skip rules without
    conditions (such a rule can't say when it applies); given none, every row is True. Unknown symbol: KeyError.
    """
    mask = pd.Series(True, index=df.index)
    for cond in conditions:
        mask &= OPERATORS[cond.operator.symbol](df[cond.unit.name], float(cond.value))
    return mask
