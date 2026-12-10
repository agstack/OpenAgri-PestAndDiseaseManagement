"""Comparison operators of rule conditions."""

from typing import TYPE_CHECKING
from sqlalchemy import Column, Integer, String
from sqlalchemy.orm import Mapped, relationship

from db.base_class import Base

if TYPE_CHECKING:  # for the relationships' type hints only; SQLAlchemy resolves the names itself
    from models.condition import Condition


class Operator(Base):
    """A comparison operator, such as > or <=."""
    __tablename__ = "operator"
    id = Column(Integer, primary_key=True, unique=True, nullable=False)
    symbol = Column(String)

    condition: Mapped["Condition"] = relationship(back_populates="operator")
