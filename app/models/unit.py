"""Units of measure for rule conditions."""

from typing import TYPE_CHECKING
from sqlalchemy import Column, Integer, String
from sqlalchemy.orm import relationship, Mapped

from db.base_class import Base

if TYPE_CHECKING:  # for the relationships' type hints only; SQLAlchemy resolves the names itself
    from models.condition import Condition


class Unit(Base):
    """A unit of measure: a weather variable's name and its symbol."""
    __tablename__ = "unit"
    id = Column(Integer, primary_key=True, unique=True, nullable=False)
    name = Column(String)
    symbol = Column(String)

    condition: Mapped["Condition"] = relationship(back_populates="unit")
