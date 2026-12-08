"""Growing-degree-day stages of a pest."""

from typing import TYPE_CHECKING
from sqlalchemy import Integer, Column, String, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column, relationship

from db.base_class import Base

if TYPE_CHECKING:  # for the relationships' type hints only; SQLAlchemy resolves the names itself
    from models.disease import Disease


class GDDInterval(Base):
    """A stage of a pest's development: from `start` up to (not including) `end` accumulated degree days."""
    __tablename__ = "gddinterval"
    id = Column(Integer, primary_key=True, unique=True, nullable=False)

    start = Column(Integer, nullable=False)
    end = Column(Integer, nullable=False)
    descriptor = Column(String, nullable=False)

    disease_id: Mapped[int] = mapped_column(ForeignKey("disease.id"))
    disease: Mapped["Disease"] = relationship(back_populates="gdd_points")
