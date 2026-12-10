"""The service's own parcels."""

from typing import TYPE_CHECKING, List

from sqlalchemy import Column, Integer, Float, String
from sqlalchemy.orm import Mapped, relationship

from db.base_class import Base

if TYPE_CHECKING:  # for the relationships' type hints only; SQLAlchemy resolves the names itself
    from models.data import Data


class Parcel(Base):
    """A parcel: a name and a location; its weather data is deleted with it."""
    __tablename__ = "parcel"
    id = Column(Integer, primary_key=True, unique=True, nullable=False)
    name = Column(String, nullable=False)
    latitude = Column(Float, nullable=False)
    longitude = Column(Float, nullable=False)

    data: Mapped[List["Data"]] = relationship(back_populates="parcel", cascade="all, delete-orphan")
