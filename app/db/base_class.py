"""The base class of the database models."""

from typing import Any

from sqlalchemy import inspect
from sqlalchemy.ext.declarative import declared_attr
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Base of every model; a model's table is named after its class unless it sets __tablename__."""
    id: Any
    __name__: str

    @declared_attr
    def __tablename__(cls) -> str:
        """Generate __tablename__ automatically"""
        return cls.__name__.lower()

    def _asdict(self):
        """Convert extract record to dict."""
        return {c.key: getattr(self, c.key)
                for c in inspect(self).mapper.column_attrs}
