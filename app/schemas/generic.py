"""Schemas used by many endpoints."""

from pydantic import BaseModel


class Message(BaseModel):
    """An answer that is just a message."""
    message: str
