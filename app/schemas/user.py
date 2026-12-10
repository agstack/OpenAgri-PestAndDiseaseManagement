"""Schemas of the service's own user accounts."""

from pydantic import BaseModel, ConfigDict


class UserCreate(BaseModel):
    """A new account: e-mail address and password."""
    email: str
    password: str


class UserUpdate(BaseModel):
    """A new password."""
    password: str


class UserMe(BaseModel):
    """The signed-in user's e-mail address."""
    email: str

    model_config = ConfigDict(from_attributes=True)
