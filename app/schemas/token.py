"""Schemas of access tokens."""

from pydantic import BaseModel


class Token(BaseModel):
    """The access and refresh tokens given at sign-in."""
    access_token: str
    refresh_token: str
    token_type: str

class RefreshToken(BaseModel):
    """A refresh token."""
    refresh_token: str
