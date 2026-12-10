"""Database operations on the service's own user accounts."""

from typing import Optional

from sqlalchemy.orm import Session

from core.security import verify_password, get_password_hash
from crud.base import CRUDBase
from models import User
from schemas import UserCreate, UserUpdate


class CrudUser(CRUDBase[User, UserCreate, UserUpdate]):

    """User accounts (used without GateKeeper)."""
    def get_by_email(self, db: Session, email: str) -> Optional[User]:
        """The user with this e-mail address, or None."""
        return db.query(User).filter(User.email == email).first()

    def authenticate(self, db: Session, email: str, password: str) -> Optional[User]:
        """The user when the e-mail address and password match, else None."""
        user_db = self.get_by_email(db, email=email)
        if not user_db:
            return None
        if not verify_password(password, user_db.password):
            return None
        return user_db

    def create(self, db: Session, obj_in: UserCreate) -> Optional[User]:
        """Saves a new user with the password hashed; None when the database refuses it."""
        obj_in.password = get_password_hash(obj_in.password)
        return super().create(db=db, obj_in=obj_in)


user = CrudUser(User)
