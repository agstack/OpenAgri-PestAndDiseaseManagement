"""Database operations on the rules of the rule-based risk index."""

from sqlalchemy.orm import Session

from crud.base import CRUDBase
from models import Rule
from schemas import CreateRule, UpdateRule


class CrudRule(CRUDBase[Rule, CreateRule, UpdateRule]):

    """Rules and their conditions."""
    def get_all(self, db: Session):
        """Every rule."""
        return db.query(Rule).all()


rule = CrudRule(Rule)
