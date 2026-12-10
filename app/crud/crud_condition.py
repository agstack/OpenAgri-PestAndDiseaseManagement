"""Database operations on rule conditions."""

from sqlalchemy.orm import Session
from crud.base import CRUDBase
from models import Condition
from schemas import CreateCondition


class CrudCondition(CRUDBase[Condition, CreateCondition, dict]):

    """Conditions of the risk-index rules."""
    def get_all(self, db: Session):
        """Every condition."""
        return db.query(Condition).all()


condition = CrudCondition(Condition)
