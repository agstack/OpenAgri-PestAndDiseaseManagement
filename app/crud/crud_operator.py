"""Database operations on comparison operators."""

from sqlalchemy.orm import Session
from crud.base import CRUDBase

from models import Operator
from schemas import CreateOperator, UpdateOperator


class CrudOperator(CRUDBase[Operator, CreateOperator, UpdateOperator]):

    """The comparison operators rule conditions can use."""
    def get_all(self, db: Session):
        """Every operator."""
        return db.query(Operator).all()

    def get_by_symbol(self, db: Session, symbol: str):
        """The operator with this symbol (such as >=), or None."""
        return db.query(Operator).filter(Operator.symbol == symbol).first()


operator = CrudOperator(Operator)
