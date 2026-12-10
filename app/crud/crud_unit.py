"""Database operations on units of measure."""

from sqlalchemy.orm import Session

from crud.base import CRUDBase
from models import Unit
from schemas import UnitCreate, UnitUpdate


class CrudUnit(CRUDBase[Unit, UnitCreate, UnitUpdate]):

    """Units of measure for rule conditions."""
    def get_all(self, db: Session):
        """Every unit."""
        return db.query(Unit).all()

    def get_by_name(self, db: Session, name: str):
        """The unit with this name, or None."""
        return db.query(Unit).filter(Unit.name == name).first()

    def get_by_symbol(self, db: Session, symbol: str):
        """The first unit with this symbol, or None."""
        return db.query(Unit).filter(Unit.symbol == symbol).first()


unit = CrudUnit(Unit)
