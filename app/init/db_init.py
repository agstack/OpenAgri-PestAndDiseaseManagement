"""Fills a new database with the standard units of measure and comparison operators."""

import logging

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from db.session import SessionLocal
from models import Operator, Unit

logger = logging.getLogger(__name__)


def init_units(db: Session):
    """Adds the standard units of measure to the session."""
    db.add(Unit(name="atmospheric_temperature", symbol="celsius"))
    db.add(Unit(name="atmospheric_temperature_daily_min", symbol="celsius"))
    db.add(Unit(name="atmospheric_temperature_daily_max", symbol="celsius"))
    db.add(Unit(name="atmospheric_temperature_daily_average", symbol="celsius"))
    db.add(Unit(name="atmospheric_relative_humidity", symbol="%"))
    db.add(Unit(name="atmospheric_pressure", symbol="mbar"))

    db.add(Unit(name="precipitation", symbol="mm"))

    db.add(Unit(name="average_wind_speed", symbol="km/h"))
    db.add(Unit(name="wind_direction", symbol="N/S/E/W"))
    db.add(Unit(name="wind_gust", symbol="km/h"))

    db.add(Unit(name="leaf_relative_humidity", symbol="%"))
    db.add(Unit(name="leaf_temperature", symbol="celsius"))
    db.add(Unit(name="leaf_wetness", symbol="h"))

    db.add(Unit(name="soil_temperature_10cm", symbol="celsius"))
    db.add(Unit(name="soil_temperature_20cm", symbol="celsius"))
    db.add(Unit(name="soil_temperature_30cm", symbol="celsius"))
    db.add(Unit(name="soil_temperature_40cm", symbol="celsius"))
    db.add(Unit(name="soil_temperature_50cm", symbol="celsius"))
    db.add(Unit(name="soil_temperature_60cm", symbol="celsius"))

    db.add(Unit(name="solar_irradiance_copernicus", symbol="W/m2"))


def init_operators(db: Session):
    """Adds the comparison operators to the session."""
    db.add(Operator(symbol=">"))
    db.add(Operator(symbol="<"))
    db.add(Operator(symbol=">="))
    db.add(Operator(symbol="<="))
    db.add(Operator(symbol="=="))
    db.add(Operator(symbol="!="))


def init_db():
    """Adds the standard units and operators when the database doesn't have them yet."""
    db = SessionLocal()
    try:
        try:
            need_init = not db.query(Unit).filter(Unit.name == "atmospheric_temperature").first()
        except SQLAlchemyError as e:
            # Tried anyway, as before: if the database is really unusable, adding the units fails below too.
            logger.warning("Couldn't check for the standard units, so they are added now: %s", e)
            db.rollback()
            need_init = True

        if not need_init:
            return

        init_units(db)
        init_operators(db)
        db.commit()
    finally:
        db.close()
