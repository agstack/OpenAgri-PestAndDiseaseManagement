"""Database operations on pests and diseases and their growing-degree-day stages."""

import logging
from typing import List, Dict, Any, Optional

from fastapi.encoders import jsonable_encoder
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, joinedload

from crud.base import CRUDBase
from models import Disease, GDDInterval
from schemas import CreateDisease, GDDIntervalInput, UpdateDiseaseModel

logger = logging.getLogger(__name__)


class CrudDisease(CRUDBase[Disease, CreateDisease, dict]):

    """Pests and diseases with their GDD stages."""
    def get_all(self, db: Session):
        """Every pest with its GDD stages."""
        response = db.query(Disease).options(joinedload(Disease.gdd_points)).all()

        return response

    def get_with_gdd_points(self, db: Session, id: Any) -> Optional[Disease]:
        """The pest with this id and its GDD stages, or None."""
        return db.query(Disease).options(joinedload(Disease.gdd_points)).filter(Disease.id == id).first()

    def get_by_name(self, db: Session, name: str) -> Disease:
        """The pest with this name, or None."""
        response = db.query(Disease).filter(Disease.name == name).first()

        return response

    def create_with_gdd_points(self, db: Session, disease_schema: CreateDisease, gdd_points: List[GDDIntervalInput],
                               extra: Optional[dict] = None):
        """Saves the disease and its GDD points in one transaction: either all of it is saved or nothing.

        On a database error the session is rolled back and the SQLAlchemyError is raised again.
        """
        obj_in_data = jsonable_encoder(disease_schema)
        obj_in_data["model_uuid"] = disease_schema.model_uuid  # a UUID, not the text jsonable_encoder makes of it
        obj_in_data.update(extra or {})  # who set its validation, and when
        disease_db_obj = Disease(**obj_in_data)
        disease_db_obj.gdd_points = [GDDInterval(**jsonable_encoder(x)) for x in gdd_points]
        db.add(disease_db_obj)
        try:
            db.commit()
        except SQLAlchemyError:
            db.rollback()
            logger.exception("Couldn't save a pest and its GDD points.")
            raise

        db.refresh(disease_db_obj)

        return disease_db_obj

    def update_with_gdd_points_overwrite(
            self,
            db: Session,
            db_obj: Disease,
            obj_in: UpdateDiseaseModel | Dict[str, Any]
    ) -> Optional[Any]:
        """Changes the fields sent; GDD stages sent replace the stored ones.

        One commit: on a database error nothing changes and the SQLAlchemyError is raised again.
        """
        obj_data = jsonable_encoder(db_obj)
        if isinstance(obj_in, dict):
            update_data = obj_in
        else:
            update_data = obj_in.model_dump(exclude_unset=True)

        gdd_points = None
        interval_data = update_data.pop("gdd_points", None)
        if interval_data:
            gdd_points = [GDDInterval(**x) for x in interval_data]
            for gdd_point in gdd_points:
                gdd_point.disease_id = db_obj.id

            db.add_all(gdd_points)

        for field in obj_data:
            if field in update_data:
                setattr(db_obj, field, update_data[field])

        if gdd_points:
            setattr(db_obj, "gdd_points", gdd_points)

        db.add(db_obj)
        # One commit for the fields and the replaced GDD points; on failure nothing changes.
        try:
            db.commit()
        except SQLAlchemyError:
            db.rollback()
            logger.exception("Couldn't save a pest and its GDD points.")
            raise

        db.refresh(db_obj)

        return db_obj


disease = CrudDisease(Disease)
