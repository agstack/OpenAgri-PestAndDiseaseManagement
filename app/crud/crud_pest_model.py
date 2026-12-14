"""Database operations on the pest models of the rule-based risk index."""

from typing import Any, Optional

from sqlalchemy.orm import Session, joinedload
from crud.base import CRUDBase

from models import PestModel, Cultivation, Rule, Condition
from schemas import CreatePestModel, UpdatePestModel
from schemas.provenance import PROVENANCE_FIELDS


class CrudPestModel(CRUDBase[PestModel, CreatePestModel, UpdatePestModel]):

    """Pest models with their cultivations and rules."""
    def get_with_rules(self, db: Session, id: Any) -> Optional[PestModel]:
        """The pest model with this id, its rules and their conditions loaded, or None."""
        return db.query(PestModel).options(
            joinedload(PestModel.rules).joinedload(Rule.conditions).joinedload(Condition.unit),
            joinedload(PestModel.rules).joinedload(Rule.conditions).joinedload(Condition.operator),
        ).filter(PestModel.id == id).first()

    def create(self, db: Session, obj_in: CreatePestModel, extra: Optional[dict] = None) -> Optional[PestModel]:

        """Saves a pest model and its cultivations; None (and nothing left saved) when the database refuses either."""
        pest_model_db = PestModel(name=obj_in.name, description=obj_in.description,
                                  geo_areas_of_application=obj_in.geo_areas_of_application,
                                  **obj_in.model_dump(include=set(PROVENANCE_FIELDS)), **(extra or {}))

        # Attempt to create a pest model entity
        db.add(pest_model_db)
        if not self._commit(db, "save"):
            return None
        db.refresh(pest_model_db)

        # Assemble the cultivations from the list
        cultivations = [Cultivation(name=x, pest_model_id=pest_model_db.id) for x in obj_in.cultivations]

        # Attempt to create the cultivations and bind them to the previously created pest model entity
        db.add_all(cultivations)
        if not self._commit(db, "save the cultivations of"):
            # Remove the pest model saved above, so nothing is left half-saved.
            db.delete(pest_model_db)
            self._commit(db, "remove")
            return None

        for c in cultivations:
            db.refresh(c)

        db.refresh(pest_model_db)

        return pest_model_db


    def get_all(self, db: Session):
        """Every pest model."""
        return db.query(PestModel).all()


pest_model = CrudPestModel(PestModel)
