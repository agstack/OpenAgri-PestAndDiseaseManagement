"""Rules of the rule-based risk index: weather conditions that give a pest model a risk level."""

from collections import Counter

from fastapi import APIRouter, HTTPException, Depends

import crud
from api import deps
from schemas import Message, RulesDB, RuleDB, CreateRuleWithConditions, CreateCondition, CreateRule

router = APIRouter()


@router.post("/", response_model=RuleDB, dependencies=[Depends(deps.get_jwt)])
def create_rule(
        rule: CreateRuleWithConditions,
        db: deps.DbSession
):
    """
    Create a rule such as: temperature > 50 AND air_pressure < 20 AND humidity < 50 and assign it to a pest model
    """

    pest_model_db = crud.pest_model.get(db=db, id=rule.pest_model_id)

    if not pest_model_db:
        raise HTTPException(
            status_code=400,
            detail="Error, can't create rule for non-existent pest model"
        )

    if len(rule.conditions) == 0:
        raise HTTPException(
            status_code=400,
            detail="Can't create rule with no conditions."
        )

    # Every condition's operator and unit must exist, and a unit may have at most two conditions.
    conditions_per_unit = Counter()
    for cond in rule.conditions:
        if not crud.operator.get(db=db, id=cond.operator_id):
            raise HTTPException(
                status_code=400,
                detail="Operator with ID: {} does not exist.".format(cond.operator_id)
            )
        if not crud.unit.get(db=db, id=cond.unit_id):
            raise HTTPException(
                status_code=400,
                detail="Unit with ID: {} does not exist.".format(cond.unit_id)
            )
        conditions_per_unit[cond.unit_id] += 1

    if any(count > 2 for count in conditions_per_unit.values()):
        raise HTTPException(
            status_code=400,
            detail="Can't have more that two condition per unit."
        )

    cr = CreateRule(name=rule.name, description=rule.description, probability_value=rule.probability_value,
                    pest_model_id=rule.pest_model_id)
    rule_db = crud.rule.create(db=db, obj_in=cr)
    if not rule_db:
        raise deps.database_error("save the rule")

    for cond in rule.conditions:
        crud.condition.create(db=db, obj_in=CreateCondition(**cond.model_dump(), rule_id=rule_db.id))

    return rule_db



@router.get("/", response_model=RulesDB, dependencies=[Depends(deps.get_jwt)])
def get_all_rules(
        db: deps.DbSession
) -> RulesDB:
    """Returns all stored rules."""

    rules_db = crud.rule.get_all(db=db)

    return RulesDB(rules=rules_db)


@router.delete("/{rule_id}/", response_model=Message, dependencies=[Depends(deps.get_jwt)])
def delete_rule(
        rule_id: int,
        db: deps.DbSession
) -> Message:
    """
    Delete a rule
    """

    rule_db = crud.rule.get(db=db, id=rule_id)

    if not rule_db:
        raise HTTPException(
            status_code=400,
            detail="Can't delete rule that doesn't exist."
        )

    if not crud.rule.remove(db=db, id=rule_id):
        raise deps.database_error("delete the rule")

    return Message(message="Successfully removed rule!")
