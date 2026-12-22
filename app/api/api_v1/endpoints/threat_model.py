"""Risk models (threat models) of the fuzzy risk engine: create, change, delete, and import from the Excel
rule table and from pest.json.
"""

import json
import logging
import math
import re
import uuid
from collections import defaultdict
from functools import partial
from typing import Annotated, List, Optional
from uuid import UUID

import pandas as pd
from fastapi import APIRouter, Depends, HTTPException, UploadFile, File
from pydantic import ValidationError
from sqlalchemy.exc import DataError, IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

import crud
from api import deps
from models.crop import Crop
from models.threat_model import ThreatModel
from utils import iagro_pdm
from schemas.threat_model import (
    ThreatModelCreate, ThreatModelUpdate, ThreatModelDB, ThreatModelDefinition,
    BioParams, FuzzyRule, RiskLevel,
)

router = APIRouter()
logger = logging.getLogger(__name__)

# "medium" scores the same as "moderate" in the risk engine (utils/fuzzy_risk.py), so an
# Excel row saying "Medium" is imported as moderate instead of being refused.
_RISK_LEVEL_SYNONYMS = {"medium": RiskLevel.moderate.value}

# The import file's columns, in order (as in data/db_crops_PDM.xlsx).
EXCEL_COLUMNS = (
    "Crop", "Pest / Pathogen", "Humidity (%)", "Temperature (°C)",
    "Min. Rainfall (mm)", "Risk Level", "Basis",
)
_FIELDS = ("crop", "pest", "humidity", "temp", "rainfall", "risk", "type")
_COLUMN_OF = dict(zip(_FIELDS, EXCEL_COLUMNS))
_COLUMN_OF_RULE_FIELD = {
    "hum_lo": _COLUMN_OF["humidity"], "hum_hi": _COLUMN_OF["humidity"],
    "temp_lo": _COLUMN_OF["temp"], "temp_hi": _COLUMN_OF["temp"],
    "rain_min": _COLUMN_OF["rainfall"], "risk_level": _COLUMN_OF["risk"],
    "type": _COLUMN_OF["type"],
}
_MAX_CROP_NAME = Crop.__table__.c.name.type.length                    # 100
_MAX_PEST_NAME = ThreatModel.__table__.c.scientific_name.type.length  # 50
_MAX_ERRORS_SHOWN = 100


# ─── helpers shared with import logic ────────────────────────────────────────

def _cell_text(raw) -> str:
    """The cell as trimmed text; an empty cell (NaN to pandas) is ""."""
    if raw is None or (isinstance(raw, float) and math.isnan(raw)):
        return ""
    return str(raw).strip()


def _unreadable(raw, example: str) -> ValueError:
    return ValueError(f"Can't read '{_cell_text(raw)}'. Use for example {example}.")


def _number(text: str, raw, example: str) -> float:
    """`text` (a part of the cell `raw`) as a finite number, else ValueError naming the cell."""
    try:
        value = float(text)
    except ValueError:
        raise _unreadable(raw, example) from None
    if not math.isfinite(value):
        raise _unreadable(raw, example)
    return value


_HUMIDITY_EXAMPLE = "50-80%, >80%, <60%, 75% or whatever"
_TEMP_EXAMPLE = "15<=T<25, T>35, <15, 20 or whatever"


def _parse_humidity(raw) -> tuple[float, float]:
    """'50-80%', '>80%', '<=60 %', '75', blank or 'whatever' (any humidity). Raises ValueError."""
    h = _cell_text(raw).replace("%", "").replace(" ", "")
    if not h or h.lower() == "whatever":
        return (0.0, 100.0)
    num = partial(_number, raw=raw, example=_HUMIDITY_EXAMPLE)
    if h.startswith(">="):
        return (num(h[2:]), 100.0)
    if h.startswith(">"):
        return (num(h[1:]), 100.0)
    if h.startswith("<="):
        return (0.0, num(h[2:]))
    if h.startswith("<"):
        return (0.0, num(h[1:]))
    if "-" in h:
        parts = h.split("-")
        if len(parts) != 2:
            raise _unreadable(raw, _HUMIDITY_EXAMPLE)
        return (num(parts[0]), num(parts[1]))
    return (num(h), num(h))


def _parse_temp(raw) -> tuple[float, float]:
    """'15<=T<25', 'T>35', '<15', '20', blank or 'whatever' (any temperature). Raises ValueError."""
    raw_clean = _cell_text(raw).replace(" ", "")
    if not raw_clean or raw_clean.lower() == "whatever":
        return (-999.0, 999.0)
    num = partial(_number, raw=raw, example=_TEMP_EXAMPLE)
    t = raw_clean.upper()
    m = re.match(r"^([-\d.]+)\s*[<>]=?\s*T\s*[<>]=?\s*([-\d.]+)$", t, re.IGNORECASE)
    if m:
        return (num(m.group(1)), num(m.group(2)))
    t2 = t.replace("T", "").strip()
    if t2.startswith(">="):
        return (num(t2[2:]), 999.0)
    if t2.startswith(">"):
        return (num(t2[1:]), 999.0)
    if t2.startswith("<="):
        return (-999.0, num(t2[2:]))
    if t2.startswith("<"):
        return (-999.0, num(t2[1:]))
    return (num(t2), num(t2))


def _parse_rainfall(raw: str) -> float:
    r = str(raw).strip().lower()
    if not r or r in ("whatever", "nan"):
        return 0.0
    r = r.replace("mm", "").replace("<", "").replace(">", "").replace("=", "").strip()
    try:
        return max(0.0, float(r))
    except ValueError:
        return 0.0


def _parse_risk(raw) -> str:
    text = _cell_text(raw).lower()
    if not text:
        raise ValueError("Empty. Use low, moderate (or medium), high or critical.")
    text = _RISK_LEVEL_SYNONYMS.get(text, text)
    if text not in {level.value for level in RiskLevel}:
        raise ValueError(f"'{_cell_text(raw)}' isn't a risk level. Use low, moderate (or medium), high or critical.")
    return text


# ─── CRUD endpoints ───────────────────────────────────────────────────────────

def _save_failed(error: SQLAlchemyError, what: str = "saved") -> HTTPException:
    """The HTTP error for a failed save; the crud layer has already rolled back, so nothing was changed."""
    logger.error("A risk model couldn't be %s: %s", what, error)
    if isinstance(error, (DataError, IntegrityError)):
        return HTTPException(
            status_code=422,
            detail=f"The database refused one of the values; nothing was {what}.",
        )
    return HTTPException(
        status_code=500,
        detail=f"A database error occurred; nothing was {what}. Please try again.",
    )


@router.get("/", response_model=List[ThreatModelDB], dependencies=[Depends(deps.get_jwt)])
def list_threat_models(
    db: deps.DbSession,
    crop_id: Optional[UUID] = None,
):
    """All risk models (the whole catalogue, as the calculation reads it), or those of one crop."""
    if crop_id:
        return crud.threat_model.get_by_crop(db=db, crop_id=crop_id)
    return crud.threat_model.get_multi(db=db, limit=crud.CATALOGUE_LIMIT)


@router.post("/", response_model=ThreatModelDB, dependencies=[Depends(deps.get_jwt)])
def create_threat_model(
    tm_in: ThreatModelCreate,
    db: deps.DbSession,
    token: deps.AccessToken,
):
    """Adds a risk model to an existing crop (404 when the crop doesn't exist).

    Reviewed by an expert or checked in the field: only a platform admin, with a note (see deps.validation_change).
    """
    crop = crud.crop.get(db=db, id=tm_in.crop_id)
    if not crop:
        raise HTTPException(status_code=404, detail="Crop not found")
    extra = deps.validation_change(token, tm_in.validation_status, tm_in.validation_note)
    try:
        return crud.threat_model.create(db=db, obj_in=tm_in, extra=extra)
    except SQLAlchemyError as e:
        raise _save_failed(e) from e


@router.patch("/{tm_id}/", response_model=ThreatModelDB, dependencies=[Depends(deps.get_jwt)])
def update_threat_model(
    tm_id: UUID,
    tm_in: ThreatModelUpdate,
    db: deps.DbSession,
    token: deps.AccessToken,
):
    """Changes the fields sent; a definition sent replaces the stored one.

    Names, crop and definition can be left out but not set to null. Moving the model to another crop needs that crop to
    exist (404).
    """
    obj = crud.threat_model.get(db=db, id=tm_id)
    if not obj:
        raise HTTPException(status_code=404, detail="ThreatModel not found")
    packaged = iagro_pdm.engine_of(obj.definition)
    locked = {"scientific_name", "crop_id", "definition"} & tm_in.model_fields_set
    if packaged and locked:
        raise HTTPException(
            status_code=409,
            detail=f"This risk model is Agrobit srl's iAgro PDM {packaged.get('version', '')}: its rules, names and "
                   f"crop come from their package and change only with a new version of it. Its source, validation, "
                   f"common name, label and note can be changed here (not: {', '.join(sorted(locked))}).",
        )
    if tm_in.crop_id is not None and tm_in.crop_id != obj.crop_id and not crud.crop.get(db=db, id=tm_in.crop_id):
        raise HTTPException(status_code=404, detail="Crop not found")
    extra = deps.validation_change(token, tm_in.validation_status, tm_in.validation_note, stored=obj,
                                   fields_set=tm_in.model_fields_set)
    try:
        return crud.threat_model.update(db=db, db_obj=obj, obj_in={**tm_in.model_dump(exclude_unset=True), **extra})
    except SQLAlchemyError as e:
        raise _save_failed(e) from e


@router.delete("/{tm_id}/", response_model=ThreatModelDB, dependencies=[Depends(deps.require_platform_admin)])
def delete_threat_model(
    tm_id: UUID,
    db: deps.DbSession,
):
    """Deletes a risk model; 404 when there is no such model."""
    obj = crud.threat_model.get(db=db, id=tm_id)
    if not obj:
        raise HTTPException(status_code=404, detail="ThreatModel not found")
    try:
        return crud.threat_model.remove(db=db, id=tm_id)
    except SQLAlchemyError as e:
        raise _save_failed(e, "deleted") from e


# ─── bulk import from Excel ───────────────────────────────────────────────────

def _import_refused(message: str, errors: Optional[list] = None) -> HTTPException:
    """422 for a file that can't be imported; `errors` lists {row, column, message} per problem."""
    return HTTPException(status_code=422, detail={"message": message, "errors": errors or []})


def _add_problem(row_errors: list, row_number: int, field: Optional[str], message: str) -> None:
    row_errors.append({
        "row": row_number,
        "column": _COLUMN_OF.get(field) or _COLUMN_OF_RULE_FIELD.get(field),
        "message": message,
    })


def _checked_crop_name(row, problem) -> str:
    crop_name = _cell_text(row["crop"])
    if not crop_name:
        problem("crop", "Empty. Give the crop's name, e.g. Apple.")
    elif len(crop_name) > _MAX_CROP_NAME:
        problem("crop", f"Use at most {_MAX_CROP_NAME} characters (now {len(crop_name)}).")
    return crop_name


def _checked_pest_key(row, problem) -> str:
    pest_key = _cell_text(row["pest"]).split(",")[0].strip()
    if not pest_key:
        problem("pest", "Empty. Give the pest's scientific name, e.g. 'Venturia inaequalis, Apple scab'.")
    return pest_key


def _read_humidity(row, rule: dict, problem) -> None:
    try:
        rule["hum_lo"], rule["hum_hi"] = _parse_humidity(row["humidity"])
        if not (0 <= rule["hum_lo"] <= 100 and 0 <= rule["hum_hi"] <= 100):
            problem("humidity", f"'{_cell_text(row['humidity'])}': humidity must be between 0 and 100%.")
        elif rule["hum_lo"] > rule["hum_hi"]:
            problem("humidity", f"'{_cell_text(row['humidity'])}': the range must go from low to high.")
    except ValueError as e:
        problem("humidity", str(e))


def _read_temperature(row, rule: dict, problem) -> None:
    try:
        rule["temp_lo"], rule["temp_hi"] = _parse_temp(row["temp"])
        if rule["temp_lo"] > rule["temp_hi"]:
            problem("temp", f"'{_cell_text(row['temp'])}': the range must go from low to high.")
    except ValueError as e:
        problem("temp", str(e))


def _rule_from_row(row, problem) -> dict:
    """The fuzzy rule a row describes; each problem found is passed to `problem`."""
    rule: dict = {}
    _read_humidity(row, rule, problem)
    _read_temperature(row, rule, problem)
    rule["rain_min"] = _parse_rainfall(str(row["rainfall"]))
    try:
        rule["risk_level"] = _parse_risk(row["risk"])
    except ValueError as e:
        problem("risk", str(e))
    rule["type"] = _cell_text(row["type"]) or None
    return rule


def _check_rule(rule: dict, problem) -> None:
    """Passes the rule's values through FuzzyRule's own checks."""
    try:
        FuzzyRule(**rule)
    except ValidationError as e:
        for err in e.errors():
            field = err["loc"][0] if err["loc"] else None
            problem(field, err["msg"].removeprefix("Value error, "))


def _rules_from_rows(df: pd.DataFrame) -> tuple[dict, list]:
    """Reads every row.

    Returns ({(crop, pest): [rule, ...]}, errors); each error is {"row": Excel row number, "column": column name or
    None, "message": text}.
    """
    cp_rules: dict[tuple, list] = defaultdict(list)
    errors: list[dict] = []

    for index, row in df.iterrows():
        row_errors: list[dict] = []
        problem = partial(_add_problem, row_errors, int(index) + 2)  # row 1 holds the headers

        crop_name = _checked_crop_name(row, problem)
        pest_key = _checked_pest_key(row, problem)
        rule = _rule_from_row(row, problem)
        if not row_errors:
            _check_rule(rule, problem)

        if row_errors:
            errors.extend(row_errors)
        else:
            cp_rules[(crop_name, pest_key)].append(rule)

    return cp_rules, errors


def _read_workbook(file: UploadFile) -> pd.DataFrame:
    """The workbook's rows with the columns named as _FIELDS, empty rows left out; 422 for a file that isn't a
    workbook of EXCEL_COLUMNS or has no rows."""
    try:
        df = pd.read_excel(file.file)
    except Exception as e:  # pandas and openpyxl raise many kinds of error for a file that isn't a workbook
        raise _import_refused(f"The file can't be read as an Excel (.xlsx) workbook: {e}") from e

    # Columns with no header and no values are stray formatting, not data.
    df = df.loc[:, [not (str(c).startswith("Unnamed:") and df[c].isna().all()) for c in df.columns]]
    if len(df.columns) != len(EXCEL_COLUMNS):
        raise _import_refused(
            f"The file needs {len(EXCEL_COLUMNS)} columns ({', '.join(EXCEL_COLUMNS)}); "
            f"this one has {len(df.columns)}."
        )

    df.columns = list(_FIELDS)
    # Empty rows are skipped; a row with only some cells filled in is checked like any other.
    df = df.loc[[any(_cell_text(v) for v in r) for r in df.itertuples(index=False)]]
    if df.empty:
        raise _import_refused("The file has no rows to import.")
    return df


def _refuse_if_problems(errors: list) -> None:
    """422 listing the problems (the first _MAX_ERRORS_SHOWN of them), if there are any."""
    if errors:
        problems = f"{len(errors)} problem{'s' if len(errors) != 1 else ''}"
        shown = "" if len(errors) <= _MAX_ERRORS_SHOWN else f" The first {_MAX_ERRORS_SHOWN} are listed."
        raise _import_refused(
            f"Nothing was imported: the file has {problems}. Fix them and import it again.{shown}",
            errors[:_MAX_ERRORS_SHOWN],
        )


def _add_threat_models(db: Session, cp_rules: dict, provenance: Optional[dict] = None,
                       extra: Optional[dict] = None) -> tuple[int, int]:
    """Adds a crop for every new crop name and a threat model for every new (crop, pest), all in the session;
    returns (crops added, threat models added). Nothing is committed here."""
    created_crops = 0
    created_tms   = 0
    crops_by_name = {c.name: c for c in db.query(Crop).all()}
    existing_models = {(crop_id, name) for crop_id, name in
                       db.query(ThreatModel.crop_id, ThreatModel.scientific_name).all()}

    for (crop_name, pest_key), rules in cp_rules.items():
        # find or create crop
        crop_obj = crops_by_name.get(crop_name)
        if not crop_obj:
            crop_obj = Crop(id=uuid.uuid4(), name=crop_name)
            db.add(crop_obj)
            crops_by_name[crop_name] = crop_obj
            created_crops += 1

        # skip if threat model already exists
        name = pest_key[:_MAX_PEST_NAME]
        if (crop_obj.id, name) in existing_models:
            continue

        definition = ThreatModelDefinition(
            bio_params=BioParams(), fuzzy_rules=[FuzzyRule(**r) for r in rules]
        )
        # Every model of the file has the same source; each gets its own model_uuid.
        tm_in = ThreatModelCreate(
            scientific_name=name,
            common_name=name,
            definition=definition,
            crop_id=crop_obj.id,
            **(provenance or {}),
        )
        db.add(ThreatModel(
            **tm_in.model_dump(exclude={"definition"}),
            **(extra or {}),
            definition=definition.model_dump(mode="json"),
        ))
        existing_models.add((crop_obj.id, name))
        created_tms += 1
    return created_crops, created_tms


@router.post("/import-excel/", response_model=dict, dependencies=[Depends(deps.require_platform_admin)])
def import_from_excel(
    file: Annotated[UploadFile, File()],
    provenance: Annotated[dict, Depends(deps.provenance_form)],
    db: deps.DbSession,
    token: deps.AccessToken,
):
    """Bulk import fuzzy rules from db_crops_PDM.xlsx format.

    Creates Crop records (if not present) and ThreatModel records grouped by
    (crop, pest). Existing crops are matched by name; existing threat models
    matched by (scientific_name, crop_id) are skipped.

    Who made the models and where their values come from are form fields sent with the file (author and citation
    required; version, license, validation_status, validation_note optional); every model created gets them.

    All or nothing: every row is checked first. If any row has a problem the answer is
    422 with {"message", "errors": [{"row", "column", "message"}]} and nothing is saved;
    otherwise everything is saved in one transaction.
    """
    df = _read_workbook(file)
    cp_rules, errors = _rules_from_rows(df)
    _refuse_if_problems(errors)

    try:
        extra = deps.validation_change(token, provenance.get("validation_status"), provenance.get("validation_note"))
        created_crops, created_tms = _add_threat_models(db, cp_rules, provenance, extra)
        db.commit()
    except SQLAlchemyError as e:
        db.rollback()
        logger.exception("The risk model import couldn't be saved: %s", e)
        raise HTTPException(
            status_code=500,
            detail="A database error occurred while importing; nothing was imported. Please try again.",
        ) from e

    return {"created_crops": created_crops, "created_threat_models": created_tms}


# ─── merge bio params from pest.json ─────────────────────────────────────────

def _read_pest_json(file: UploadFile) -> dict:
    """The uploaded pest.json (// comments allowed) as {crop: {pest: parameters}}; 422 when it isn't one."""
    try:
        raw = file.file.read().decode("utf-8")
        cleaned = re.sub(r"//[^\n]*", "", raw)
        data = json.loads(cleaned)
    except ValueError as e:  # not UTF-8, or not JSON
        raise HTTPException(status_code=422, detail=f"Cannot parse JSON: {e}") from e
    if not isinstance(data, dict):
        raise HTTPException(
            status_code=422,
            detail="The file must hold one JSON object: crop names, each with its pests and their parameters "
                   "(as in data/pest.json).",
        )
    return data


def _pests_in(data: dict):
    """(pest key, parameters) of every pest in the file, crop by crop; entries that aren't objects are skipped."""
    for pests in data.values():
        if not isinstance(pests, dict):
            continue
        for pest_key, params in pests.items():
            if isinstance(params, dict):
                yield pest_key, params


def _bio_params(params: dict) -> dict:
    """The biological parameters a pest.json entry gives, in the names of BioParams; missing ones left out."""
    bio = {
        "t_base":          params.get("t_base"),
        "t_lethal_min":    params.get("t_lethal_min"),
        "t_lethal_max":    params.get("t_lethal_max"),
        "t_optimal_min":   params.get("t_optimal_min"),
        "t_optimal_max":   params.get("t_optimal_max"),
        "min_streak":      params.get("min_streak"),
        "pheno_lo":        (params.get("phenology_window_gdd") or [None, None])[0],
        "pheno_hi":        (params.get("phenology_window_gdd") or [None, None])[1],
        "pheno_frac_lo":   (params.get("pheno_fraction") or [None, None])[0],
        "pheno_frac_hi":   (params.get("pheno_fraction") or [None, None])[1],
        "pheno_frac_ref_gdd5": params.get("pheno_fraction_ref_gdd5"),
        "min_wetness_hours_critical": params.get("min_wetness_hours_critical"),
        "min_wetness_hours_high":     params.get("min_wetness_hours_high"),
    }
    return {k: v for k, v in bio.items() if v is not None}


def _merge_bio_params(db: Session, match: ThreatModel, bio: dict, label: str) -> None:
    """Adds the parameters to the threat model's bio_params, and gives it the label when it has none."""
    new_def = dict(match.definition)
    new_def["bio_params"] = {**(new_def.get("bio_params") or {}), **bio}
    if label and not match.label:
        crud.threat_model.update(
            db=db, db_obj=match,
            obj_in={"definition": new_def, "label": label[:50], "common_name": label[:50]},
        )
    else:
        crud.threat_model.update(db=db, db_obj=match, obj_in={"definition": new_def})


@router.post("/import-json/", response_model=dict, dependencies=[Depends(deps.require_platform_admin)])
def import_from_json(
    file: Annotated[UploadFile, File()],
    db: deps.DbSession,
):
    """Merge bio_params from pest.json format into existing ThreatModel records.

    Matches on ThreatModel.label (= pest.json pest_key) or scientific_name.
    Only updates the bio_params portion of the definition; fuzzy_rules unchanged.
    Supports JSONC (// line comments).
    """
    data = _read_pest_json(file)
    updated = 0
    all_tms = crud.threat_model.get_multi(db=db, limit=crud.CATALOGUE_LIMIT)

    for pest_key, params in _pests_in(data):
        bio = _bio_params(params)
        label = params.get("label", "")

        # Match by label or scientific_name
        # Models of Agrobit's iAgro PDM package take their parameters from the package, not from such a file.
        match = next(
            (tm for tm in all_tms
             if (tm.label == pest_key or tm.scientific_name == pest_key) and not iagro_pdm.engine_of(tm.definition)),
            None,
        )
        if not match:
            continue

        try:
            _merge_bio_params(db, match, bio, label)
        except SQLAlchemyError as e:
            logger.exception("Merging the parameters of %s couldn't be saved: %s", pest_key, e)
            raise HTTPException(
                status_code=500,
                detail=f"A database error occurred while merging; {updated} risk model"
                       f"{'s were' if updated != 1 else ' was'} updated before it. Please try again.",
            ) from e
        updated += 1

    return {"updated_threat_models": updated}
