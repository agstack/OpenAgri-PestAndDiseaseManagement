"""use Agrobit's iAgro PDM 3.0 for the Agrobit risk models: 53 move to version 3.0, 18 are new, the stink bug goes

Agrobit srl published version 3.0 of its iAgro Pest & Disease Fuzzy Risk Model (December 2026), now in app/iagro_pdm/
unchanged and calculated by its own engine (utils/iagro_pdm.py). The 53 Agrobit 2.0 models it also has point to it from
now on: their definition becomes {"engine": {...}} (the 2.0 definition is kept under "replaced_definition", for
undoing), with version 3.0, Agrobit's citation and licence, and validation "literature" (every value of 3.0 has a
source; not field-validated). The 18 entries new in 3.0 are added (with the crops Kiwi and Pomegranate). Agrobit
removed the brown marmorated stink bug of hazelnut (no reliable weather-only model), so it is removed here too. Only
models with author "Agrobit srl" are changed; VLF's potato and sugar beet models and models added by users stay as they
are. The entries are written out below, so the migration gives the same result when later versions replace the files.

Revision ID: d4e5f6a7b8c9
Revises: c3d4e5f6a7b8
Create Date: 2026-12-14 16:00:00.000000

"""
import json
import uuid
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "d4e5f6a7b8c9"
down_revision: Union[str, None] = "c3d4e5f6a7b8"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_NAMESPACE = uuid.UUID("ab8e2243-6d95-5903-a748-56706d079807")  # as in models.provenance (kept here unchanged)
VERSION = "3.0"
CITATION = ("iAgro Pest & Disease Fuzzy Risk Model, version 3.0 (December 2026), Agrobit srl (SmartCherry, OpenAgri "
            "Open Call SIP10); every value and its source in the package's BIBLIOGRAPHY.md (app/iagro_pdm/). "
            "https://agrobit.ag/en/")
NOTE = ("Not field-validated: Agrobit states that it rests on published literature, monitoring data from one Italian "
        "region and regional forecasting models, and needs an agronomic expert review and at least one season of "
        "field checks (December 2026).")
# Removed in 3.0 (Agrobit: no reliable weather-only model).
_REMOVED = [("Hazelnut", "Halyomorpha halys")]

# The entries of iAgro PDM 3.0 (crop and pest key as in its rule table, and its common name).
_IAGRO_3_0 = {
    'Almond': [
        ('Capnodis tenebrionis', 'Flat-headed rootborer'),
        ('Monosteira unicostata', 'Almond false tiger'),
        ('Myzus persicae', 'Green peach aphid'),
        ('Monilia spp', 'Brown rot'),
        ('Taphrina deformans', 'Peach leaf curl'),
    ],
    'Apple': [
        ('Cydia pomonella', 'Codling moth'),
        ('Venturia inaequalis', 'Apple scab'),
    ],
    'Apricot': [
        ('Anarsia lineatella', 'Peach twig borer'),
        ('Drosophila suzukii', 'Spotted wing drosophila'),
        ('Monilia spp', 'Brown rot'),
    ],
    'Avocado': [
        ('Colletotrichum gloeosporioides', 'Anthracnose'),
        ('Oligonychus perseae', 'Persea mite'),
        ('Pseudacysta perseae', 'Avocado lace bug'),
    ],
    'Banana': [
        ('Pseudocercospora fijiensis', 'Black sagatoka'),
    ],
    'Cherry': [
        ('Drosophila suzukii', 'Spotted wing drosophila'),
        ('Monilia spp', 'Brown rot'),
        ('Rhagoletis cerasi', 'Cherry fruit fly'),
    ],
    'Citrus': [
        ('Aphis spiraecola', 'Green citrus aphid'),
        ('Ceratitis capitata', 'Mediterranean fruit fly'),
        ('Eutetranychus orientalis', 'Oriental mite'),
        ('Panonychus citri', 'Citrus red mite'),
    ],
    'Cocoa': [
        ('Moniliophthora roreri', 'Frosty pod rot'),
        ('Phytophthora palmivora and P. megakarya', 'Black pod disease'),
    ],
    'Coffee': [
        ('Colletotrichum kahawae', 'Coffee berry disease'),
        ('Hemileia vastatrix', 'Coffee leaf rust'),
    ],
    'Guava': [
        ('Bactrocera dorsalis and B. zonata', 'Guava fruit fly'),
        ('Colletotrichum gloeosporioides', 'Anthracnose'),
    ],
    'Hazelnut': [
        ('Monilia spp', 'Brown rot'),
    ],
    'Kiwi': [
        ('Pseudomonas syringae pv. actinidiae', 'Bacterial canker'),
        ('Botrytis cinerea', 'Grey mold'),
        ('Sclerotinia sclerotiorum', 'Sclerotinia rot'),
        ('Pseudaulacaspis pentagona', 'White peach scale'),
        ('Epiphyas postvittana', 'Light brown apple moth'),
    ],
    'Mango': [
        ('Bactrocera dorsalis and B. zonata', 'Guava fruit fly'),
        ('Colletotrichum gloeosporioides', 'Anthracnose'),
        ('Oidium mangiferae', 'Mango powdery mildew'),
    ],
    'Olive': [
        ('Bactrocera oleae', 'Olive fly'),
        ('Colletotrichum gloeosporioides', 'Anthracnose'),
        ('Prays oleae', 'Olive moth'),
        ('Pseudocercospora cladosporioides', 'Cercospora leaf spot'),
        ('Pseudomonas savastanoi', 'Olive knot'),
        ('Venturia oleaginea', 'Olive leaf spot'),
    ],
    'Papaya': [
        ('Colletotrichum gloeosporioides', 'Anthracnose'),
    ],
    'Peach': [
        ('Ceratitis capitata', 'Mediterranean fruit fly'),
        ('Drosophila suzukii', 'Spotted wing drosophila'),
        ('Monilia spp', 'Brown rot'),
        ('Myzus persicae', 'Green peach aphid'),
        ('Taphrina deformans', 'Peach leaf curl'),
        ('Taphrina deformans (fruits)', 'Peach leaf curl (fruits)'),
    ],
    'Pear': [
        ('Cydia pomonella', 'Codling moth'),
        ('Erwinia amylovora', 'Fire blight'),
    ],
    'Pistachio': [
        ('Agonoscena pistaciae', 'Pistachio psylla'),
        ('Alternaria alternata', 'Alternaria late blight'),
    ],
    'Plum': [
        ('Anarsia lineatella', 'Peach twig borer'),
        ('Grapholita molesta', 'Oriental fruit moth'),
        ('Monilia spp', 'Brown rot'),
    ],
    'Pomegranate': [
        ('Alternaria alternata', 'Heart rot and black spot'),
        ('Coniella granati', 'Crown and fruit rot'),
        ('Botrytis cinerea', 'Grey mold'),
        ('Colletotrichum gloeosporioides', 'Anthracnose'),
        ('Xanthomonas axonopodis pv. punicae', 'Bacterial blight'),
        ('Aphis punicae', 'Pomegranate aphid'),
        ('Ceratitis capitata', 'Mediterranean fruit fly'),
        ('Cryptoblabes gnidiella', 'Honeydew moth'),
        ('Bactrocera dorsalis and B. zonata', 'Fruit flies'),
    ],
    'Vineyard': [
        ('Botrytis cinerea', 'Grey mold'),
        ('Cryptoblabes gnidiella', 'Honeydew moth'),
        ('Guignardia bidwelli', 'Black rot'),
        ('Phomopsis viticola', 'Phomopsis cane and leaf spot'),
        ('Plasmopora viticola', 'Downy mildew'),
        ('Uncinula necator', 'Powdery mildew'),
    ],
}


def _stable_uuid(crop: str, key: str) -> uuid.UUID:
    return uuid.uuid5(_NAMESPACE, f"threat_model:{crop.strip()}:{key.strip()}")


def _engine(crop: str, key: str) -> dict:
    return {"name": "iagro-pdm", "version": VERSION, "crop": crop, "pest_key": key}


def upgrade() -> None:
    conn = op.get_bind()
    crop_ids = {name: cid for cid, name in conn.execute(sa.text("SELECT id, name FROM crop")).fetchall()}
    rows = conn.execute(sa.text(
        "SELECT t.id, c.name, t.scientific_name, t.author, t.definition, t.common_name FROM threat_model t "
        "JOIN crop c ON c.id = t.crop_id"
    )).fetchall()
    existing = {(crop, sci): (tid, author, definition, old_common)
                for tid, crop, sci, author, definition, old_common in rows}
    used_uuids = {u for (u,) in conn.execute(sa.text("SELECT model_uuid FROM threat_model")).fetchall()}

    for crop, entries in _IAGRO_3_0.items():
        for key, common in entries:
            found = existing.get((crop, key))
            if found:
                tid, author, definition, old_common = found
                if author != "Agrobit srl":
                    continue  # a model someone else made, with the same names: left as it is
                new_definition = {"engine": _engine(crop, key), "replaced_definition": definition,
                                  "replaced_common_name": old_common}
                conn.execute(sa.text(
                    "UPDATE threat_model SET definition = CAST(:definition AS jsonb), common_name = :common, "
                    "version = :version, citation = :citation, license = 'Apache-2.0', "
                    "validation_status = 'literature', validation_note = :note WHERE id = :id"
                ), {"definition": json.dumps(new_definition), "common": common[:50], "version": VERSION,
                    "citation": CITATION, "note": NOTE, "id": tid})
                continue
            if crop not in crop_ids:
                crop_ids[crop] = uuid.uuid4()
                conn.execute(sa.text("INSERT INTO crop (id, name, description) VALUES (:id, :name, NULL)"),
                             {"id": crop_ids[crop], "name": crop})
            uid = _stable_uuid(crop, key)
            if uid in used_uuids:
                uid = uuid.uuid4()
            used_uuids.add(uid)
            conn.execute(sa.text(
                "INSERT INTO threat_model (id, scientific_name, common_name, label, note, definition, crop_id, "
                "model_uuid, version, author, citation, license, validation_status, validation_note) VALUES "
                "(:id, :sci, :common, NULL, NULL, CAST(:definition AS jsonb), :crop_id, :uid, :version, 'Agrobit srl', "
                ":citation, 'Apache-2.0', 'literature', :note)"
            ), {"id": uuid.uuid4(), "sci": key[:50], "common": common[:50],
                "definition": json.dumps({"engine": _engine(crop, key)}), "crop_id": crop_ids[crop], "uid": uid,
                "version": VERSION, "citation": CITATION, "note": NOTE})

    for crop, key in _REMOVED:
        found = existing.get((crop, key))
        if found and found[1] == "Agrobit srl":
            conn.execute(sa.text("DELETE FROM threat_model WHERE id = :id"), {"id": found[0]})


# The 2.0 source the earlier migration (c3d4e5f6a7b8) gave these models, put back when undoing.
_SOURCE_2_0 = {
    "version": "2.0",
    "citation": ("iAgro Pest & Disease Fuzzy Risk Model, version 2.0, Agrobit srl (SmartCherry, OpenAgri Open Call "
                 "SIP10), as adapted for this service by VLF in May 2026. https://agrobit.ag/en/"),
    "note": ("Not field-validated (Agrobit, December 2026). The sources of the values in this 2.0 adaptation aren't "
             "recorded here; Agrobit's version 3.0 gives a source for every value."),
}


def downgrade() -> None:
    """Puts the 2.0 models back: their kept definitions and source, the stink bug from data/, without the 3.0 additions."""
    conn = op.get_bind()
    rows = conn.execute(sa.text(
        "SELECT id, definition, common_name FROM threat_model WHERE author = 'Agrobit srl' AND definition ? 'engine'"
    )).fetchall()
    for tid, definition, common in rows:
        previous = definition.get("replaced_definition")
        if previous is None:
            conn.execute(sa.text("DELETE FROM threat_model WHERE id = :id"), {"id": tid})
            continue
        conn.execute(sa.text(
            "UPDATE threat_model SET definition = CAST(:definition AS jsonb), common_name = :common, "
            "version = :version, citation = :citation, license = NULL, validation_status = 'unknown', "
            "validation_note = :note WHERE id = :id"
        ), {"definition": json.dumps(previous), "common": definition.get("replaced_common_name") or common,
            "version": _SOURCE_2_0["version"],
            "citation": _SOURCE_2_0["citation"], "note": _SOURCE_2_0["note"], "id": tid})
    conn.execute(sa.text(
        "DELETE FROM crop c WHERE c.name IN ('Kiwi', 'Pomegranate') "
        "AND NOT EXISTS (SELECT 1 FROM threat_model t WHERE t.crop_id = c.id)"
    ))
    # The stink bug as the seed migration (a1b2c3d4e5f6) builds it from data/.
    import importlib.util
    from pathlib import Path
    seed_path = next(Path(__file__).parent.glob("*_add_crop_threat_model.py"))
    spec = importlib.util.spec_from_file_location("seed_migration", seed_path)
    seed = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(seed)
    crop_rows, tm_rows = seed._build_seed_data()
    crop_name = {c["id"]: c["name"] for c in crop_rows}
    hazelnut = conn.execute(sa.text("SELECT id FROM crop WHERE name = 'Hazelnut'")).scalar()
    for tm in tm_rows:
        if (crop_name[tm["crop_id"]], tm["scientific_name"]) in _REMOVED and hazelnut is not None:
            conn.execute(sa.text(
                "INSERT INTO threat_model (id, scientific_name, common_name, label, note, definition, crop_id, "
                "model_uuid, version, author, citation, validation_status, validation_note) VALUES "
                "(:id, :sci, :common, :label, NULL, CAST(:definition AS jsonb), :crop_id, :uid, :version, 'Agrobit srl', "
                ":citation, 'unknown', :note) ON CONFLICT (model_uuid) DO NOTHING"
            ), {"id": uuid.uuid4(), "sci": tm["scientific_name"], "common": tm["common_name"], "label": tm["label"],
                "definition": tm["definition"], "crop_id": hazelnut,
                "uid": uuid.uuid5(_NAMESPACE, f"threat_model:Hazelnut:{tm['scientific_name']}"),
                "version": _SOURCE_2_0["version"], "citation": _SOURCE_2_0["citation"], "note": _SOURCE_2_0["note"]})
