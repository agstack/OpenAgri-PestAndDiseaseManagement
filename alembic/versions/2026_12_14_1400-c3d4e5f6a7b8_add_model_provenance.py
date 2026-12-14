"""add model provenance: model_uuid, version, author, citation, license and validation of every model

Every model (threat_model, disease, pest) says who made it, where its values come from, its version and licence, and
how far it has been checked; model_uuid names it on every installation. Existing rows get a model_uuid derived from
what names them (the same on every installation for the models shipped with the service), and the 58 fuzzy risk
models shipped by the seed migration (a1b2c3d4e5f6) get their source: Agrobit's 2.0 rules as adapted by VLF, and
VLF's own potato and sugar beet models. Other rows keep an empty author and citation and the status "unknown".

The list of shipped models is written out below rather than read from data/, which will change with later versions.

Revision ID: c3d4e5f6a7b8
Revises: b7c8d9e0f1a2
Create Date: 2026-12-14 14:00:00.000000

"""
import uuid
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "c3d4e5f6a7b8"
down_revision: Union[str, None] = "b7c8d9e0f1a2"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLES = ("threat_model", "disease", "pest")
_STATUSES = ("unknown", "literature", "expert_reviewed", "field_validated")

# The same namespace and naming as models.provenance.stable_model_uuid (kept here so the migration never changes).
_NAMESPACE = uuid.UUID("ab8e2243-6d95-5903-a748-56706d079807")


def _stable_uuid(kind: str, *parts: str) -> uuid.UUID:
    return uuid.uuid5(_NAMESPACE, ":".join([kind, *(p.strip() for p in parts)]))


# The fuzzy risk models the seed migration ships (crop as in data/db_crops_PDM.xlsx, scientific name as stored).
_AGROBIT_V2 = {
    "Almond": ["Capnodis tenebrionis", "Monosteira unicostata", "Myzus persicae"],
    "Apple": ["Cydia pomonella", "Venturia inaequalis"],
    "Apricot": ["Anarsia lineatella", "Drosophila suzukii", "Monilia spp"],
    "Avocado": ["Colletotrichum gloeosporioides", "Oligonychus perseae", "Pseudacysta perseae"],
    "Banana": ["Pseudocercospora fijiensis"],
    "Cherry": ["Drosophila suzukii", "Monilia spp", "Rhagoletis cerasi"],
    "Citrus": ["Aphis spiraecola", "Ceratitis capitata", "Eutetranychus orientalis", "Panonychus citri"],
    "Cocoa": ["Moniliophthora roreri", "Phytophthora palmivora and P. megakarya"],
    "Coffee": ["Colletotrichum kahawae", "Hemileia vastatrix"],
    "Guava": ["Bactrocera dorsalis and B. zonata", "Colletotrichum gloeosporioides"],
    "Hazelnut": ["Halyomorpha halys", "Monilia spp"],
    "Mango": ["Bactrocera dorsalis and B. zonata", "Colletotrichum gloeosporioides", "Oidium mangiferae"],
    "Olive": ["Bactrocera oleae", "Colletotrichum gloeosporioides", "Prays oleae", "Pseudocercospora cladosporioides",
              "Pseudomonas savastanoi", "Venturia oleaginea"],
    "Papaya": ["Colletotrichum gloeosporioides"],
    "Peach": ["Ceratitis capitata", "Drosophila suzukii", "Monilia spp", "Myzus persicae", "Taphrina deformans"],
    "Pear": ["Cydia pomonella", "Erwinia amylovora"],
    "Pistachio": ["Agonoscena pistaciae", "Alternaria alternata"],
    "Plum": ["Anarsia lineatella", "Grapholita molesta", "Monilia spp"],
    "Vineyard": ["Botrytis cinerea", "Guignardia bidwelli", "Phomopsis viticola", "Plasmopora viticola",
                 "Uncinula necator"],
}
_VLF = {
    "Potato": ["Phytophthora infestans", "Leptinotarsa decemlineata"],
    "Sugar Beets": ["Cercospora beticola", "Erysiphe betae"],
}

_AGROBIT_SOURCE = {
    "author": "Agrobit srl",
    "version": "2.0",
    "citation": ("iAgro Pest & Disease Fuzzy Risk Model, version 2.0, Agrobit srl (SmartCherry, OpenAgri Open Call "
                 "SIP10), as adapted for this service by VLF in May 2026. https://agrobit.ag/en/"),
    "validation_status": "unknown",
    "validation_note": ("Not field-validated (Agrobit, December 2026). The sources of the values in this 2.0 "
                        "adaptation aren't recorded here; Agrobit's version 3.0 gives a source for every value."),
}
_VLF_SOURCE = {
    "author": "VLF (OpenAgri project)",
    "version": None,
    "citation": ("Added to the OpenAgri Pest and Disease service by VLF on 28 September 2026 "
                 "(agstack/OpenAgri-PestAndDiseaseManagement, commit 2ecb98c); the sources of its values "
                 "aren't recorded."),
    "validation_status": "unknown",
    "validation_note": "Not field-validated.",
}


def _add_columns(table: str) -> None:
    op.add_column(table, sa.Column("model_uuid", postgresql.UUID(as_uuid=True), nullable=True))
    op.add_column(table, sa.Column("version", sa.String(30), nullable=True))
    op.add_column(table, sa.Column("author", sa.String(200), nullable=True))
    op.add_column(table, sa.Column("citation", sa.String(500), nullable=True))
    op.add_column(table, sa.Column("license", sa.String(50), nullable=True))
    op.add_column(table, sa.Column("validation_status", sa.String(20), nullable=False, server_default="unknown"))
    op.add_column(table, sa.Column("validation_note", sa.String(500), nullable=True))


def _assign_uuids(conn, rows, kind: str) -> list[tuple]:
    """(row id, model_uuid) for each row: the stable one from its names, or a random one if two rows share them."""
    used, out = set(), []
    for row_id, *names in rows:
        uid = _stable_uuid(kind, *(n or "" for n in names))
        if uid in used:
            uid = uuid.uuid4()
        used.add(uid)
        out.append((row_id, uid))
    return out


def upgrade() -> None:
    for table in _TABLES:
        _add_columns(table)

    conn = op.get_bind()

    # Fuzzy risk models: model_uuid from crop and scientific name; the shipped ones also get their source.
    rows = conn.execute(sa.text(
        "SELECT t.id, c.name, t.scientific_name FROM threat_model t JOIN crop c ON c.id = t.crop_id ORDER BY t.id"
    )).fetchall()
    names = {r[0]: (r[1], r[2]) for r in rows}
    shipped = {(c, s): _AGROBIT_SOURCE for c, ss in _AGROBIT_V2.items() for s in ss}
    shipped.update({(c, s): _VLF_SOURCE for c, ss in _VLF.items() for s in ss})
    for row_id, uid in _assign_uuids(conn, rows, "threat_model"):
        source = shipped.get(names[row_id], {})
        conn.execute(
            sa.text("UPDATE threat_model SET model_uuid = :uid, version = :version, author = :author, "
                    "citation = :citation, validation_status = :status, validation_note = :note WHERE id = :id"),
            {"uid": uid, "id": row_id, "version": source.get("version"), "author": source.get("author"),
             "citation": source.get("citation"), "status": source.get("validation_status", "unknown"),
             "note": source.get("validation_note")},
        )

    # Degree-day pests and rule-based models: only a model_uuid; who made them isn't known here.
    for table, kind, cols in (("disease", "disease", "eppo_code, name"), ("pest", "pest", "name")):
        rows = conn.execute(sa.text(f"SELECT id, {cols} FROM {table} ORDER BY id")).fetchall()
        for row_id, uid in _assign_uuids(conn, rows, kind):
            conn.execute(sa.text(f"UPDATE {table} SET model_uuid = :uid WHERE id = :id"), {"uid": uid, "id": row_id})

    for table in _TABLES:
        op.alter_column(table, "model_uuid", nullable=False)
        op.create_unique_constraint(f"uq_{table}_model_uuid", table, ["model_uuid"])
        op.create_check_constraint(
            f"ck_{table}_validation_status", table,
            "validation_status IN (" + ", ".join(f"'{s}'" for s in _STATUSES) + ")",
        )


def downgrade() -> None:
    for table in _TABLES:
        op.drop_constraint(f"ck_{table}_validation_status", table, type_="check")
        op.drop_constraint(f"uq_{table}_model_uuid", table, type_="unique")
        for column in ("validation_note", "validation_status", "license", "citation", "author", "version",
                       "model_uuid"):
            op.drop_column(table, column)
