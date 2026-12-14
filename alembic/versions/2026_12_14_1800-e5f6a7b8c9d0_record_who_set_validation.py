"""record who set a model's validation status, and when

Every model gets validation_set_by and validation_set_at, filled in by the service from the signed-in account whenever
the status or its note is set or changed. "Reviewed by an expert" and "checked in the field" need a platform admin and
a note (api/deps.py, validation_change). The status already set, "literature" on Agrobit's iAgro PDM 3.0 models (from
Agrobit's statement, migration d4e5f6a7b8c9), is recorded as set by Agrobit srl with version 3.0.

Revision ID: e5f6a7b8c9d0
Revises: d4e5f6a7b8c9
Create Date: 2026-12-14 18:00:00.000000

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "e5f6a7b8c9d0"
down_revision: Union[str, None] = "d4e5f6a7b8c9"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLES = ("threat_model", "disease", "pest")


def upgrade() -> None:
    for table in _TABLES:
        op.add_column(table, sa.Column("validation_set_by", sa.String(150), nullable=True))
        op.add_column(table, sa.Column("validation_set_at", sa.DateTime(timezone=True), nullable=True))
    op.execute(
        "UPDATE threat_model SET validation_set_by = 'Agrobit srl, with version 3.0', validation_set_at = now() "
        "WHERE author = 'Agrobit srl' AND validation_status = 'literature' AND definition ? 'engine'"
    )


def downgrade() -> None:
    for table in _TABLES:
        op.drop_column(table, "validation_set_at")
        op.drop_column(table, "validation_set_by")
