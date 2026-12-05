"""domains.pipeline_index_days — per-source index window override.

Default for big histories is settings.pipeline_index_days (30): vectors +
graph only for the last month, the rest stays for keyword search. A source
can ask for more (tammba's Houdini channel: 2 years) without changing the
rule for everyone. NULL = the global default.

Revision ID: 029
Revises: 028
Create Date: 2026-12-05
"""
from typing import Sequence, Union

from alembic import op

revision: str = "029"
down_revision: Union[str, None] = "028"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("ALTER TABLE domains ADD COLUMN IF NOT EXISTS pipeline_index_days INTEGER;")


def downgrade() -> None:
    op.execute("ALTER TABLE domains DROP COLUMN IF EXISTS pipeline_index_days;")
