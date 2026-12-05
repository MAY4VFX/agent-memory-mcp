"""domains.media_backfilled_at (issue #30, step 2).

Messages stored before 025 have no `media` metadata, so the transcriber
can't see them. A one-time pass per source re-reads the last
media_stt_lookback_days from Telegram and fills `media` (the upsert only
fills gaps); this column marks sources that are done.

Revision ID: 027
Revises: 026
Create Date: 2026-12-05
"""
from typing import Sequence, Union

from alembic import op

revision: str = "027"
down_revision: Union[str, None] = "026"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("ALTER TABLE domains ADD COLUMN IF NOT EXISTS media_backfilled_at TIMESTAMPTZ;")


def downgrade() -> None:
    op.execute("ALTER TABLE domains DROP COLUMN IF EXISTS media_backfilled_at;")
