"""domains.pipeline_cursor / pipeline_done_at — resumable pipeline backfill.

A big first sync (255k messages) ran the whole pipeline as one in-memory
pass with no checkpoint. Every process restart threw the progress away and
started over, and recovery pushed the source's next sync an hour out — new
messages stopped arriving. Now the pipeline runs in chunks by
telegram_msg_id; pipeline_cursor is the last processed id (NULL = no
backfill in progress), pipeline_done_at marks a finished backfill so a chat
that legitimately yields 0 entities is not re-run on every restart.

Revision ID: 028
Revises: 027
Create Date: 2026-12-05
"""
from typing import Sequence, Union

from alembic import op

revision: str = "028"
down_revision: Union[str, None] = "027"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("ALTER TABLE domains ADD COLUMN IF NOT EXISTS pipeline_cursor BIGINT;")
    op.execute("ALTER TABLE domains ADD COLUMN IF NOT EXISTS pipeline_done_at TIMESTAMPTZ;")
    # media_stt used to mark audio of owners without a Telegram session as a
    # permanent error; it now pauses and retries — put those back in the queue.
    op.execute(
        "UPDATE messages SET media = media - 'stt' - 'stt_reason' - 'stt_at' "
        "WHERE media->>'stt_reason' = 'no telegram session';"
    )


def downgrade() -> None:
    op.execute("ALTER TABLE domains DROP COLUMN IF EXISTS pipeline_done_at;")
    op.execute("ALTER TABLE domains DROP COLUMN IF EXISTS pipeline_cursor;")
