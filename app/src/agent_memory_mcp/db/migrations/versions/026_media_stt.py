"""domains.media_ingest + indexes for media transcription (issue #30, step 2).

media_ingest NULL means "default": transcribe audio in private chats and
groups, not in channels. The partial index serves the transcriber's
"what is still untranscribed" query; the file_id index serves the dedupe
lookup (a forwarded voice note is transcribed once).

Revision ID: 026
Revises: 025
Create Date: 2026-12-05
"""
from typing import Sequence, Union

from alembic import op

revision: str = "026"
down_revision: Union[str, None] = "025"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 025 stored "no attachment" as JSON 'null' (SQLAlchemy default for None);
    # make it SQL NULL so re-sync can fill it and NULL checks hold.
    op.execute("UPDATE messages SET media = NULL WHERE jsonb_typeof(media) = 'null';")
    op.execute("ALTER TABLE domains ADD COLUMN IF NOT EXISTS media_ingest BOOLEAN;")
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_messages_media_stt_pending "
        "ON messages (msg_date DESC) "
        "WHERE content_type IN ('voice','video_note','audio','video') "
        "AND media IS NOT NULL AND (media->>'stt') IS NULL;"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_messages_media_file_id "
        "ON messages ((media->>'file_id')) WHERE media IS NOT NULL;"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS ix_messages_media_file_id;")
    op.execute("DROP INDEX IF EXISTS ix_messages_media_stt_pending;")
    op.execute("ALTER TABLE domains DROP COLUMN IF EXISTS media_ingest;")
