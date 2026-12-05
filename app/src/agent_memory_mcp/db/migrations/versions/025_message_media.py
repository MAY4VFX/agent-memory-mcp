"""messages.media — metadata of a message's attachment (issue #30, step 1).

Voice notes, round videos and files without a caption were stored with no
trace of what they were: raw_json is only kept for messages with text and is
cut before ProcessedMessage. `media` holds kind, Telegram file id (stable
across forwards, the dedupe key for later transcription), mime type, size,
duration, file name and frame size for every message that has an attachment.

Revision ID: 025
Revises: 024
Create Date: 2026-12-05
"""
from typing import Sequence, Union

from alembic import op

revision: str = "025"
down_revision: Union[str, None] = "024"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("ALTER TABLE messages ADD COLUMN IF NOT EXISTS media JSONB;")


def downgrade() -> None:
    op.execute("ALTER TABLE messages DROP COLUMN IF EXISTS media;")
