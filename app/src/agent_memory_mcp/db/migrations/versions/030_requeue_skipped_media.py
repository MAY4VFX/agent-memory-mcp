"""Put skipped and undecodable media back into the transcription queue.

The 50 MB / 20 min caps skipped exactly the valuable files — call
recordings (up to 161 min / 801 MB), shot reviews, montages — and videos
Visper could not decode were marked as errors. Audio is now extracted with
ffmpeg and long audio goes to Visper as an async task, so both are retried.

Revision ID: 030
Revises: 029
Create Date: 2026-12-05
"""
from typing import Sequence, Union

from alembic import op

revision: str = "030"
down_revision: Union[str, None] = "029"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute(
        "UPDATE messages SET media = media - 'stt' - 'stt_reason' - 'stt_at' "
        "WHERE media->>'stt' = 'skipped' "
        "   OR (media->>'stt' = 'error' AND media->>'stt_reason' LIKE 'Visper could not process%');"
    )


def downgrade() -> None:
    pass
