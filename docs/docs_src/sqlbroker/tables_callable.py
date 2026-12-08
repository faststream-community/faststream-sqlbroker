from alembic import op

from faststream_sqlbroker.migrations import competing_consumers_v1

metadata = competing_consumers_v1(
    message_table_name="message",
    message_archive_table_name="message_archive",
)


def upgrade() -> None:
    metadata.create_all(op.get_bind(), checkfirst=False)


def downgrade() -> None:
    metadata.drop_all(op.get_bind(), checkfirst=False)
