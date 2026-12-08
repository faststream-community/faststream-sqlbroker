from alembic import op
from sqlalchemy import (
    JSON,
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Integer,
    LargeBinary,
    MetaData,
    String,
    Table,
)
from sqlalchemy.dialects import mysql, postgresql

message_table_name = "message"
message_archive_table_name = "message_archive"

metadata = MetaData(naming_convention={"ix": "ix_%(table_name)s_%(column_0_name)s"})
message_id = BigInteger().with_variant(Integer, "sqlite")
headers_type = JSON().with_variant(postgresql.JSONB(), "postgresql")
timestamp_type = DateTime().with_variant(mysql.DATETIME(fsp=6), "mysql")
# MySQL commonly compares text case-insensitively. State labels must match exactly.
state_type = String(9).with_variant(
    mysql.VARCHAR(9, collation="utf8mb4_0900_bin"), "mysql"
)
valid_state = "state IN ('PUBLISHED', 'FETCHED', 'ACKED', 'REJECTED', 'NACKED')"

message = Table(
    message_table_name,
    metadata,
    Column("id", message_id, primary_key=True),
    Column("queue", String(255), nullable=False, index=True),
    Column("headers", headers_type, nullable=True),
    Column("payload", LargeBinary, nullable=False),
    Column("state", state_type, nullable=False, index=True),
    Column("attempts_count", BigInteger, nullable=False),
    Column("deliveries_count", BigInteger, nullable=False),
    Column("created_at", timestamp_type, nullable=False),
    Column("first_attempt_at", timestamp_type),
    Column("next_attempt_at", timestamp_type, nullable=False, index=True),
    Column("last_attempt_at", timestamp_type),
    Column("acquired_at", timestamp_type),
    CheckConstraint(valid_state),
    sqlite_autoincrement=True,
)


message_archive = Table(
    message_archive_table_name,
    metadata,
    Column("id", message_id, primary_key=True),
    Column("queue", String(255), nullable=False, index=True),
    Column("headers", headers_type, nullable=True),
    Column("payload", LargeBinary, nullable=False),
    Column("state", state_type, nullable=False, index=True),
    Column("attempts_count", BigInteger, nullable=False),
    Column("deliveries_count", BigInteger, nullable=False),
    Column("created_at", timestamp_type, nullable=False),
    Column("first_attempt_at", timestamp_type),
    Column("last_attempt_at", timestamp_type),
    Column("archived_at", timestamp_type, nullable=False),
    CheckConstraint(valid_state),
)


def upgrade() -> None:
    metadata.create_all(op.get_bind(), checkfirst=False)


def downgrade() -> None:
    metadata.drop_all(op.get_bind(), checkfirst=False)
