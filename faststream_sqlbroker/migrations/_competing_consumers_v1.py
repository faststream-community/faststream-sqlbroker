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


def competing_consumers_v1(
    *,
    message_table_name: str = "message",
    message_archive_table_name: str | None = "message_archive",
) -> MetaData:
    """Return fresh V1 migration metadata with the schema fixed for each dialect."""
    metadata = MetaData(naming_convention={"ix": "ix_%(table_name)s_%(column_0_name)s"})
    message_id = BigInteger().with_variant(Integer, "sqlite")
    headers_type = JSON().with_variant(postgresql.JSONB(), "postgresql")
    timestamp_type = DateTime().with_variant(mysql.DATETIME(fsp=6), "mysql")
    # MySQL commonly compares text case-insensitively. State labels must match exactly.
    state_type = String(9).with_variant(
        mysql.VARCHAR(9, collation="utf8mb4_0900_bin"), "mysql"
    )
    valid_state = "state IN ('PUBLISHED', 'FETCHED', 'ACKED', 'REJECTED', 'NACKED')"

    Table(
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

    if message_archive_table_name is not None:
        Table(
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

    return metadata
