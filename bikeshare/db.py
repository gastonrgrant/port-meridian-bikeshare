"""Postgres connection and schema setup. No Kafka imports."""

from pathlib import Path

import psycopg

from bikeshare.config import database_url

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "db" / "schema.sql"


def connect():
    return psycopg.connect(database_url(), autocommit=True)


def ensure_schema(conn) -> None:
    statements = []
    buffer: list[str] = []
    for line in SCHEMA_PATH.read_text().splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        buffer.append(line)
        if stripped.endswith(";"):
            statements.append("\n".join(buffer))
            buffer = []
    if buffer:
        statements.append("\n".join(buffer))
    for statement in statements:
        conn.execute(statement)
