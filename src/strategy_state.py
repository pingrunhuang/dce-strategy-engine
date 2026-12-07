import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Iterator, Optional


SCHEMA_VERSION = "4"


class StrategyStateStore:
    """Durable, per-strategy state backed by one local SQLite file."""

    def __init__(self, path: str, strategy_name: str):
        self.path = path
        self.strategy_name = strategy_name

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(
            self.path,
            timeout=5.0,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 5000")
        connection.execute("PRAGMA synchronous = FULL")
        try:
            yield connection
        finally:
            connection.close()

    def initialize_schema(self) -> None:
        with self.connect() as connection:
            metadata_exists = connection.execute(
                """
                SELECT 1
                FROM sqlite_master
                WHERE type = 'table' AND name = 'engine_metadata'
                """
            ).fetchone()
            if metadata_exists:
                existing_version = connection.execute(
                    "SELECT value FROM engine_metadata WHERE key = 'schema_version'"
                ).fetchone()
                if existing_version and existing_version["value"] != SCHEMA_VERSION:
                    raise RuntimeError(
                        f"unsupported strategy state schema version "
                        f"{existing_version['value']}; expected {SCHEMA_VERSION}. "
                        f"Recreate {self.path} before starting the strategy"
                    )
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS engine_metadata (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS gateway_trade_cursors (
                    gateway_name TEXT PRIMARY KEY,
                    cursor INTEGER NOT NULL CHECK(cursor >= 0),
                    updated_at TEXT NOT NULL
                );

                """
            )
            connection.execute(
                "INSERT OR REPLACE INTO engine_metadata(key, value) VALUES(?, ?)",
                ("schema_version", SCHEMA_VERSION),
            )
            connection.execute(
                "INSERT OR IGNORE INTO engine_metadata(key, value) VALUES(?, ?)",
                ("strategy_name", self.strategy_name),
            )

    @staticmethod
    def utc_now() -> str:
        return datetime.now(timezone.utc).isoformat(timespec="microseconds")

    @staticmethod
    def load_trade_cursor(
        connection: sqlite3.Connection,
        gateway_name: str,
    ) -> Optional[int]:
        row = connection.execute(
            "SELECT cursor FROM gateway_trade_cursors WHERE gateway_name = ?",
            (gateway_name.upper(),),
        ).fetchone()
        return None if row is None else int(row["cursor"])

    @classmethod
    def store_trade_cursor(
        cls,
        connection: sqlite3.Connection,
        gateway_name: str,
        cursor: int,
    ) -> None:
        connection.execute(
            """
            INSERT INTO gateway_trade_cursors(gateway_name, cursor, updated_at)
            VALUES(?, ?, ?)
            ON CONFLICT(gateway_name) DO UPDATE SET
                cursor = excluded.cursor,
                updated_at = excluded.updated_at
            """,
            (gateway_name.upper(), int(cursor), cls.utc_now()),
        )

    def get_trade_cursor(self, gateway_name: str) -> Optional[int]:
        with self.connect() as connection:
            return self.load_trade_cursor(connection, gateway_name)

    def set_trade_cursor(self, gateway_name: str, cursor: int) -> None:
        with self.connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                self.store_trade_cursor(connection, gateway_name, cursor)
                connection.commit()
            except Exception:
                connection.rollback()
                raise
