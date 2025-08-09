import psycopg
from typing import Mapping, Iterable


def existing_columns(cur, table: str) -> set[str]:
    """
    Return the set of lowercase column names for a given table.
    """
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_name = %s;
        """,
        (table,),
    )
    return {row[0] for row in cur.fetchall()}


def ensure_schema(cur, table: str, feature_dict: Mapping[str, object]):
    """
    Idempotently add missing REAL columns to `table` for all keys in feature_dict.

    - Only adds columns that don't already exist.
    - Uses REAL to keep inserts fast; you can migrate types later if needed.
    """
    if not feature_dict:
        return

    cols = existing_columns(cur, table)
    to_add: Iterable[str] = (c for c in feature_dict.keys() if c not in cols)

    # Add missing columns one by one (simple & explicit)
    for col in to_add:
        # Sanitize identifier: minimal safe-guard for double quotes
        safe = col.replace('"', "")
        cur.execute(f'ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "{safe}" REAL;')
