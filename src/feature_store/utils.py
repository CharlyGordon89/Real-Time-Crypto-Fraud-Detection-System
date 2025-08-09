from typing import Dict, Iterable, Union
import psycopg
from psycopg import sql

CursorLike = Union[psycopg.Cursor, "psycopg.client.Cursor"]  # type hint only

def _ensure_cursor(conn_or_cur) -> psycopg.Cursor:
    """
    Return a psycopg cursor. If a Connection is passed, create a cursor.
    If a Cursor is passed, return it as-is.
    """
    # psycopg3 Connection has .cursor; Cursor doesn't
    if hasattr(conn_or_cur, "cursor"):
        return conn_or_cur.cursor()
    return conn_or_cur  # assume it's already a cursor

def _existing_columns(cur: psycopg.Cursor, table: str) -> set[str]:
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

def ensure_schema(conn_or_cur, table: str, feature_dict: Dict[str, object]) -> None:
    """
    Ensure each key in feature_dict exists as a REAL column in `table`.
    Accepts either a psycopg Connection or Cursor.

    NOTE: This only handles dynamic numeric feature columns (REAL).
          Do NOT pass base identifiers (ts_ms, symbol, price, quantity) or 'label' here.
    """
    # Get a cursor (and close it if we opened it)
    created_cursor = False
    if hasattr(conn_or_cur, "cursor"):
        cur = conn_or_cur.cursor()
        created_cursor = True
    else:
        cur = conn_or_cur  # assume cursor

    try:
        existing = _existing_columns(cur, table)

        for col in feature_dict.keys():
            if col.lower() in existing:
                continue
            # Quote identifier safely
            q_ident = sql.Identifier(col)
            q_table = sql.Identifier(table)
            try:
                cur.execute(
                    sql.SQL("ALTER TABLE {} ADD COLUMN {} REAL;")
                    .format(q_table, q_ident)
                )
            except psycopg.errors.DuplicateColumn:
                # Race-safe: another process added it
                pass
    finally:
        # Only close if we opened the cursor here
        if created_cursor:
            cur.close()
