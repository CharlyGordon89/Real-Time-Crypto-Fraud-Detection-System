import psycopg
import pytest
from src.feature_store.utils import ensure_schema

@pytest.fixture
def conn():
    return psycopg.connect("dbname=fraud user=fraud password=fraud host=postgres")

def test_schema_update(conn):
    fake_features = {"test_col_a": 1.0, "test_col_b": 2.0}
    ensure_schema(conn, "trade_features", fake_features)
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE table_name = 'trade_features';
        """)
        cols = {row[0] for row in cur.fetchall()}
    assert "test_col_a" in cols
    assert "test_col_b" in cols
