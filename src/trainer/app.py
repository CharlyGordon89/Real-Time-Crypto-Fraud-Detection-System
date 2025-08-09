import os, json, time, math, datetime as dt
from typing import List, Tuple

import numpy as np
import pandas as pd
import psycopg
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import StandardScaler, OneHotEncoder

DATA_DIR = os.environ.get("TRAINER_DATA_DIR", "/data")
DAYS = int(os.environ.get("TRAINER_DAYS", "1"))
LABELS_ONLY = os.environ.get("TRAINER_LABELS_ONLY", "0") == "1"
TOP_SYMBOLS = int(os.environ.get("TRAINER_TOP_SYMBOLS", "8"))

PG_DSN = "postgresql://{u}:{p}@{h}:{port}/{db}".format(
    u=os.getenv("POSTGRES_USER","fraud"),
    p=os.getenv("POSTGRES_PASSWORD","fraud"),
    h=os.getenv("POSTGRES_HOST","postgres"),
    port=os.getenv("POSTGRES_PORT","5432"),
    db=os.getenv("POSTGRES_DB","fraud"),
)

os.makedirs(DATA_DIR, exist_ok=True)

def _now_iso():
    return dt.datetime.utcnow().strftime("%Y-%m-%dT%H-%M-%SZ")

def fetch_features() -> pd.DataFrame:
    """Pull a time-window from trade_features; label is optional."""
    since = dt.datetime.utcnow() - dt.timedelta(days=DAYS)
    query = """
    SELECT *
    FROM trade_features
    WHERE to_timestamp(ts_ms/1000.0) >= %s
    ORDER BY ts_ms ASC
    """
    with psycopg.connect(PG_DSN) as conn:
        df = pd.read_sql(query, conn, params=[since])
    return df

def compute_target(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.Series | None]:
    """Create y from `label` if present; map pump_suspect/wash_suspect -> 1, else 0."""
    if "label" not in df.columns:
        return df, None
    y = df["label"].fillna("").astype(str).str.lower().map(
        {"pump_suspect": 1, "wash_suspect": 1}
    ).fillna(0).astype(int)
    return df, y

def select_feature_columns(df: pd.DataFrame) -> List[str]:
    """Keep numeric engineered features + (optionally) symbol."""
    base_cols = ["ts_ms", "symbol", "price", "quantity"]
    numeric_like = [
        "vwap_30s","vwap_dev","vol_30s","trades_30s","buy_ratio_30s",
        "deg_cent_maker_60s","deg_cent_taker_60s","edge_count_60s","repeat_pair_10s",
    ]
    present = [c for c in numeric_like if c in df.columns]
    return base_cols + present

def preprocess(df: pd.DataFrame, y: pd.Series | None):
    """Impute/scale numerics, one-hot top-N symbols."""
    cols = select_feature_columns(df)
    df = df[cols].copy()

    # Optionally drop rows without labels
    if y is not None and LABELS_ONLY:
        mask = y.notna()
        df, y = df.loc[mask], y.loc[mask]

    # Split numeric vs categorical
    cat_cols = ["symbol"]
    num_cols = [c for c in df.columns if c not in ("ts_ms", *cat_cols)]

    # One-hot top-N symbols, bucket the rest into "__other"
    top_syms = df["symbol"].value_counts().head(TOP_SYMBOLS).index.tolist()
    df["_sym"] = np.where(df["symbol"].isin(top_syms), df["symbol"], "__other")
    ohe = OneHotEncoder(sparse_output=False, handle_unknown="ignore", dtype=np.float32)
    sym_ohe = ohe.fit_transform(df[["_sym"]])
    sym_cols = [f"sym={s}" for s in ohe.categories_[0].tolist()]
    df_sym = pd.DataFrame(sym_ohe, columns=sym_cols, index=df.index)

    # Numeric pipeline
    imputer = SimpleImputer(strategy="median")
    scaler = StandardScaler()
    X_num = pd.DataFrame(
        scaler.fit_transform(imputer.fit_transform(df[num_cols])),
        columns=num_cols, index=df.index
    )

    # Final frame
    X = pd.concat([X_num, df_sym], axis=1)
    meta = {
        "generated_at": _now_iso(),
        "rows": int(len(X)),
        "days_window": DAYS,
        "labelled_rows": int(y.notna().sum()) if y is not None else 0,
        "features": X.columns.tolist(),
        "top_symbols": top_syms + ["__other"],
    }
    return X, y, meta

def save_snapshots(raw_df: pd.DataFrame, X: pd.DataFrame, y: pd.Series | None, meta: dict):
    stamp = _now_iso()
    raw_path = os.path.join(DATA_DIR, f"features_raw_{stamp}.parquet")
    X_path = os.path.join(DATA_DIR, f"train_ready_{stamp}.parquet")
    y_path = os.path.join(DATA_DIR, f"labels_{stamp}.parquet")
    meta_path = os.path.join(DATA_DIR, f"snapshot_meta_{stamp}.json")

    raw_df.to_parquet(raw_path, index=False)
    X.to_parquet(X_path, index=False)
    if y is not None:
        y.to_frame("label").to_parquet(y_path, index=False)
    with open(meta_path, "w") as f:
        json.dump(meta, f, indent=2)
    print(f"[trainer] wrote:\n  {raw_path}\n  {X_path}\n  {y_path if y is not None else '(no labels)'}\n  {meta_path}")

def main():
    t0 = time.time()
    df = fetch_features()
    print(f"[trainer] pulled {len(df):,} rows from Postgres (last {DAYS} day{'s' if DAYS!=1 else ''})")
    df, y = compute_target(df)
    X, y, meta = preprocess(df, y)
    save_snapshots(df, X, y, meta)
    print(f"[trainer] done in {time.time()-t0:.2f}s")


if __name__ == "__main__":
    main()

