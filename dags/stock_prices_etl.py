# dags/stock_prices_etl.py
# -*- coding: utf-8 -*-
"""
ETL pipeline: yfinance -> Snowflake RAW.MARKET_DATA (MERGE) + RAW.LOAD_AUDIT
Fixes:
- Use yfinance group_by='column' so multi-ticker columns are ('Open','AAPL') etc.
- Robustly handle both single-ticker and multi-ticker frames.
- Keep explicit Extract -> Transform -> Load stages.

Airflow Connection: snowflake_conn
Airflow Variables:
  sf_database=USER_DB_FLAMINGO
  sf_warehouse=FLAMINGO_QUERY_WH
  sf_role=TRAINING
  sf_table_raw_market_data=RAW.MARKET_DATA
  sf_table_audit_loads=RAW.LOAD_AUDIT
  yfinance_symbols=["AAPL","GOOG"]
  yfinance_lookback_days=730  # recommend bigger backfill on first run
"""
from __future__ import annotations

import json, uuid
from datetime import datetime, timedelta
from typing import List, Dict

import pandas as pd
import yfinance as yf

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

DEFAULT_ARGS = {"owner": "data-eng", "retries": 1}

def _v(key: str, default):
    return Variable.get(key, default_var=default)


with DAG(
    dag_id="stock_prices_etl",
    description="ETL: Extract yfinance → Transform → Load to Snowflake RAW.MARKET_DATA (with audit)",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 9, 29),
    schedule="0 1 * * *",  # 01:00 UTC daily
    catchup=False,
    tags=["ETL","yfinance","snowflake"],
) as dag:

    @task
    def get_cfg() -> dict:
        return {
            "symbols": json.loads(_v("yfinance_symbols", '["AAPL","GOOG"]')),
            "lookback_days": int(_v("yfinance_lookback_days", "730")),  # generous backfill
            "sf_database": _v("sf_database", "USER_DB_FLAMINGO"),
            "sf_warehouse": _v("sf_warehouse", "FLAMINGO_QUERY_WH"),
            "sf_role": _v("sf_role", "TRAINING"),
            "table_raw": _v("sf_table_raw_market_data", "RAW.MARKET_DATA"),
            "table_audit": _v("sf_table_audit_loads", "RAW.LOAD_AUDIT"),
        }

    # ----------------- E: Extract -----------------
    @task
    def extract(cfg: dict, **context) -> List[Dict]:
        """Pull raw bars from yfinance for the lookback window. Returns list of dicts."""
        end_date = context["data_interval_end"].date()
        start_date = end_date - timedelta(days=cfg["lookback_days"])

        # IMPORTANT: group_by='column' so columns are ('Open','AAPL'), etc.
        df = yf.download(
            tickers=cfg["symbols"],
            start=start_date.isoformat(),
            end=end_date.isoformat(),
            interval="1d",
            group_by="column",
            auto_adjust=False,
            threads=True,
            progress=False,
        )

        rows: List[Dict] = []
        if df.empty:
            return rows

        if isinstance(df.columns, pd.MultiIndex):
            # Expected multi-ticker shape: top level is field, second level is symbol
            fields = ["Open","High","Low","Close","Adj Close","Volume"]
            for sym in cfg["symbols"]:
                # Guard: some tickers can be missing
                missing = [f for f in fields if (f, sym) not in df.columns]
                if missing:
                    # Try the alternate orientation (ticker first, field second)
                    alt_missing = []
                    try:
                        _ = df[(sym, "Open")]
                    except Exception:
                        alt_missing = fields  # not in alt orientation either
                    if not alt_missing:
                        # Use the alternate orientation
                        sub = pd.DataFrame({
                            "DATE": df.index.astype("datetime64[ns]"),
                            "SYMBOL": sym,
                            "OPEN": df[(sym, "Open")],
                            "HIGH": df[(sym, "High")],
                            "LOW": df[(sym, "Low")],
                            "CLOSE": df[(sym, "Close")],
                            "ADJ_CLOSE": df.get((sym, "Adj Close"), df[(sym, "Close")]),
                            "VOLUME": df[(sym, "Volume")],
                        }).dropna(subset=["CLOSE"])
                    else:
                        # Skip this symbol if completely missing
                        continue
                else:
                    # Normal orientation: ('Open','AAPL')
                    sub = pd.DataFrame({
                        "DATE": df.index.astype("datetime64[ns]"),
                        "SYMBOL": sym,
                        "OPEN": df[("Open", sym)],
                        "HIGH": df[("High", sym)],
                        "LOW": df[("Low", sym)],
                        "CLOSE": df[("Close", sym)],
                        "ADJ_CLOSE": df.get(("Adj Close", sym), df[("Close", sym)]),
                        "VOLUME": df[("Volume", sym)],
                    }).dropna(subset=["CLOSE"])
                for r in sub.to_dict(orient="records"):
                    r["DATE"] = pd.to_datetime(r["DATE"]).date().isoformat()
                    rows.append(r)

        else:
            # Single-ticker shape
            sym = cfg["symbols"][0] if cfg["symbols"] else "UNKNOWN"
            sub = pd.DataFrame({
                "DATE": df.index.astype("datetime64[ns]"),
                "SYMBOL": sym,
                "OPEN": df.get("Open"),
                "HIGH": df.get("High"),
                "LOW": df.get("Low"),
                "CLOSE": df.get("Close"),
                "ADJ_CLOSE": df.get("Adj Close", df.get("Close")),
                "VOLUME": df.get("Volume"),
            }).dropna(subset=["CLOSE"])
            for r in sub.to_dict(orient="records"):
                r["DATE"] = pd.to_datetime(r["DATE"]).date().isoformat()
                rows.append(r)

        return rows

    # ----------------- T: Transform -----------------
    @task
    def transform(cfg: dict, raw_rows: List[Dict], **context) -> List[Dict]:
        """Normalize, type-cast, and window-filter the extracted rows."""
        if not raw_rows:
            return []

        df = pd.DataFrame(raw_rows)
        df["DATE"] = pd.to_datetime(df["DATE"]).dt.date
        end_date = context["data_interval_end"].date()
        start_date = end_date - timedelta(days=cfg["lookback_days"])
        df = df[(df["DATE"] >= start_date) & (df["DATE"] < end_date)]

        # Sort & enforce dtypes
        df["VOLUME"] = pd.to_numeric(df["VOLUME"], errors="coerce")
        df.sort_values(["SYMBOL","DATE"], inplace=True)
        df = df[["DATE","SYMBOL","OPEN","HIGH","LOW","CLOSE","ADJ_CLOSE","VOLUME"]]

        return df.to_dict(orient="records")

    # ----------------- L: Load -----------------
    @task
    def load(cfg: dict, rows: List[Dict], **context):
        """Transactional MERGE into RAW.MARKET_DATA + audit into RAW.LOAD_AUDIT."""
        hook = SnowflakeHook(snowflake_conn_id="snowflake_conn")
        conn = hook.get_conn()
        conn.autocommit(False)
        cur = conn.cursor()

        db = cfg["sf_database"]
        wh = cfg["sf_warehouse"]
        role = cfg["sf_role"]
        table_raw = cfg["table_raw"]
        table_audit = cfg["table_audit"]
        stage = f"TEMP.MD_STAGE_{uuid.uuid4().hex[:8]}"

        dag_id = context["dag"].dag_id
        exec_ts = context["ts"]
        start_ts = datetime.utcnow()

        try:
            if role:
                cur.execute(f"USE ROLE {role}")
            cur.execute(f"USE WAREHOUSE {wh}")
            cur.execute(f"USE DATABASE {db}")
            cur.execute("CREATE SCHEMA IF NOT EXISTS RAW")
            cur.execute("CREATE SCHEMA IF NOT EXISTS TEMP")

            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {table_raw} (
                    DATE DATE NOT NULL,
                    SYMBOL STRING NOT NULL,
                    OPEN FLOAT,HIGH FLOAT,LOW FLOAT,CLOSE FLOAT,ADJ_CLOSE FLOAT,
                    VOLUME NUMBER,
                    INGESTED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                    CONSTRAINT UQ_MARKET_DATA UNIQUE (DATE, SYMBOL)
                )
            """)
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {table_audit} (
                    LOAD_ID STRING, DAG_ID STRING, EXECUTION_DATE TIMESTAMP_NTZ,
                    SYMBOLS VARIANT, ROWS_LOADED NUMBER,
                    START_TS TIMESTAMP_NTZ, END_TS TIMESTAMP_NTZ,
                    STATUS STRING, ERROR STRING
                )
            """)

            cur.execute("BEGIN")
            cur.execute(f"""
                CREATE TEMP TABLE {stage} (
                    DATE DATE, SYMBOL STRING,
                    OPEN FLOAT,HIGH FLOAT,LOW FLOAT,CLOSE FLOAT,ADJ_CLOSE FLOAT,
                    VOLUME NUMBER
                )
            """)

            batch = [(
                r["DATE"], r["SYMBOL"], r.get("OPEN"), r.get("HIGH"), r.get("LOW"),
                r.get("CLOSE"), r.get("ADJ_CLOSE"),
                int(r["VOLUME"]) if r.get("VOLUME") is not None else None
            ) for r in (rows or [])]

            if batch:
                cur.executemany(
                    f"INSERT INTO {stage} (DATE,SYMBOL,OPEN,HIGH,LOW,CLOSE,ADJ_CLOSE,VOLUME) "
                    f"VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
                    batch
                )

            cur.execute(f"""
                MERGE INTO {table_raw} t
                USING {stage} s
                ON t.DATE=s.DATE AND t.SYMBOL=s.SYMBOL
                WHEN MATCHED THEN UPDATE SET
                  OPEN=s.OPEN, HIGH=s.HIGH, LOW=s.LOW, CLOSE=s.CLOSE,
                  ADJ_CLOSE=s.ADJ_CLOSE, VOLUME=s.VOLUME, INGESTED_AT=CURRENT_TIMESTAMP()
                WHEN NOT MATCHED THEN INSERT
                  (DATE,SYMBOL,OPEN,HIGH,LOW,CLOSE,ADJ_CLOSE,VOLUME)
                  VALUES (s.DATE,s.SYMBOL,s.OPEN,s.HIGH,s.LOW,s.CLOSE,s.ADJ_CLOSE,s.VOLUME)
            """)
            cur.execute("COMMIT")
            status, err, rows_loaded = "SUCCESS", None, len(batch)

        except Exception as e:
            cur.execute("ROLLBACK")
            status, err, rows_loaded = "FAILED", str(e), 0
            raise
        finally:
            end_ts = datetime.utcnow()
            try:
                cur.execute(f"""
                    INSERT INTO {table_audit}
                    (LOAD_ID, DAG_ID, EXECUTION_DATE, SYMBOLS, ROWS_LOADED, START_TS, END_TS, STATUS, ERROR)
                    SELECT %s,%s,%s,PARSE_JSON(%s),%s,%s,%s,%s,%s
                """, (uuid.uuid4().hex, dag_id, exec_ts,
                      json.dumps(cfg["symbols"]), rows_loaded, start_ts, end_ts, status, err))
                conn.commit()
            except Exception:
                conn.rollback()
            cur.close(); conn.close()

    cfg = get_cfg()
    raw = extract(cfg)
    tidy = transform(cfg, raw)
    load(cfg, tidy)
