# dags/stock_prices_forecast.py
# -*- coding: utf-8 -*-
"""
Forecast pipeline: Train Snowflake.ML.FORECAST and publish ANALYTICS.MARKET_DATA.

What's included:
- Uses Airflow Variables and the 'snowflake_conn' connection.
- Filters training data to symbols in yfinance_symbols, with a safe fallback.
- Avoids Snowflake nested-transaction errors by toggling autocommit(True) for ML proc calls.
- Uses the Python connector's last query id (sfqid) instead of Snowflake Scripting LET.
- Builds the final ANALYTICS.MARKET_DATA (historical ∪ forecast) in a transaction.

Airflow Variables expected (with defaults):
  sf_database=USER_DB_FLAMINGO
  sf_warehouse=FLAMINGO_QUERY_WH
  sf_role=TRAINING_ROLE                  # or leave empty to rely on connection role
  sf_table_raw_market_data=RAW.MARKET_DATA
  sf_view_market_data=ADHOC.MARKET_DATA_VIEW
  sf_table_forecast=ADHOC.MARKET_DATA_FORECAST
  sf_table_final_market=ANALYTICS.MARKET_DATA
  forecast_function_name=ANALYTICS.PREDICT_STOCK_PRICE
  forecast_periods=7
  yfinance_symbols=["AAPL","GOOG"]
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

log = logging.getLogger(__name__)


def get_conn():
    """Return a Snowflake connection with autocommit(False) by default, and a cursor."""
    hook = SnowflakeHook(snowflake_conn_id="snowflake_conn")
    conn = hook.get_conn()
    conn.autocommit(False)
    return conn, conn.cursor()


with DAG(
    dag_id="stock_prices_forecast",
    description="Train Snowflake ML forecast and build ANALYTICS.MARKET_DATA (historical ∪ forecast)",
    start_date=datetime(2025, 9, 29),
    schedule="30 2 * * *",  # 02:30 UTC daily; after the ETL
    catchup=False,
    tags=["ML", "forecast", "snowflake"],
) as dag:

    # Shared config from Airflow Variables
    sf_db = Variable.get("sf_database", default_var="USER_DB_FLAMINGO")
    sf_wh = Variable.get("sf_warehouse", default_var="FLAMINGO_QUERY_WH")
    sf_role = Variable.get("sf_role", default_var="TRAINING_ROLE").strip()

    train_input_table = Variable.get("sf_table_raw_market_data", default_var="RAW.MARKET_DATA")
    train_view = Variable.get("sf_view_market_data", default_var="ADHOC.MARKET_DATA_VIEW")
    forecast_fn = Variable.get("forecast_function_name", default_var="ANALYTICS.PREDICT_STOCK_PRICE")
    forecast_table = Variable.get("sf_table_forecast", default_var="ADHOC.MARKET_DATA_FORECAST")
    final_table = Variable.get("sf_table_final_market", default_var="ANALYTICS.MARKET_DATA")
    forecast_periods = int(Variable.get("forecast_periods", default_var="7"))

    # Optional symbol filter (AAPL & GOOG by default)
    _symbols_raw = Variable.get("yfinance_symbols", default_var='["AAPL","GOOG"]')
    try:
        symbols = json.loads(_symbols_raw) if isinstance(_symbols_raw, str) else _symbols_raw
    except Exception:
        symbols = ["AAPL", "GOOG"]
    symlist_sql = ",".join([f"'{s}'" for s in symbols]) if symbols else ""

    @task
    def train():
        """Create/refresh training VIEW and the Snowflake.ML.FORECAST function.
        - Runs CREATE VIEW in a regular transaction.
        - Validates the view has rows; fails early with a clear error if empty.
        - Enables autocommit for ML procedure-based statements (CREATE FORECAST, SHOW_EVALUATION_METRICS).
        """
        conn, cur = get_conn()
        try:
            # Session setup
            if sf_role:
                cur.execute(f"USE ROLE {sf_role}")
            cur.execute(f"USE WAREHOUSE {sf_wh}")
            cur.execute(f"USE DATABASE {sf_db}")
            cur.execute("CREATE SCHEMA IF NOT EXISTS ADHOC")
            cur.execute("CREATE SCHEMA IF NOT EXISTS ANALYTICS")

            # Build the training view, preferring a filtered view when data exists
            create_view_sql = None
            if symlist_sql:
                cur.execute(f"SELECT COUNT(*) FROM {train_input_table} WHERE SYMBOL IN ({symlist_sql})")
                cnt = cur.fetchone()[0]
                log.info("Rows available for filtered symbols %s: %s", symbols, cnt)
                if cnt and cnt > 0:
                    create_view_sql = f"""
                        CREATE OR REPLACE VIEW {train_view} AS
                        SELECT DATE, CLOSE, SYMBOL
                        FROM {train_input_table}
                        WHERE SYMBOL IN ({symlist_sql})
                    """
                else:
                    log.warning("No rows found in %s for symbols %s. Using NO FILTER.", train_input_table, symbols)

            if not create_view_sql:
                create_view_sql = f"""
                    CREATE OR REPLACE VIEW {train_view} AS
                    SELECT DATE, CLOSE, SYMBOL
                    FROM {train_input_table}
                """

            cur.execute(create_view_sql)
            conn.commit()

            # Early guard: ensure the view isn't empty
            cur.execute(f"SELECT COUNT(*) FROM {train_view}")
            vcnt = cur.fetchone()[0]
            if not vcnt or vcnt == 0:
                raise RuntimeError(
                    f"Training view {train_view} is empty. "
                    f"Run ETL (stock_prices_etl) or increase yfinance_lookback_days."
                )

            # ---- ML proc-based statements: enable autocommit to avoid scoped tx conflicts ----
            conn.autocommit(True)

            # Create or replace the forecast function
            cur.execute(f"""
                CREATE OR REPLACE SNOWFLAKE.ML.FORECAST {forecast_fn} (
                    INPUT_DATA => SYSTEM$REFERENCE('VIEW', '{train_view}'),
                    SERIES_COLNAME => 'SYMBOL',
                    TIMESTAMP_COLNAME => 'DATE',
                    TARGET_COLNAME => 'CLOSE',
                    CONFIG_OBJECT => {{ 'ON_ERROR': 'SKIP' }}
                );
            """)

            # Metrics (optional but useful in logs)
            cur.execute(f"CALL {forecast_fn}!SHOW_EVALUATION_METRICS();")

        finally:
            cur.close()
            conn.close()

    @task
    def predict_and_publish():
        """Run the forecast (autocommit True), capture the query id, materialize results,
        then build the final union table transactionally.
        """
        # 1) Forecast into ADHOC.MARKET_DATA_FORECAST (autocommit True)
        conn1, cur1 = get_conn()
        try:
            if sf_role:
                cur1.execute(f"USE ROLE {sf_role}")
            cur1.execute(f"USE WAREHOUSE {sf_wh}")
            cur1.execute(f"USE DATABASE {sf_db}")
            cur1.execute("CREATE SCHEMA IF NOT EXISTS ADHOC")
            cur1.execute("CREATE SCHEMA IF NOT EXISTS ANALYTICS")

            conn1.autocommit(True)

            # Call the ML forecast
            cur1.execute(f"""
                CALL {forecast_fn}!FORECAST(
                    FORECASTING_PERIODS => {forecast_periods},
                    CONFIG_OBJECT => {{ 'prediction_interval': 0.95 }}
                )
            """)
            # Capture the last query id from this cursor/session
            qid = cur1.sfqid

            # Materialize the forecast rows using RESULT_SCAN on the captured query id
            cur1.execute(
                f"CREATE OR REPLACE TABLE {forecast_table} AS "
                f"SELECT * FROM TABLE(RESULT_SCAN('{qid}'))"
            )
        finally:
            cur1.close()
            conn1.close()

        # 2) Build the final union table transactionally
        conn2, cur2 = get_conn()
        try:
            if sf_role:
                cur2.execute(f"USE ROLE {sf_role}")
            cur2.execute(f"USE WAREHOUSE {sf_wh}")
            cur2.execute(f"USE DATABASE {sf_db}")

            cur2.execute("BEGIN")
            cur2.execute(f"""
                CREATE OR REPLACE TABLE {final_table} AS
                SELECT SYMBOL, DATE,
                       CLOSE AS ACTUAL,
                       NULL::FLOAT AS FORECAST,
                       NULL::FLOAT AS LOWER_BOUND,
                       NULL::FLOAT AS UPPER_BOUND
                FROM {train_input_table}
                UNION ALL
                SELECT REPLACE(SERIES,'\"','') AS SYMBOL,
                       TS AS DATE,
                       NULL::FLOAT AS ACTUAL,
                       FORECAST, LOWER_BOUND, UPPER_BOUND
                FROM {forecast_table};
            """)
            cur2.execute("COMMIT")
        except Exception:
            cur2.execute("ROLLBACK")
            raise
        finally:
            cur2.close()
            conn2.close()

    train() >> predict_and_publish()
