"""
PyFlink Pattern Recognition — JDBC (Postgres) source
Reads stock_prices table, detects V-shape dips via MATCH_RECOGNIZE.
"""

import os
from pyflink.table import EnvironmentSettings, TableEnvironment


def main():
    # ── 1. Setup ──────────────────────────────────────────────────────────────
    env_settings = EnvironmentSettings.in_batch_mode()   # JDBC = bounded → batch
    t_env = TableEnvironment.create(env_settings)
    t_env.get_config().set("parallelism.default", "1")

    # ── 2. Read env vars (injected by Docker Compose) ─────────────────────────
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db   = os.getenv("POSTGRES_DB",   "flinkdb")
    user = os.getenv("POSTGRES_USER", "flinkuser")
    pwd  = os.getenv("POSTGRES_PASS", "flinkpass")
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{db}"

    # ── 3. Create table backed by Postgres via JDBC ───────────────────────────
    t_env.execute_sql(f"""
        CREATE TABLE stock_prices (
            id         INT,
            symbol     STRING,
            price      DECIMAL(10, 2),
            event_time TIMESTAMP(3),
            WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
        ) WITH (
            'connector'  = 'jdbc',
            'url'        = '{jdbc_url}',
            'table-name' = 'stock_prices',
            'username'   = '{user}',
            'password'   = '{pwd}'
        )
    """)

    # ── 4. MATCH_RECOGNIZE: detect V-shape (DOWN+ UP+) ────────────────────────
    result = t_env.sql_query("""
        SELECT *
        FROM stock_prices
        MATCH_RECOGNIZE (
            PARTITION BY symbol
            ORDER BY     event_time
            MEASURES
                FIRST(DOWN.event_time)  AS dip_start,
                LAST(DOWN.event_time)   AS dip_bottom_time,
                MIN(DOWN.price)         AS lowest_price,
                LAST(UP.event_time)     AS recovery_time,
                LAST(UP.price)          AS recovery_price
            ONE ROW PER MATCH
            AFTER MATCH SKIP PAST LAST ROW
            PATTERN (DOWN+ UP+)
            DEFINE
                DOWN AS DOWN.price < PREV(DOWN.price),
                UP   AS UP.price   > PREV(UP.price)
        )
    """)

    # ── 5. Print results ──────────────────────────────────────────────────────
    print("\n=== V-Shape Patterns Detected ===")
    print(f"{'Symbol':<8} {'Dip Start':<22} {'Dip Bottom':<22} "
          f"{'Lowest':>8} {'Recovery Time':<22} {'Recovery Price':>14}")
    print("-" * 100)

    with result.execute().collect() as rows:
        for row in rows:
            print(
                f"{row[0]:<8} "
                f"{str(row[1]):<22} "
                f"{str(row[2]):<22} "
                f"{float(row[3]):>8.2f} "
                f"{str(row[4]):<22} "
                f"{float(row[5]):>14.2f}"
            )

    print("\nDone.")


if __name__ == "__main__":
    main()
