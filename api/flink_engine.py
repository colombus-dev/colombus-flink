import logging
import os
import time

import pandas as pd
import psycopg
from pyflink.table import EnvironmentSettings, TableEnvironment

logger = logging.getLogger(__name__)


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def dsn() -> str:
    host = os.environ["POSTGRES_HOST"]
    port = os.environ["POSTGRES_PORT"]
    db = os.environ["POSTGRES_DB"]
    user = os.environ["POSTGRES_USER"]
    password = os.environ["POSTGRES_PASS"]
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def jdbc_url() -> str:
    host = os.environ["POSTGRES_HOST"]
    port = os.environ["POSTGRES_PORT"]
    db = os.environ["POSTGRES_DB"]
    return f"jdbc:postgresql://{host}:{port}/{db}"


def resolve_project_id(project_name: str) -> str:
    with psycopg.connect(dsn()) as conn, conn.cursor() as cur:
        cur.execute("SELECT id::text FROM project WHERE name = %s", (project_name,))
        row = cur.fetchone()
        if row is None:
            raise ValueError(f"Project '{project_name}' not found")
        return row[0]


def resolve_profiles(project_id: str) -> dict[str, str]:
    with psycopg.connect(dsn()) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id::text, name FROM profile WHERE project_id = %s", (project_id,)
        )
        return dict(cur.fetchall())


def create_table_env() -> TableEnvironment:
    env_settings = EnvironmentSettings.in_batch_mode()
    t_env = TableEnvironment.create(env_settings)
    t_env.get_config().set("table.exec.resource.default-parallelism", "1")
    t_env.execute_sql(f"""
        CREATE TABLE step_events (
            profile_id STRING,
            project_id STRING,
            `position` INT,
            max_position INT,
            name STRING,
            algofamily ARRAY<STRING>,
            algoname ARRAY<STRING>,
            `library` ARRAY<STRING>,
            `function` ARRAY<STRING>,
            event_time AS TIMESTAMP '1970-01-01 00:00:00' + `position` * INTERVAL '1' SECOND,
            WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url()}',
            'table-name' = 'flink_step_with_project',
            'username' = '{os.environ["POSTGRES_USER"]}',
            'password' = '{os.environ["POSTGRES_PASS"]}',
            'scan.fetch-size' = '10000'
        )
    """)
    return t_env


def build_clause(
    pattern: str,
    define_lines: list[str],
    range_vars: list[str] | None = None,
) -> str:
    measures = [
        "    FIRST(profile_id) AS matched_profile_id",
        "    FIRST(`position`) AS match_start",
        "    LAST(`position`) AS match_end",
    ]
    for var in range_vars if range_vars is not None else []:
        measures.append(f"    FIRST({var}.`position`) AS {var}_start")
        measures.append(f"    LAST({var}.`position`) AS {var}_end")
    return (
        "MEASURES\n" + ",\n".join(measures) + "\n"
        "ONE ROW PER MATCH\n"
        "AFTER MATCH SKIP PAST LAST ROW\n"
        f"PATTERN ({pattern})\n"
        "DEFINE\n    " + ",\n    ".join(define_lines)
    )


def build_sql(clause: str, project_id: str) -> str:
    return f"""SELECT * FROM (
    SELECT * FROM step_events WHERE project_id = {sql_literal(project_id)}
) MATCH_RECOGNIZE (
    PARTITION BY profile_id
    ORDER BY event_time, `position`
    {clause}
) AS M"""


def run(
    t_env: TableEnvironment,
    clause: str,
    project_id: str,
    profiles: dict[str, str],
    range_vars: list[str] | None = None,
) -> dict:
    query = build_sql(clause, project_id)
    range_vars = range_vars if range_vars is not None else []

    start = time.perf_counter()
    try:
        df = t_env.sql_query(query).to_pandas()
    except Exception as e:
        logger.error(f"Flink query failed:\n{query}\n{e}")
        return {
            "matches": [],
            "match_occurrences": -1,
            "elapsed_ms": -1,
            "failed": True,
            "error": str(e),
        }
    elapsed_ms = (time.perf_counter() - start) * 1000

    # One row per match, grouped by profile. A null span means the group matched nothing.
    occurrences_by_profile_id: dict[str, list] = {}
    for r in df.to_dict("records"):
        if pd.isna(r["match_start"]):
            continue
        occurrence: dict = {
            "match_start": int(r["match_start"]),
            "match_end": int(r["match_end"]),
        }
        if range_vars:
            occurrence["ranges"] = {
                var: None
                if pd.isna(r[f"{var}_start"])
                else [int(r[f"{var}_start"]), int(r[f"{var}_end"])]
                for var in range_vars
            }
        occurrences_by_profile_id.setdefault(r["matched_profile_id"], []).append(
            occurrence
        )
    matches = [
        {
            "profile_name": profiles[profile_id],
            "profile_id": profile_id,
            "occurrences": occurrences,
        }
        for profile_id, occurrences in occurrences_by_profile_id.items()
    ]
    return {
        "matches": matches,
        "match_occurrences": sum(len(m["occurrences"]) for m in matches),
        "elapsed_ms": elapsed_ms,
    }
