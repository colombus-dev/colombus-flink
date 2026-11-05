import os
import time

import psycopg
from py4j.protocol import Py4JJavaError
from pyflink.table import EnvironmentSettings, TableEnvironment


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
            `algoFamily` ARRAY<STRING>,
            `algoName` ARRAY<STRING>,
            library ARRAY<STRING>,
            function ARRAY<STRING>,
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
    pattern: str, define_lines: list[str], first_var: str, last_var: str
) -> str:
    return (
        "MEASURES\n"
        f"    FIRST({first_var}.profile_id) AS matched_profile_id,\n"
        f"    FIRST({first_var}.project_id) AS matched_project_id,\n"
        f"    FIRST({first_var}.`position`) AS match_start,\n"
        f"    LAST({last_var}.`position`) AS match_end\n"
        "ONE ROW PER MATCH\n"
        "AFTER MATCH SKIP PAST LAST ROW\n"
        f"PATTERN ({pattern})\n"
        "DEFINE\n    " + ",\n    ".join(define_lines)
    )


def build_sql(clause: str, project_id: str) -> str:
    return f"""SELECT * FROM step_events
MATCH_RECOGNIZE (
    PARTITION BY profile_id
    ORDER BY event_time, `position`
    {clause}
) AS M
WHERE matched_project_id = {sql_literal(project_id)}"""


def run(
    t_env: TableEnvironment, clause: str, project_id: str, profiles: dict[str, str]
) -> dict:
    query = build_sql(clause, project_id)

    start = time.perf_counter()
    try:
        df = t_env.sql_query(query).to_pandas()
    except Py4JJavaError:
        return {"matches": [], "match_occurrences": -1, "elapsed_ms": -1, "timed_out": True}
    elapsed_ms = (time.perf_counter() - start) * 1000

    grouped: dict[str, list] = {}
    for r in df.to_dict("records"):
        profile_name = profiles[r["matched_profile_id"]]
        grouped.setdefault(profile_name, []).append(
            {"match_start": r["match_start"], "match_end": r["match_end"]}
        )
    matches = [
        {"profile_name": name, "occurrences": occurrences}
        for name, occurrences in grouped.items()
    ]
    return {
        "matches": matches,
        "match_occurrences": sum(len(m["occurrences"]) for m in matches),
        "elapsed_ms": elapsed_ms,
    }
