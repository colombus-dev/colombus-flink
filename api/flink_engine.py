import os

from pyflink.table import EnvironmentSettings, TableEnvironment


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def jdbc_url() -> str:
    host = os.environ["POSTGRES_HOST"]
    port = os.environ["POSTGRES_PORT"]
    db = os.environ["POSTGRES_DB"]
    return f"jdbc:postgresql://{host}:{port}/{db}"


def jdbc_options(table: str) -> str:
    return f"""
        'connector' = 'jdbc',
        'url' = '{jdbc_url()}',
        'table-name' = '{table}',
        'username' = '{os.environ["POSTGRES_USER"]}',
        'password' = '{os.environ["POSTGRES_PASS"]}'
    """


def create_table_env() -> TableEnvironment:
    t_env = TableEnvironment.create(EnvironmentSettings.in_batch_mode())
    t_env.get_config().set("table.exec.resource.default-parallelism", "4")
    t_env.execute_sql(f"""
        CREATE TABLE meta_instruction (
            id BIGINT,
            project_id BIGINT,
            profile_id BIGINT,
            step STRING,
            `library` STRING,
            `function` STRING,
            algorithm_family STRING,
            algorithm_name STRING,
            metric STRING,
            data_action STRING,
            composite_action STRING,
            event_time AS TO_TIMESTAMP_LTZ(id * 1000, 3),
            WATERMARK FOR event_time AS event_time
        ) WITH ({jdbc_options("meta_instruction")}, 'scan.fetch-size' = '10000')
    """)
    t_env.execute_sql(f"""
        CREATE TABLE profile (id BIGINT, name STRING)
        WITH ({jdbc_options("profile")})
    """)
    return t_env


def build_clause(pattern: str, define_lines: list[str]) -> str:
    return (
        "MEASURES FIRST(id) AS start_id\n"
        "ONE ROW PER MATCH\n"
        "AFTER MATCH SKIP PAST LAST ROW\n"
        f"PATTERN ({pattern})\n"
        "DEFINE\n    " + ",\n    ".join(define_lines)
    )


def build_sql(clause: str, project_id: int, anchors: set[str]) -> str:
    columns = "*"
    if "first" in anchors:
        columns += ", MIN(id) OVER (PARTITION BY profile_id) AS first_id"
    if "last" in anchors:
        columns += ", MAX(id) OVER (PARTITION BY profile_id) AS last_id"
    source = f"(SELECT {columns} FROM meta_instruction WHERE project_id = {project_id})"
    return f"""SELECT p.id, p.name, COUNT(*) AS occurrences
FROM {source} MATCH_RECOGNIZE (
    PARTITION BY profile_id
    ORDER BY event_time
    {clause}
) AS m
JOIN profile p ON p.id = m.profile_id
GROUP BY p.id, p.name
ORDER BY p.id"""


def run(
    t_env: TableEnvironment, clause: str, project_id: int, anchors: set[str]
) -> list[tuple[int, str, int]]:
    df = t_env.sql_query(build_sql(clause, project_id, anchors)).to_pandas()
    return [(int(i), n, int(c)) for i, n, c in df.itertuples(index=False)]
