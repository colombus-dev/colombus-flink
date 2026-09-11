#!/usr/bin/env -S uv run python
import argparse
import json
import os
import statistics
import time

from pyflink.table import EnvironmentSettings, TableEnvironment


def _is_wildcard_term(term: str) -> bool:
    return "*" in term or "?" in term


def _glob_to_sql_like(term: str) -> str:
    return term.replace("*", "%").replace("?", "_")


def compile_terms(query: str) -> list[str]:
    terms = [term.strip() for term in query.split("->")]
    if any(term == "" for term in terms):
        raise ValueError("Query terms cannot be empty; check for a stray '->'")
    return terms


def build_match_recognize_sql(terms: list[str]) -> str:
    var_names = [f"A{i}" for i in range(len(terms))]
    pattern = " ".join(var_names)

    define_clauses = []
    for var, term in zip(var_names, terms):
        if _is_wildcard_term(term):
            define_clauses.append(f"{var} AS {var}.name LIKE '{_glob_to_sql_like(term)}'")
        else:
            define_clauses.append(f"{var} AS {var}.name = '{term}'")

    return f"""
        SELECT *
        FROM step_events
        MATCH_RECOGNIZE (
            PARTITION BY profile_id
            ORDER BY event_time, step_position
            MEASURES
                FIRST({var_names[0]}.profile_id) AS matched_profile_id,
                FIRST({var_names[0]}.step_position) AS match_start,
                LAST({var_names[-1]}.step_position) AS match_end
            ONE ROW PER MATCH
            AFTER MATCH SKIP PAST LAST ROW
            PATTERN ({pattern})
            DEFINE
                {", ".join(define_clauses)}
        ) AS M
    """


def create_table_env(jdbc_url: str, user: str, password: str) -> TableEnvironment:
    env_settings = EnvironmentSettings.in_batch_mode()
    t_env = TableEnvironment.create(env_settings)
    t_env.get_config().set("parallelism.default", "1")
    t_env.execute_sql(f"""
        CREATE TABLE step_events (
            profile_id STRING,
            step_position INT,
            name STRING,
            event_time TIMESTAMP(3),
            WATERMARK FOR event_time AS event_time
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = 'step',
            'username' = '{user}',
            'password' = '{password}'
        )
    """)
    return t_env


def timing_stats(samples_ms: list[float]) -> dict:
    ordered = sorted(samples_ms)
    p95_index = min(len(ordered) - 1, int(len(ordered) * 0.95))
    return {
        "count": len(ordered),
        "min_ms": round(ordered[0], 3),
        "mean_ms": round(statistics.mean(ordered), 3),
        "median_ms": round(statistics.median(ordered), 3),
        "p95_ms": round(ordered[p95_index], 3),
        "max_ms": round(ordered[-1], 3),
    }


def run(t_env: TableEnvironment, terms: list[str], repeat: int) -> dict:
    query = build_match_recognize_sql(terms)
    print(f"query={query}")

    timings_ms = []
    match_occurrences = 0
    matches: list[str] = []
    for i in range(repeat):
        start = time.perf_counter()
        rows = list(t_env.sql_query(query).execute().collect())
        timings_ms.append((time.perf_counter() - start) * 1000)
        if i == 0:
            match_occurrences = len(rows)
            matches = sorted({row[0] for row in rows})

    return {
        "approach": "flink match_recognize",
        "matches": matches,
        "match_occurrences": match_occurrences,
        "timing_ms": timing_stats(timings_ms),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--postgres-host", default=os.getenv("POSTGRES_HOST", "localhost"))
    parser.add_argument("--postgres-port", default=os.getenv("POSTGRES_PORT", "5432"))
    parser.add_argument("--postgres-db", default=os.getenv("POSTGRES_DB", "flinkdb"))
    parser.add_argument("--postgres-user", default=os.getenv("POSTGRES_USER", "flinkuser"))
    parser.add_argument(
        "--postgres-password", default=os.getenv("POSTGRES_PASS", "flinkpass")
    )
    parser.add_argument(
        "--query",
        required=True,
        help="DSL query. Use '->' for followed-by and '*'/'?' for wildcards "
        "within a term, e.g. 'Data Preparation -> Feature Transformation'.",
    )
    parser.add_argument(
        "--repeat",
        type=int,
        default=5,
        help="Number of timed executions (default: 5).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    jdbc_url = f"jdbc:postgresql://{args.postgres_host}:{args.postgres_port}/{args.postgres_db}"
    terms = compile_terms(args.query)

    t_env = create_table_env(jdbc_url, args.postgres_user, args.postgres_password)
    result = run(t_env, terms, args.repeat)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
