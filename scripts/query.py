#!/usr/bin/env -S uv run python
import argparse
import json
import os
import pathlib
import statistics
import time

import psycopg
from py4j.protocol import Py4JJavaError
from pyflink.table import EnvironmentSettings, TableEnvironment

PROJECT_NAME = "scale-test"
MANIFEST_PATH = pathlib.Path("/opt/data.manifest.json")

TIMED_OUT_TIMING = {
    "count": -1,
    "min_ms": -1,
    "mean_ms": -1,
    "median_ms": -1,
    "p95_ms": -1,
    "max_ms": -1,
}


def _is_wildcard_term(term: str) -> bool:
    return "*" in term or "?" in term


def _glob_to_sql_like(term: str) -> str:
    return term.replace("*", "%").replace("?", "_")


def parse_define(define: str) -> list[tuple[str, str]]:
    pairs = []
    for item in define.split(","):
        var, _, value = item.partition("=")
        pairs.append((var.strip(), value.strip()))
    return pairs


def clause_from_pairs(pattern: str, pairs: list[tuple[str, str]]) -> str:
    define_lines = []
    for var, value in pairs:
        if _is_wildcard_term(value):
            define_lines.append(f"{var} AS {var}.name LIKE '{_glob_to_sql_like(value)}'")
        else:
            define_lines.append(f"{var} AS {var}.name = '{value}'")

    first_var = pairs[0][0]
    last_var = pairs[-1][0]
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
WHERE matched_project_id = '{project_id}'"""


def dsn() -> str:
    host = os.environ["POSTGRES_HOST"]
    port = os.environ["POSTGRES_PORT"]
    db = os.environ["POSTGRES_DB"]
    user = os.environ["POSTGRES_USER"]
    password = os.environ["POSTGRES_PASS"]
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def resolve_project_id(project_name: str) -> str:
    with psycopg.connect(dsn()) as conn, conn.cursor() as cur:
        cur.execute("SELECT id::text FROM project WHERE name = %s", (project_name,))
        row = cur.fetchone()
        if row is None:
            raise SystemExit(
                f"Project '{project_name}' not found, run "
                "scripts/benchmark/seed.py in colombus first"
            )
        return row[0]


def resolve_profiles(project_id: str) -> dict[str, str]:
    with psycopg.connect(dsn()) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT id::text, name FROM profile WHERE project_id = %s", (project_id,)
        )
        return dict(cur.fetchall())


def jdbc_url() -> str:
    host = os.environ["POSTGRES_HOST"]
    port = os.environ["POSTGRES_PORT"]
    db = os.environ["POSTGRES_DB"]
    return f"jdbc:postgresql://{host}:{port}/{db}"


def create_table_env() -> TableEnvironment:
    env_settings = EnvironmentSettings.in_batch_mode()
    t_env = TableEnvironment.create(env_settings)
    t_env.get_config().set("table.exec.resource.default-parallelism", "1")
    t_env.execute_sql(f"""
        CREATE TABLE step_events (
            profile_id STRING,
            project_id STRING,
            `position` INT,
            name STRING,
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


def run(
    t_env: TableEnvironment,
    clause: str,
    repeat: int,
    project_id: str,
    profiles: dict[str, str],
    quiet: bool = False,
) -> dict:
    query = build_sql(clause, project_id)
    if not quiet:
        print(f"query:\n{query}\n")

    timings_ms = []
    match_occurrences = 0
    matches: list[dict] = []
    for i in range(repeat):
        start = time.perf_counter()
        try:
            df = t_env.sql_query(query).to_pandas()
        except Py4JJavaError:
            return {
                "approach": "flink match_recognize",
                "matches": [],
                "match_occurrences": -1,
                "timing_ms": TIMED_OUT_TIMING,
                "timed_out": True,
            }
        timings_ms.append((time.perf_counter() - start) * 1000)

        if i == 0:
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
            match_occurrences = sum(len(m["occurrences"]) for m in matches)

    return {
        "approach": "flink match_recognize",
        "matches": matches,
        "match_occurrences": match_occurrences,
        "timing_ms": timing_stats(timings_ms),
    }


def flat_clause(terms: list[str]) -> str:
    var_names = [f"A{i}" for i in range(len(terms))]
    pattern = " ".join(var_names)
    return clause_from_pairs(pattern, list(zip(var_names, terms)))


def sequence_matches(sequence: list[str], terms: list[str]) -> bool:
    span = len(sequence) - len(terms)
    if span < 0:
        return False
    for start in range(span + 1):
        if all(terms[i] == sequence[start + i] for i in range(len(terms))):
            return True
    return False


def build_test_battery(needles: dict[str, list[str]]) -> list[tuple[str, list[str]]]:
    battery = [(f"{name}_exact", terms) for name, terms in needles.items()]
    battery.append(("no_match_6", ["Save Results"] * 6))
    battery.append(("long_10_terms", ["Data Preparation", "Model Evaluation"] * 5))
    return battery


def run_test_mode(repeat: int, quiet: bool = False) -> None:
    manifest = json.loads(MANIFEST_PATH.read_text())
    notebooks = manifest["notebooks"]
    project_id = resolve_project_id(PROJECT_NAME)
    profiles = resolve_profiles(project_id)
    t_env = create_table_env()

    all_correct = True
    for name, terms in build_test_battery(manifest["needles"]):
        expected = sorted(
            profile_name
            for profile_name, profile in notebooks.items()
            if sequence_matches(profile["steps"], terms)
        )
        result = run(t_env, flat_clause(terms), repeat, project_id, profiles, quiet=quiet)
        actual = sorted(m["profile_name"] for m in result["matches"])
        correct = actual == expected
        all_correct = all_correct and correct

        status = "OK" if correct else "MISMATCH"
        print(
            f"[{status}] {name} ({len(terms)} terms) "
            f"expected={len(expected)} actual={len(actual)} "
            f"median_ms={result['timing_ms']['median_ms']}"
        )

    if not all_correct:
        raise SystemExit(1)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--pattern",
        help="Flink CEP PATTERN body.",
    )
    parser.add_argument(
        "--define",
        help="Comma-separated VAR=value pairs naming the variables used in --pattern.",
    )
    parser.add_argument("--project-id", default=None)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--test", action="store_true")
    parser.add_argument("--quiet", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    if args.test:
        run_test_mode(args.repeat, quiet=args.quiet)
        return

    if not args.pattern or not args.define:
        raise SystemExit("pass --pattern and --define, or --test")

    project_id = args.project_id or resolve_project_id(PROJECT_NAME)
    profiles = resolve_profiles(project_id)
    t_env = create_table_env()
    clause = clause_from_pairs(args.pattern, parse_define(args.define))
    result = run(t_env, clause, args.repeat, project_id, profiles, quiet=args.quiet)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
