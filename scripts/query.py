#!/usr/bin/env -S uv run python
import argparse
import json
import pathlib
import statistics

from pyflink.table import TableEnvironment

import api.flink_engine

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
            like_value = api.flink_engine.sql_literal(_glob_to_sql_like(value))
            define_lines.append(f"{var} AS {var}.name LIKE {like_value}")
        else:
            define_lines.append(
                f"{var} AS {var}.name = {api.flink_engine.sql_literal(value)}"
            )

    return api.flink_engine.build_clause(pattern, define_lines)


def flat_clause(terms: list[str]) -> str:
    var_names = [f"A{i}" for i in range(len(terms))]
    pattern = " ".join(var_names)
    return clause_from_pairs(pattern, list(zip(var_names, terms)))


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


def run_repeated(
    t_env: TableEnvironment,
    clause: str,
    repeat: int,
    project_id: str,
    profiles: dict[str, str],
    quiet: bool = False,
) -> dict:
    if not quiet:
        print(f"query:\n{api.flink_engine.build_sql(clause, project_id)}\n")

    timings_ms = []
    result = {"matches": [], "match_occurrences": 0}
    for _ in range(repeat):
        result = api.flink_engine.run(t_env, clause, project_id, profiles)
        if result.get("failed"):
            return {
                "approach": "flink match_recognize",
                "matches": [],
                "match_occurrences": -1,
                "timing_ms": TIMED_OUT_TIMING,
                "failed": True,
                "error": result.get("error"),
            }
        timings_ms.append(result["elapsed_ms"])

    return {
        "approach": "flink match_recognize",
        "matches": result["matches"],
        "match_occurrences": result["match_occurrences"],
        "timing_ms": timing_stats(timings_ms),
    }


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
    project_id = api.flink_engine.resolve_project_id(PROJECT_NAME)
    profiles = api.flink_engine.resolve_profiles(project_id)
    t_env = api.flink_engine.create_table_env()

    all_correct = True
    for name, terms in build_test_battery(manifest["needles"]):
        expected = sorted(
            profile_name
            for profile_name, profile in notebooks.items()
            if sequence_matches(profile["steps"], terms)
        )
        result = run_repeated(
            t_env, flat_clause(terms), repeat, project_id, profiles, quiet=quiet
        )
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

    project_id = (
        args.project_id
        if args.project_id is not None
        else api.flink_engine.resolve_project_id(PROJECT_NAME)
    )
    profiles = api.flink_engine.resolve_profiles(project_id)
    t_env = api.flink_engine.create_table_env()
    clause = clause_from_pairs(args.pattern, parse_define(args.define))
    result = run_repeated(
        t_env, clause, args.repeat, project_id, profiles, quiet=args.quiet
    )
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
