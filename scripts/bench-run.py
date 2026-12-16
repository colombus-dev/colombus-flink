#!/usr/bin/env -S uv run python
import csv
import datetime
import json
import os
import pathlib
import random
import statistics
import time
import typing
import urllib.request

import psycopg
import psycopg.sql
import typer

DATA_DIR = pathlib.Path(__file__).resolve().parent.parent / "data"
RUN_ID = f"{datetime.datetime.now():%Y%m%d-%H%M%S}"

VOCAB = [
    "Data Collection",
    "Data Preparation",
    "Data Modeling",
    "Model Evaluation",
    "Model Deployment",
    "Save Results",
]

LONG_CHAIN_TERMS = [
    "Data Collection",
    "Data Preparation",
    "Data Preparation",
    "Data Modeling",
    "Model Evaluation",
    "Data Preparation",
    "Data Modeling",
    "Model Evaluation",
    "Data Modeling",
    "Model Evaluation",
    "Model Deployment",
    "Save Results",
]

NEEDLES: dict[str, list[str]] = {
    "adjacent_model_deploy": ["Data Modeling", "Model Deployment"],
    "gapped_model_deploy": [
        "Data Modeling",
        "Model Evaluation",
        "Model Evaluation",
        "Model Deployment",
    ],
    "triple_prep_run": [
        "Data Preparation",
        "Data Preparation",
        "Data Preparation",
        "Data Modeling",
    ],
    "anchored_start": ["Data Collection", "Data Preparation", "Data Modeling"],
    "modeling_eval_loop": [
        "Data Modeling",
        "Model Evaluation",
        "Data Modeling",
        "Model Evaluation",
        "Data Modeling",
        "Model Evaluation",
    ],
    "long_full_pipeline": LONG_CHAIN_TERMS,
}

NEEDLE_RATE = 0.1
ANCHORED_NEEDLES = {"anchored_start"}
INSTRUCTION_COLUMNS = ["project_id", "profile_id", "step"]


def flat_request(terms: list[str]) -> tuple[dict, str]:
    var_names = [f"A{i}" for i in range(len(terms))]
    filters = {v: {"step": t} for v, t in zip(var_names, terms)}
    return filters, " ".join(var_names)


class Case(typing.TypedDict):
    name: str
    request: tuple[dict, str]


CASES: list[Case] = [
    {
        "name": "short_adjacent",
        "request": flat_request(["Data Modeling", "Model Deployment"]),
    },
    {
        "name": "gap",
        "request": (
            {
                "A": {"step": "Data Modeling"},
                "X": {},
                "B": {"step": "Model Deployment"},
            },
            "A X*? B",
        ),
    },
    {"name": "long_chain", "request": flat_request(LONG_CHAIN_TERMS)},
    {"name": "no_match", "request": flat_request(["Save Results"] * 6)},
]


def assign_needles(num_profiles: int) -> dict[int, str]:
    per_needle = round(num_profiles * NEEDLE_RATE)
    indices = list(range(num_profiles))
    random.shuffle(indices)
    assignment: dict[int, str] = {}
    cursor = 0
    for needle_name in NEEDLES:
        for index in indices[cursor : cursor + per_needle]:
            assignment[index] = needle_name
        cursor += per_needle
    return assignment


def build_sequence(
    min_steps: int, max_steps: int, needle_name: str | None
) -> list[str]:
    sequence = [
        random.choice(VOCAB) for _ in range(random.randint(min_steps, max_steps))
    ]
    if needle_name is None:
        return sequence
    insert_at = (
        0 if needle_name in ANCHORED_NEEDLES else random.randint(0, len(sequence))
    )
    return sequence[:insert_at] + NEEDLES[needle_name] + sequence[insert_at:]


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("BENCH_POSTGRES_HOST", "localhost"),
        port=os.environ.get("BENCH_POSTGRES_PORT", "5433"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASS"],
    )


def copy_rows(
    cursor: psycopg.Cursor, table: str, columns: list[str], rows: list[tuple]
) -> None:
    statement = psycopg.sql.SQL("COPY {} ({}) FROM STDIN").format(
        psycopg.sql.Identifier(table),
        psycopg.sql.SQL(", ").join(map(psycopg.sql.Identifier, columns)),
    )
    with cursor.copy(statement) as copy:
        for row in rows:
            copy.write_row(row)


def seed(
    connection: psycopg.Connection,
    project_name: str,
    num_profiles: int,
    min_steps: int,
    max_steps: int,
) -> int:
    assignment = assign_needles(num_profiles)
    with connection.cursor() as cursor:
        inserted = cursor.execute(
            "INSERT INTO project (name) VALUES (%s) RETURNING id", (project_name,)
        ).fetchone()
        if inserted is None:
            raise RuntimeError("project insert returned no id")
        project_id = inserted[0]
        copy_rows(
            cursor,
            "profile",
            ["project_id", "name"],
            [(project_id, f"profile-{index:05d}") for index in range(num_profiles)],
        )
        profile_ids = {
            name: profile_id
            for profile_id, name in cursor.execute(
                "SELECT id, name FROM profile WHERE project_id = %s", (project_id,)
            )
        }
        rows = [
            (project_id, profile_ids[f"profile-{index:05d}"], step)
            for index in range(num_profiles)
            for step in build_sequence(min_steps, max_steps, assignment.get(index))
        ]
        copy_rows(cursor, "meta_instruction", INSTRUCTION_COLUMNS, rows)
    connection.commit()
    return project_id


def drop_project(connection: psycopg.Connection, project_id: int) -> None:
    with connection.cursor() as cursor:
        cursor.execute("DELETE FROM project WHERE id = %s", (project_id,))
    connection.commit()


def execute(gateway: str, project_id: int, request: tuple[dict, str]) -> list[dict]:
    filters, pattern = request
    body = json.dumps(
        {"project_id": project_id, "filters": filters, "pattern": pattern}
    ).encode()
    http_request = urllib.request.Request(
        f"{gateway}/execute",
        data=body,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(http_request) as response:
        return json.loads(response.read())


def measure(
    gateway: str, project_id: int, request: tuple[dict, str], repeat: int
) -> dict:
    execute(gateway, project_id, request)
    timings = []
    result: list[dict] = []
    for _ in range(repeat):
        start = time.perf_counter()
        result = execute(gateway, project_id, request)
        timings.append((time.perf_counter() - start) * 1000)
    timings.sort()
    return {
        "median_ms": round(statistics.median(timings), 1),
        "p95_ms": round(timings[min(len(timings) - 1, int(len(timings) * 0.95))], 1),
        "matches": len(result),
    }


def main(
    sizes: list[int] = typer.Argument([100, 500, 1000, 5000]),
    repeat: int = 10,
    gateway: str = "http://localhost:8000",
    min_steps: int = 20,
    max_steps: int = 60,
    random_seed: int = 42,
) -> None:
    results_dir = DATA_DIR / f"benchmark-{RUN_ID}"
    results_dir.mkdir(parents=True)
    files = {}
    writers = {}
    for case in CASES:
        files[case["name"]] = open(results_dir / f"{case['name']}.csv", "w", newline="")
        writers[case["name"]] = csv.writer(files[case["name"]])
        writers[case["name"]].writerow(
            ["num_profiles", "flink_median_ms", "flink_matches", "flink_p95_ms"]
        )

    random.seed(random_seed)
    with connect() as connection:
        for num_profiles in sizes:
            print(f"=== num_profiles={num_profiles} ===")
            project_id = seed(
                connection,
                f"bench-{RUN_ID}-{num_profiles}",
                num_profiles,
                min_steps,
                max_steps,
            )
            try:
                for case in CASES:
                    result = measure(gateway, project_id, case["request"], repeat)
                    writers[case["name"]].writerow(
                        [
                            num_profiles,
                            result["median_ms"],
                            result["matches"],
                            result["p95_ms"],
                        ]
                    )
                    files[case["name"]].flush()
                    print(f"  {case['name']}: flink={result['median_ms']}ms")
            finally:
                drop_project(connection, project_id)

    for f in files.values():
        f.close()
    print(f"wrote {results_dir}")


if __name__ == "__main__":
    typer.run(main)
