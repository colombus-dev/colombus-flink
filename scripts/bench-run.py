#!/usr/bin/env -S uv run python
import csv
import datetime
import json
import pathlib
import subprocess
import sys

import typer

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
COLOMBUS_DIR = SCRIPTS_DIR.parent.parent / "colombus"
DATA_DIR = SCRIPTS_DIR.parent / "data"
NOTEBOOKS_DIR = DATA_DIR / "notebooks"
RUN_ID = f"{datetime.datetime.now():%Y%m%d-%H%M%S}"
RESULTS_DIR = DATA_DIR / f"benchmark-{RUN_ID}"


def flat_request(terms: list[str]) -> tuple[str, str]:
    var_names = [f"A{i}" for i in range(len(terms))]
    filters = {v: {"step": t} for v, t in zip(var_names, terms)}
    return json.dumps(filters), " ".join(var_names)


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

GAP_FILTERS = {
    "A": {"step": "Data Modeling"},
    "X": {},
    "B": {"step": "Model Deployment"},
}

CASES = [
    {
        "name": "short_adjacent",
        "request": flat_request(["Data Modeling", "Model Deployment"]),
    },
    {"name": "gap", "request": (json.dumps(GAP_FILTERS), "A X*? B")},
    {"name": "long_chain", "request": flat_request(LONG_CHAIN_TERMS)},
    {"name": "no_match", "request": flat_request(["Save Results"] * 6)},
]


def run(cmd: list[str], cwd: pathlib.Path, capture: bool = False) -> str:
    result = subprocess.run(cmd, cwd=cwd, capture_output=capture, text=True)
    if result.returncode != 0:
        if capture:
            sys.stderr.write(result.stderr)
        raise subprocess.CalledProcessError(result.returncode, cmd)
    return result.stdout if capture else ""


def regenerate_notebooks(num_notebooks: int) -> None:
    run(
        [
            sys.executable,
            str(SCRIPTS_DIR / "bench-generate.py"),
            "--out-dir",
            str(NOTEBOOKS_DIR),
            "--num-notebooks",
            str(num_notebooks),
        ],
        cwd=SCRIPTS_DIR,
    )


def seed_colombus(project_name: str) -> int:
    out = run(
        [
            "uv",
            "run",
            "python",
            "scripts/benchmark/seed.py",
            "--project-name",
            project_name,
            "--notebooks-dir",
            str(NOTEBOOKS_DIR),
        ],
        cwd=COLOMBUS_DIR,
        capture=True,
    )
    return int(out.strip().splitlines()[-1])


def query_flink(case: dict, repeat: int, project_id: int) -> dict:
    filters, pattern = case["request"]
    out = run(
        [
            "uv",
            "run",
            "python",
            "scripts/benchmark/query.py",
            filters,
            pattern,
            "--project-id",
            str(project_id),
            "--repeat",
            str(repeat),
        ],
        cwd=COLOMBUS_DIR,
        capture=True,
    )
    return json.loads(out)


def main(
    sizes: list[int] = typer.Argument([100, 500, 1000, 5000]),
    repeat: int = 10,
) -> None:
    RESULTS_DIR.mkdir(parents=True)
    files = {}
    writers = {}
    for case in CASES:
        f = open(RESULTS_DIR / f"{case['name']}.csv", "w", newline="")
        files[case["name"]] = f
        writers[case["name"]] = csv.writer(f)
        writers[case["name"]].writerow(
            ["num_notebooks", "flink_median_ms", "flink_matches", "flink_p95_ms"]
        )

    for num_notebooks in sizes:
        print(f"=== num_notebooks={num_notebooks} ===")
        regenerate_notebooks(num_notebooks)
        project_id = seed_colombus(f"bench-{RUN_ID}-{num_notebooks}")

        for case in CASES:
            result = query_flink(case, repeat, project_id)
            median_ms = result["timing_ms"]["median_ms"]
            writers[case["name"]].writerow(
                [
                    num_notebooks,
                    median_ms,
                    result["match_occurrences"],
                    result["timing_ms"]["p95_ms"],
                ]
            )
            files[case["name"]].flush()
            print(f"  {case['name']}: flink={median_ms}ms")

    for f in files.values():
        f.close()

    print(f"wrote {RESULTS_DIR}")


if __name__ == "__main__":
    typer.run(main)
