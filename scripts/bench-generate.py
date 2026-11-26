#!/usr/bin/env -S uv run python
import json
import pathlib
import random
import shutil

import typer

VOCAB = [
    "Data Collection",
    "Data Preparation",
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
    "long_full_pipeline": [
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
    ],
    "long_dense_cycle": [
        "Data Collection",
        "Data Preparation",
        "Data Modeling",
        "Model Evaluation",
        "Data Modeling",
        "Model Evaluation",
        "Data Preparation",
        "Data Modeling",
        "Model Evaluation",
        "Data Modeling",
        "Model Evaluation",
        "Model Deployment",
        "Save Results",
    ],
}

DEFAULT_OUT_DIR = pathlib.Path(__file__).resolve().parent.parent / "data" / "notebooks"
NEEDLE_RATE = 0.1
ANCHORED_NEEDLES = {"anchored_start"}


def assign_needles(num_notebooks: int) -> dict[int, str]:
    per_needle = round(num_notebooks * NEEDLE_RATE)
    indices = list(range(num_notebooks))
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
    needle_terms = NEEDLES[needle_name]
    insert_at = (
        0 if needle_name in ANCHORED_NEEDLES else random.randint(0, len(sequence))
    )
    return sequence[:insert_at] + needle_terms + sequence[insert_at:]


def main(
    out_dir: pathlib.Path = DEFAULT_OUT_DIR,
    num_notebooks: int = 1000,
    min_steps: int = 20,
    max_steps: int = 60,
    seed: int = 42,
) -> None:
    random.seed(seed)

    shutil.rmtree(out_dir, ignore_errors=True)
    out_dir.mkdir(parents=True)

    needle_assignment = assign_needles(num_notebooks)
    for index in range(num_notebooks):
        sequence = build_sequence(min_steps, max_steps, needle_assignment.get(index))
        name = f"notebook-{index:05d}"
        notebook = {"name": name, "source": [{"name": step} for step in sequence]}
        (out_dir / f"{name}.json").write_text(json.dumps(notebook, indent=2))

    print(f"notebooks={num_notebooks} out_dir={out_dir}")


if __name__ == "__main__":
    typer.run(main)
