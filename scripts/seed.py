#!/usr/bin/env -S uv run python
import argparse
import datetime
import json
import os
import pathlib

import psycopg

NOTEBOOKS_DIR = pathlib.Path("/opt/data")
EPOCH = datetime.datetime(1970, 1, 1)

SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS step (
        id         SERIAL PRIMARY KEY,
        profile_id VARCHAR(64)  NOT NULL,
        position   INT          NOT NULL,
        name       VARCHAR(255) NOT NULL,
        event_time TIMESTAMP    NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS ix_step_profile_id_position ON step (profile_id, position)",
]


def dsn() -> str:
    host = os.environ["POSTGRES_HOST"]
    port = os.environ["POSTGRES_PORT"]
    db = os.environ["POSTGRES_DB"]
    user = os.environ["POSTGRES_USER"]
    password = os.environ["POSTGRES_PASS"]
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def load_notebooks() -> dict[str, list[str]]:
    notebooks = {}
    for path in sorted(NOTEBOOKS_DIR.glob("*.json")):
        data = json.loads(path.read_text())
        notebooks[data["name"]] = [step["name"] for step in data["source"]]
    return notebooks


def rows_for_notebooks(notebooks: dict[str, list[str]]):
    global_offset = 0
    for profile_id, sequence in notebooks.items():
        for position, name in enumerate(sequence):
            event_time = EPOCH + datetime.timedelta(seconds=global_offset + position)
            yield (profile_id, position, name, event_time)
        global_offset += len(sequence)


def load(rows: list[tuple], truncate: bool) -> None:
    with psycopg.connect(dsn()) as conn:
        with conn.cursor() as cur:
            if truncate:
                cur.execute("DROP TABLE IF EXISTS step")
            for statement in SCHEMA_STATEMENTS:
                cur.execute(statement)
            with cur.copy(
                "COPY step (profile_id, position, name, event_time) FROM STDIN"
            ) as copy:
                for row in rows:
                    copy.write_row(row)
        conn.commit()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--truncate", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    notebooks = load_notebooks()
    rows = list(rows_for_notebooks(notebooks))
    load(rows, args.truncate)

    print(f"notebooks={len(notebooks)} steps={len(rows)}")


if __name__ == "__main__":
    main()
