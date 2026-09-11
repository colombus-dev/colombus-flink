#!/usr/bin/env -S uv run python
import argparse
import datetime
import json
import os
import pathlib

import psycopg

SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS step (
        id            SERIAL PRIMARY KEY,
        profile_id    VARCHAR(64)  NOT NULL,
        step_position INT          NOT NULL,
        name          VARCHAR(255) NOT NULL,
        event_time    TIMESTAMP    NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS ix_step_profile_id_position ON step (profile_id, step_position)",
]

EPOCH = datetime.datetime(1970, 1, 1)


def default_dsn() -> str:
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "flinkdb")
    user = os.getenv("POSTGRES_USER", "flinkuser")
    password = os.getenv("POSTGRES_PASS", "flinkpass")
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def default_profiles_dir() -> pathlib.Path:
    env_path = os.getenv("PROFILES_DIR")
    if env_path:
        return pathlib.Path(env_path)
    docker_path = pathlib.Path("/opt/data")
    if docker_path.is_dir():
        return docker_path
    return pathlib.Path(__file__).resolve().parent.parent.parent.parent / "data" / "profiles_unified"


def load_profiles(profiles_dir: pathlib.Path) -> dict[str, list[str]]:
    profiles = {}
    for path in sorted(profiles_dir.glob("*.json")):
        with open(path) as f:
            data = json.load(f)
        profile_id = data.get("name") or path.stem
        profiles[profile_id] = [se["name"] for se in data.get("source", [])]
    return profiles


def rows_for_profiles(profiles: dict[str, list[str]]):
    global_offset = 0
    for profile_id, sequence in profiles.items():
        for position, name in enumerate(sequence):
            event_time = EPOCH + datetime.timedelta(seconds=global_offset + position)
            yield (profile_id, position, name, event_time)
        global_offset += len(sequence)


def reset_schema(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS step")
            for statement in SCHEMA_STATEMENTS:
                cur.execute(statement)
        conn.commit()


def load(dsn: str, rows: list[tuple], truncate: bool) -> None:
    if truncate:
        reset_schema(dsn)
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            with cur.copy(
                "COPY step (profile_id, step_position, name, event_time) FROM STDIN"
            ) as copy:
                for row in rows:
                    copy.write_row(row)
        conn.commit()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--dsn", default=default_dsn()
    )
    parser.add_argument(
        "--profiles-dir",
        type=pathlib.Path,
        default=default_profiles_dir(),
        help="Directory of profile JSON files to load.",
    )
    parser.add_argument(
        "--truncate",
        action="store_true",
        help="Drop and recreate the step table before loading.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)

    profiles = load_profiles(args.profiles_dir)
    rows = list(rows_for_profiles(profiles))
    load(args.dsn, rows, args.truncate)

    print(f"Loaded {len(rows)} rows across {len(profiles)} notebooks from {args.profiles_dir}.")
    for profile_id, sequence in profiles.items():
        print(f"  {profile_id}: {len(sequence)} steps")


if __name__ == "__main__":
    main()
