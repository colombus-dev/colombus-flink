# Flink sequence matching benchmark

Runs MATCH_RECOGNIZE pattern queries against the shared colombus_postgresql
`step` table, as the read-only `flink` role.

Seed data from colombus first (not from here):
```
cd submodules/colombus && uv run python scripts/benchmark/seed.py --reset
```

## Usage

```
docker compose -f docker-compose.dev.yml up -d --build pyflink
docker compose -f docker-compose.dev.yml exec pyflink python query.py --test
docker compose -f docker-compose.dev.yml exec pyflink python query.py --pattern "A* B" --define "A=Data Preparation,B=Data Modeling"
```

`--test` runs the correctness/timing battery against
data/notebooks.manifest.json. `--pattern`/`--define` runs one ad-hoc query.

Pattern syntax and limitations: https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/sql/queries/match_recognize/
