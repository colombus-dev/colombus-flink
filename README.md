# Flink sequence matching benchmarks

## Scripts:

- seed.py: loads notebooks into pg
- query.py: runs a search query or runs a test battery

```
docker compose up -d --build pyflink
docker compose exec pyflink python seed.py --truncate
docker compose exec pyflink python query.py --test
```

## Pattern examples:

Here's a list of examples supported. Note that patterns can't end on a quantifier,
so each one below is followed by a trailing step.

```
# zero or more
docker compose exec pyflink python query.py --pattern "A* B" --define "A=Data Preparation,B=Data Modeling"

# one or more
docker compose exec pyflink python query.py --pattern "A+ B" --define "A=Data Preparation,B=Data Modeling"

# optional (zero or one)
docker compose exec pyflink python query.py --pattern "A? B" --define "A=Data Preparation,B=Data Modeling"

# exactly n
docker compose exec pyflink python query.py --pattern "A{3} B" --define "A=Data Preparation,B=Data Modeling"

# n or more
docker compose exec pyflink python query.py --pattern "A{2,} B" --define "A=Data Preparation,B=Data Modeling"

# n to m
docker compose exec pyflink python query.py --pattern "A{2,3} B" --define "A=Data Preparation,B=Data Modeling"

# 0 to m
docker compose exec pyflink python query.py --pattern "A{,3} B" --define "A=Data Preparation,B=Data Modeling"

# NOT SUPPORTED : groups (A B)+, alternation (A | B), PERMUTE, anchors ^ $
```
