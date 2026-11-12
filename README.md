# Colombus Flink

Flink gateway API and benchmark scripts for Colombus pattern matching, against a shared database.

## Develop

```bash
cp .env.sample.dev .env # then edit .env
docker network create colombus-dev_network  # once
docker compose -f docker-compose.dev.yml up --build flink_gateway
```

## Contributing

```bash
uv run --with pre-commit pre-commit install
```
