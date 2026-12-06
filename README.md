# EDTE Process Trace Service

This Team 3 service turns event logs into ordered process traces in Neo4j. It exposes two CLI commands and four FastAPI endpoints for loading events, reading traces, spotting repeated actions, and measuring slow transitions.

## Run the five-event demo

Use Bash for the commands below. You need Docker with the Compose v2 plugin, Git, and curl. Run the commands from the repository root. Start with an empty local database if you want the exact counts below.

```bash
read -r -s -p 'Choose a Neo4j password (at least 8 characters): ' NEO4J_PASSWORD
printf '\n'
export NEO4J_PASSWORD
docker compose up --build -d
docker compose ps
curl --fail --silent --show-error --retry 10 --retry-connrefused \
  http://127.0.0.1:8000/openapi.json >/dev/null
```

Open [the interactive API docs](http://127.0.0.1:8000/docs) once the API is ready. Both the API and Neo4j ports are bound to localhost.

### Import and inspect the sample

```bash
docker compose exec -T api python -m src.cli ingest-logs --file examples/events.csv
docker compose exec -T api python -m src.cli ingest-logs --file examples/events.csv
docker compose exec -T api python -m src.cli inspect-trace --trace-id tx_9801
```

The first import prints `received=5 inserted=5 duplicates=0`. The second prints `received=5 inserted=0 duplicates=5`. Trace `tx_9801` has three steps, in the order `READ → WRITE → READ`, even though the CSV is out of timestamp order.

### Read traces and findings over HTTP

```bash
base=http://127.0.0.1:8000/api/v1/process
curl -fsS "$base/traces/tx_9801"
curl -fsS "$base/anomalies/loops"
curl -fsS "$base/metrics/bottlenecks?percentile=95"
```

- The trace returns step indices 0, 1, and 2. The loop result reports `READ` at indices 0 and 2.
- The bottleneck result includes the 1,600 ms gap between steps 1 and 2 of `tx_9801`. This measures elapsed time between event timestamps, not the action's reported duration.
- To ingest over HTTP instead, use `POST /api/v1/process/ingest` with a JSON array of events. Each event uses the seven fields in the [sample CSV header](examples/events.csv). Send JSON, not the CSV file itself.

Stop the demo with `docker compose down`. The Neo4j volume is preserved, so an import after restarting can report duplicates.

## Run the checks

Use Python 3.11 or newer in a virtual environment. The integration tests also require a running Docker daemon.

```bash
python -m pip install -e '.[dev]'
ruff check src tests
mypy src
python -m pytest -q -m 'not integration'
python -m pytest -q
```

The live workflow test in [`tests/integration/test_service.py`](tests/integration/test_service.py) uses a fresh Neo4j container to verify deduplication, trace order, repeated actions, and bottleneck output.
