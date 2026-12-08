# EDTE Process Trace Service

This Team 3 service turns event logs into ordered process traces in Neo4j. It exposes three CLI commands and four FastAPI endpoints for loading events, reading traces, spotting repeated actions, and measuring slow transitions.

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

## Trace invoice writes across team modules

After starting the local demo stack, load the synthetic invoice catalogue and role grants,
then import the events. The fixture uses the shared Team 1 and Team 2 URNs and relationships.
Apply it to your local demo database. A shared course database should use the other teams’
own records.

```bash
docker compose exec -T neo4j sh -c 'cypher-shell -u neo4j -p "${NEO4J_AUTH#*/}"' < examples/cross-module.cypher
docker compose exec -T api python -m src.cli ingest-logs --file examples/events.csv
docker compose exec -T api python -m src.cli inspect-writes --actor-urn urn:actor:intern_bob --resource-urn urn:resource:billing_db:table:invoices
```

The read-only query returns one observed write in the sample. Bob wrote to the invoice table at
step 1 of trace `tx_9801`. His assigned `billing_intern` role inherits the `invoice_writer`
role, which grants `WRITE` on that table. The other actor’s write and Bob’s two reads are
excluded. Repeating the seed and import preserves this single result.

Each result includes its step URN, timestamp, action, execution system and the roles granting
`WRITE` on the resource in the current graph. A recorded write can have an empty role list.
Historical permission at execution time and violations of written policy require additional evidence.

## Benchmark the 10,000-event import

With Docker running and the development dependencies installed, run the benchmark on a fresh
Neo4j 5.26 Community container:

```bash
python -m pytest -q -s tests/integration/test_ingest_benchmark.py
```

The input is a deterministic CSV of 100 interleaved traces with 100 events each, written in
reverse timestamp order within each trace. The 15-second target applies to the first
`ingest-logs` CLI invocation, including process startup, schema checks, parsing, sorting and both
5,000-event transaction commits. Container startup, fixture generation, graph verification and
replay are timed separately or excluded. The test reimports the same CSV and checks the graph
after both imports, including 10,000 steps, 9,900 chronological `PRECEDES` links and 30,000
actor, system and resource links.

On 8 December 2026, the initial import took **7.304 seconds** (1,369 events/s) on a
GitHub-hosted Ubuntu runner with Python 3.12. Replay took 1.450 seconds, reported all
10,000 rows as duplicates and inserted zero steps. Both graph checks passed.
[Benchmark run and test output](https://github.com/mahammadbbyv/edte-process-service/actions/runs/48085010454/job/147543040217)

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
