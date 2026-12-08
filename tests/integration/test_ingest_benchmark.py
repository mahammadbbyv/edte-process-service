import csv
import subprocess
import sys
from pathlib import Path
from time import perf_counter

import pytest
from fastapi.testclient import TestClient
from neo4j import GraphDatabase, Session

pytestmark = pytest.mark.integration
TRACES = 100
STEPS_PER_TRACE = 100
EVENTS = TRACES * STEPS_PER_TRACE
TARGET_SECONDS = 15


def write_input(path: Path) -> None:
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(("trace_id", "timestamp", "actor_urn", "system_urn", "action",
                         "resource_urn", "duration_ms"))
        for step in reversed(range(STEPS_PER_TRACE)):
            for trace in range(TRACES):
                system = f"db_{trace % 4}"
                writer.writerow((
                    f"benchmark_{trace:03}", f"2026-12-01T10:00:00.{step:03}Z",
                    f"urn:actor:user_{trace % 20}", f"urn:system:{system}",
                    "WRITE" if step % 2 else "READ",
                    f"urn:resource:{system}:table:table_{step % 25}", 1,
                ))


def import_csv(path: Path) -> tuple[str, float]:
    start = perf_counter()
    result = subprocess.run(
        [sys.executable, "-m", "src.cli", "ingest-logs", "--file", str(path)],
        check=True, text=True, capture_output=True,
    )
    return result.stdout.strip(), perf_counter() - start


def verify_graph(session: Session) -> None:
    traces = session.run(
        "MATCH (s:ProcessStep) RETURN s.trace_id AS trace, count(*) AS steps"
    )
    assert {row["trace"]: row["steps"] for row in traces} == {
        f"benchmark_{trace:03}": STEPS_PER_TRACE for trace in range(TRACES)
    }
    counts = session.run("MATCH ()-[r]->() RETURN type(r) AS kind, count(*) AS n")
    assert {row["kind"]: row["n"] for row in counts} == {
        "PRECEDES": EVENTS - TRACES, "PERFORMED": EVENTS, "EXECUTES_ON": EVENTS,
        "MUTATES": EVENTS // 2, "ACCESSES": EVENTS // 2,
    }
    invalid = session.run(
        "MATCH (a:ProcessStep)-[:PRECEDES]->(b:ProcessStep) "
        "WHERE a.trace_id <> b.trace_id OR b.step_index <> a.step_index + 1 "
        "OR a.timestamp >= b.timestamp RETURN count(*) AS n"
    ).single(strict=True)
    assert invalid["n"] == 0


def test_ingest_10000_events(live_service: tuple[TestClient, str, str], tmp_path: Path) -> None:
    _, uri, password = live_service
    path = tmp_path / "events.csv"
    write_input(path)
    with GraphDatabase.driver(uri, auth=("neo4j", password)) as driver, driver.session() as session:
        summary, initial = import_csv(path)
        assert summary == f"received={EVENTS} inserted={EVENTS} duplicates=0"
        verify_graph(session)
        summary, replay = import_csv(path)
        assert summary == f"received={EVENTS} inserted=0 duplicates={EVENTS}"
        verify_graph(session)
    print(f"Initial import: {EVENTS} events in {initial:.3f} s ({EVENTS / initial:,.0f} events/s). "
          f"Replay: {replay:.3f} s, {EVENTS} duplicates, 0 inserted. "
          f"Verified {TRACES} traces and {EVENTS - TRACES} chronological PRECEDES links.")
    assert initial < TARGET_SECONDS, f"Initial import took {initial:.3f} s; target <{TARGET_SECONDS} s"
