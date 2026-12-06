import json
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from time import monotonic, sleep

import pytest
from fastapi.testclient import TestClient
from neo4j import GraphDatabase
from neo4j.exceptions import ServiceUnavailable
from testcontainers.core.container import DockerContainer

from src.main import app
from src.services.ingest import read_events

pytestmark = pytest.mark.integration
EXAMPLE = Path(__file__).resolve().parents[2] / "examples/events.csv"
PREFIX = "/api/v1/process"


@pytest.fixture
def live_service() -> Iterator[tuple[TestClient, str, str]]:
    password = "ephemeral-test-db"
    container = DockerContainer("neo4j:5.26-community").with_env("NEO4J_AUTH", f"neo4j/{password}")
    with container.with_exposed_ports(7687) as running:
        uri = f"bolt://{running.get_container_host_ip()}:{running.get_exposed_port(7687)}"
        with GraphDatabase.driver(uri, auth=("neo4j", password)) as driver:
            deadline = monotonic() + 120
            while True:
                try:
                    driver.verify_connectivity()
                    break
                except (OSError, ServiceUnavailable):
                    if monotonic() >= deadline:
                        raise
                    sleep(1)
            with driver.session() as session:
                session.run("CREATE (:Actor {urn:'urn:actor:intern_bob', team2:true}), "
                            "(:Resource {urn:'urn:resource:billing_db:table:invoices', name:'Invoice register', team1:true})").consume()
        with pytest.MonkeyPatch.context() as env:
            env.setenv("NEO4J_URI", uri)
            env.setenv("NEO4J_PASSWORD", password)
            with TestClient(app) as client:
                yield client, uri, password


def test_full_workflow(live_service: tuple[TestClient, str, str]) -> None:
    client, uri, password = live_service
    events = [e.model_dump(mode="json") for e in read_events(EXAMPLE)]
    assert client.get("/docs").status_code == 200
    assert len(client.get("/openapi.json").json()["paths"]) == 4
    assert client.post(PREFIX + "/ingest", json=events).json() == {
        "received": 5, "inserted": 5, "duplicates": 0
    }
    assert client.post(PREFIX + "/ingest", json=events).json()["duplicates"] == 5
    trace = client.get(PREFIX + "/traces/tx_9801").json()
    assert [s["action"] for s in trace] == ["READ", "WRITE", "READ"]
    assert [s["urn"] for s in trace] == [f"urn:step:tx_9801:{n}" for n in range(3)]
    assert client.get(PREFIX + "/anomalies/loops").json() == [
        {"trace_id": "tx_9801", "action": "READ", "step_indices": [0, 2]}
    ]
    outliers = client.get(PREFIX + "/metrics/bottlenecks?percentile=95").json()
    assert len(outliers) == 1
    assert outliers[0]["elapsed_ms"] == 1600
    assert outliers[0]["threshold_ms"] == pytest.approx(1444)
    late = dict(events[2], timestamp="2026-11-17T00:00:00Z")
    unrelated = dict(events[0], trace_id="aaa")
    assert client.post(PREFIX + "/ingest", json=[unrelated, late]).status_code == 409
    assert client.get(PREFIX + "/traces/aaa").status_code == 404
    assert client.get(PREFIX + "/traces/missing").status_code == 404
    assert client.get(PREFIX + "/metrics/bottlenecks?percentile=101").status_code == 422
    assert client.post(PREFIX + "/ingest", json=[{"trace_id": "bad"}]).status_code == 422
    with GraphDatabase.driver(uri, auth=("neo4j", password)) as driver, driver.session() as s:
        count = s.run("MATCH (a:ProcessStep)-[r:PRECEDES]->(b:ProcessStep) "
                      "RETURN count(r) AS n, all(x IN collect(a.trace_id=b.trace_id) WHERE x) AS ok").single()
        assert count and count["n"] == 3 and count["ok"]
        link = s.run("MATCH (:Actor {team2:true})-[:PERFORMED]->(:ProcessStep)"
                     "-[:MUTATES]->(:Resource {team1:true}) RETURN count(*) AS n").single()
        assert link and link["n"] == 1


def inspect_writes(actor: str, resource: str) -> list[dict[str, object]]:
    proc = subprocess.run(
        [sys.executable, "-m", "src.cli", "inspect-writes",
         "--actor-urn", actor, "--resource-urn", resource],
        check=True, capture_output=True, text=True,
    )
    return json.loads(proc.stdout)


def test_writes_join_existing_resource_and_role_graph(live_service: tuple[TestClient, str, str]) -> None:
    client, uri, password = live_service
    actor = "urn:actor:intern_bob"
    resource = "urn:resource:billing_db:table:invoices"
    events = [e.model_dump(mode="json") for e in read_events(EXAMPLE)]
    with GraphDatabase.driver(uri, auth=("neo4j", password)) as driver, driver.session() as session:
        seed = (EXAMPLE.parent / "cross-module.cypher").read_text().strip().removesuffix(";")
        session.run(seed).consume()
        replay = session.run(seed).consume().counters
        assert replay.nodes_created == replay.relationships_created == 0
        # The catalogue and role grants already exist when Team 3 imports the log.
        assert client.post(PREFIX + "/ingest", json=events).json()["inserted"] == 5
        assert client.post(PREFIX + "/ingest", json=events).json()["duplicates"] == 5
        result = inspect_writes(actor, resource)
        assert len(result) == 1
        assert result[0] == {
            "actor_urn": actor, "resource_urn": resource, "step_urn": "urn:step:tx_9801:1",
            "trace_id": "tx_9801", "step_index": 1, "action": "WRITE",
            "timestamp": "2026-11-18T12:00:00.040000Z", "system_urn": "urn:system:billing_db",
            "write_grant_roles": ["urn:role:invoice_writer"],
        }
        session.run(
            "MATCH (a:Actor {urn: $actor}), (r:Resource {urn: $resource}), "
            "(writer:Role {urn:'urn:role:invoice_writer'}) "
            "MERGE (direct:Role {urn:'urn:role:direct_writer'}) "
            "MERGE (a)-[:ASSIGNED_TO]->(direct) MERGE (a)-[:ASSIGNED_TO]->(writer) "
            "MERGE (direct)-[:GRANTS {action:'WRITE'}]->(r)", actor=actor, resource=resource
        ).consume()
        result = inspect_writes(actor, resource)
        assert len(result) == 1
        assert result[0]["write_grant_roles"] == ["urn:role:direct_writer", "urn:role:invoice_writer"]
        meta = session.run(
            "MATCH (r:Resource {urn:$urn})-[:PART_OF]->(s:System) "
            "RETURN r.name AS name, r.team1 AS original, s.urn AS system", urn=resource
        ).single(strict=True)
        assert meta.data() == {"name": "Invoice register", "original": True, "system": "urn:system:billing_db"}


def test_writes_survive_missing_or_read_only_grants(live_service: tuple[TestClient, str, str]) -> None:
    client, uri, password = live_service
    actor = "urn:actor:intern_bob"
    resource = "urn:resource:billing_db:table:invoices"
    events = [e.model_dump(mode="json") for e in read_events(EXAMPLE)]
    assert client.post(PREFIX + "/ingest", json=events).status_code == 200
    with GraphDatabase.driver(uri, auth=("neo4j", password)) as driver, driver.session() as session:
        session.run(
            "MATCH (a:Actor {urn:$actor}), (r:Resource {urn:$resource}) "
            "MERGE (reader:Role {urn:'urn:role:reader'}) "
            "MERGE (a)-[:ASSIGNED_TO]->(reader) MERGE (reader)-[:GRANTS {action:'READ'}]->(r)",
            actor=actor, resource=resource,
        ).consume()
    result = inspect_writes(actor, resource)
    assert [(row["step_urn"], row["write_grant_roles"]) for row in result] == [
        ("urn:step:tx_9801:1", [])
    ]
    assert inspect_writes(actor, "urn:resource:billing_db:table:unknown") == []
    assert inspect_writes("urn:actor:unknown", resource) == []
