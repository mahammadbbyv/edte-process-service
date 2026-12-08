from collections.abc import Iterator
from time import monotonic, sleep

import pytest
from fastapi.testclient import TestClient
from neo4j import GraphDatabase
from neo4j.exceptions import ServiceUnavailable
from testcontainers.core.container import DockerContainer

from src.main import app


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
