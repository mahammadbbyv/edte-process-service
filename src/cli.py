import argparse
import json
from pathlib import Path

from pydantic import TypeAdapter

from src.config import Settings
from src.graph.store import Store
from src.models.domain import ActorURN, ResourceURN
from src.services.ingest import read_events, sorted_batches


def main() -> None:
    parser = argparse.ArgumentParser(description="Load and inspect EDTE transaction traces")
    sub = parser.add_subparsers(dest="command", required=True)
    ingest = sub.add_parser("ingest-logs")
    ingest.add_argument("--file", required=True, type=Path)
    ingest.add_argument("--batch-size", type=int, default=5000)
    inspect = sub.add_parser("inspect-trace")
    inspect.add_argument("--trace-id", required=True)
    writes = sub.add_parser("inspect-writes", help="Find recorded writes and current WRITE grants")
    writes.add_argument("--actor-urn", required=True, type=TypeAdapter[str](ActorURN).validate_python)
    writes.add_argument("--resource-urn", required=True, type=TypeAdapter[str](ResourceURN).validate_python)
    args = parser.parse_args()
    db = Store.connect(Settings())
    try:
        if args.command == "inspect-writes":
            records = db.inspect_writes(args.actor_urn, args.resource_urn)
            print(json.dumps([record.model_dump(mode="json") for record in records], indent=2))
            return
        db.initialize()
        if args.command == "ingest-logs":
            received = inserted = 0
            for batch in sorted_batches(read_events(args.file), args.batch_size):
                summary = db.ingest(batch)
                received += summary.received
                inserted += summary.inserted
            print(f"received={received} inserted={inserted} duplicates={received - inserted}")
        else:
            steps = db.trace(args.trace_id)
            if not steps:
                parser.exit(1, "Trace not found\n")
            for s in steps:
                print(f"{s.step_index}\t{s.stamp()}\t{s.action}\t{s.duration_ms} ms\t{s.actor_urn}")
    except (OSError, ValueError) as exc:
        parser.exit(2, f"{exc}\n")
    finally:
        db.close()


if __name__ == "__main__":
    main()
