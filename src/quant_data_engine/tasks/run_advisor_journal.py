"""CLI: append one advisor message analysis record to the experiment journal.

Usage:
    python -m quant_data_engine.tasks.run_advisor_journal --json-file record.json
    echo '{...}' | python -m quant_data_engine.tasks.run_advisor_journal --dry-run

Record input keys (all optional except raw_text/answer):
    raw_text, answer, received_at, analyzed_at, evidence, evidence_status, model
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict

from pymongo import MongoClient

from quant_data_engine import get_settings
from quant_data_engine.advisor.journal import (
    build_journal_record,
    write_journal_record,
)


def _load_payload(path: str | None) -> Dict[str, Any]:
    if path:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    return json.loads(sys.stdin.read() or "{}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Advisor message journal writer")
    parser.add_argument("--json-file", default=None, help="Path to JSON record")
    parser.add_argument(
        "--dry-run", action="store_true", help="Build and print record without DB write"
    )
    parser.add_argument("--experiment-db", default="quant_experiment")
    parser.add_argument("--registry-db", default="finance")
    args = parser.parse_args()

    payload = _load_payload(args.json_file)
    record = build_journal_record(
        raw_text=str(payload.get("raw_text") or ""),
        answer=str(payload.get("answer") or ""),
        received_at=payload.get("received_at"),
        evidence=payload.get("evidence"),
        evidence_status=payload.get("evidence_status"),
        model=payload.get("model"),
        symbols=payload.get("symbols"),
    )
    if args.dry_run:
        print(json.dumps(record, ensure_ascii=False, indent=2, default=str))
        return 0

    settings = get_settings()
    client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        result = write_journal_record(
            client,
            record,
            experiment_db=args.experiment_db,
            registry_db=args.registry_db,
        )
        print(json.dumps(result, ensure_ascii=False))
        return 0
    finally:
        client.close()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
