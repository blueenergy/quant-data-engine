"""CLI: backfill advisor-message T+1/T+5/T+20 returns and print scorecard.

Default is a dry run; pass ``--write`` to update exp_advisor_messages.
"""

from __future__ import annotations

import argparse
import json

from pymongo import MongoClient

from quant_data_engine import get_settings
from quant_data_engine.advisor.journal import COLLECTION_NAME
from quant_data_engine.advisor.scorecard import backfill_advisor_returns


def main() -> int:
    parser = argparse.ArgumentParser(description="Advisor message scorecard backfill")
    parser.add_argument("--as-of", default=None, help="YYYYMMDD cutoff for horizon dates")
    parser.add_argument(
        "--write", action="store_true", help="Write computed returns back to Mongo"
    )
    parser.add_argument("--experiment-db", default="quant_experiment")
    parser.add_argument("--collection", default=COLLECTION_NAME)
    args = parser.parse_args()

    settings = get_settings()
    client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        exp_db = client[args.experiment_db]
        data_db = client[settings.data_db]
        result = backfill_advisor_returns(
            exp_db, data_db, as_of=args.as_of, write=args.write, collection=args.collection
        )
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
        return 0
    finally:
        client.close()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
