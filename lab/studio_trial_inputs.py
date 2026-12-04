"""Read environment inputs sampled by Studio before the isolated DAG starts."""

import json
import os


def read_postgres_rows(alias: str) -> dict:
    sampled = json.loads(os.environ.get("STUDIO_TRIAL_POSTGRES_INPUT", "{}"))
    if alias not in sampled.get("postgres", {}):
        raise ValueError("This PostgreSQL input was not declared for the DEV draft trial")
    return {
        "configuration": {"revision": sampled["revision"]},
        "rows": sampled["postgres"][alias],
    }
