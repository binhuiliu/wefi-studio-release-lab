"""Read environment inputs sampled by Studio before the isolated DAG starts."""

import json
import os


def _samples() -> dict:
    return json.loads(os.environ.get(
        "STUDIO_TRIAL_INPUT_VALUES",
        os.environ.get("STUDIO_TRIAL_POSTGRES_INPUT", "{}"),
    ))


def read_postgres_rows(alias: str) -> dict:
    sampled = _samples()
    if alias not in sampled.get("postgres", {}):
        raise ValueError("This PostgreSQL input was not declared for the DEV draft trial")
    return {
        "configuration": {"revision": sampled["revision"]},
        "rows": sampled["postgres"][alias],
    }


def read_service_response(alias: str) -> dict:
    sampled = _samples()
    if alias not in sampled.get("services", {}):
        raise ValueError("This service input was not declared for the DEV draft trial")
    return {
        "configuration": {"revision": sampled["revision"]},
        "response": sampled["services"][alias],
    }
