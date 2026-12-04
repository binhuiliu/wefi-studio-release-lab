"""Run one saved draft using the DEV sandbox's private Airflow metadata DB."""

from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path

from airflow.models import DagBag
from airflow.utils import db


def main():
    source = os.environ.pop("DAG_PREVIEW_SOURCE")
    digest = os.environ.pop("DAG_PREVIEW_SHA256")
    dag_id = os.environ.pop("DAG_TRIAL_DAG")
    business_date = date.fromisoformat(os.environ.pop("DAG_TRIAL_DATE")).isoformat()
    if hashlib.sha256(source.encode()).hexdigest() != digest:
        raise ValueError("Draft source digest is invalid")
    source_file = Path("/tmp/draft.py")
    source_file.write_text(source, encoding="utf-8")
    db.initdb()
    bag = DagBag(dag_folder=str(source_file), include_examples=False, safe_mode=False)
    if bag.import_errors or set(bag.dags) != {dag_id}:
        raise ValueError("Airflow could not import the selected draft")
    run = bag.dags[dag_id].test(
        execution_date=datetime.now(timezone.utc),
        run_conf={"business_date": business_date},
    )
    tasks = sorted(run.get_task_instances(), key=lambda task: (task.task_id, task.map_index))
    print(json.dumps({
        "dag_id": dag_id,
        "source_sha256": digest,
        "business_date": business_date,
        "run_id": run.run_id,
        "state": "succeeded" if run.state == "success" else "failed",
        "tasks": [
            {"id": task.task_id, "map_index": task.map_index, "state": task.state}
            for task in tasks[:250]
        ],
        "tasks_truncated": len(tasks) > 250,
    }), flush=True)


if __name__ == "__main__":
    main()
