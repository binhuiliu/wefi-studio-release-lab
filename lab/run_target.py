"""Run the pinned lab DAG once using the target's mock service bindings."""

import json
import os
from datetime import datetime, timezone

from airflow.models import DagBag
from airflow.utils import db
from airflow.utils.state import DagRunState


def main():
    db.initdb()
    stage = os.environ["LAB_TARGET"]
    dagbag = DagBag(dag_folder="/lab/airflow/dags", include_examples=False)
    if dagbag.import_errors:
        raise RuntimeError("Lab DAG could not be parsed")
    run = dagbag.dags["native.fineract_batch"].test(
        execution_date=datetime.fromisoformat(os.environ["LAB_EXECUTION_DATE"]).astimezone(timezone.utc),
        run_conf={"business_date": os.environ["LAB_BUSINESS_DATE"]},
    )
    record = {
        "environment": stage,
        "dag_id": run.dag_id,
        "run_id": run.run_id,
        "state": run.state,
        "commit": os.environ["LAB_COMMIT"],
        "manifest_sha256": os.environ["LAB_MANIFEST_SHA256"],
    }
    print(json.dumps(record, sort_keys=True), flush=True)
    if run.state != DagRunState.SUCCESS:
        raise RuntimeError(f"Lab run failed for {stage}")


if __name__ == "__main__":
    main()
