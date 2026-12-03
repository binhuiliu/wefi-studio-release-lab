"""Read task topology with Airflow without starting the scheduler or running tasks."""

import argparse
import hashlib
import json
from pathlib import Path


def read_graphs(source: Path):
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(source), include_examples=False, safe_mode=False)
    if bag.import_errors:
        failed = sorted(Path(path).name for path in bag.import_errors)
        raise ValueError("Airflow could not import: " + ", ".join(failed))
    if not bag.dags:
        raise ValueError("No Airflow DAGs found")

    return {
        dag_id: {
            "tasks": [
                {
                    "id": task.task_id,
                    "group": task.task_group.group_id,
                    "operator": task.task_type,
                }
                for task in sorted(dag.tasks, key=lambda item: item.task_id)
            ],
            "edges": [
                {"from": task.task_id, "to": downstream}
                for task in sorted(dag.tasks, key=lambda item: item.task_id)
                for downstream in sorted(task.downstream_task_ids)
            ],
        }
        for dag_id, dag in sorted(bag.dags.items())
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", type=Path)
    cli.add_argument("--commit", required=True)
    cli.add_argument("--source-sha256", required=True)
    args = cli.parse_args()
    try:
        actual = hashlib.sha256(args.source.read_bytes()).hexdigest()
        if actual != args.source_sha256:
            raise ValueError("DAG source differs from the selected commit")
        result = {
            "commit": args.commit,
            "source_sha256": actual,
            "graphs": read_graphs(args.source),
        }
    except ValueError as error:
        cli.exit(1, f"{error}\n")
    print(json.dumps(result, sort_keys=True))
