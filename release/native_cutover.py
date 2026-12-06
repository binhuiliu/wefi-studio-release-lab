"""Pause Airflow DAGs owned by the installed or incoming Git publication."""

import re


def publication_paths(catalog):
    paths = {}
    for dag_id, entry in catalog.items():
        filename = entry["filename"]
        if (not re.fullmatch(r"native\.[A-Za-z0-9_.-]{1,200}", dag_id)
                or not re.fullmatch(r"[A-Za-z0-9_-]+\.py", filename)):
            raise ValueError("Invalid native publication identity")
        paths[dag_id] = "/runtime/airflow/dags/native/" + filename
    return paths


def candidate_provenance(catalog):
    return {dag_id: {**entry["release"], "source_sha256": entry["sha256"]}
            for dag_id, entry in catalog.items()}


READ_CATALOG = """
import json
from pathlib import Path
print(json.dumps(json.loads(Path('/execution-native-catalog/catalog.json').read_text())))
"""


NATIVE_DAG_CONTROL = """
import json, os
from pathlib import Path
for filename in ("STUDIO_AIRFLOW_ENV_FILE", "STUDIO_AIRFLOW_SETTINGS_FILE"):
    values = json.loads(Path(os.environ[filename]).read_text())
    os.environ.update({key: value for key, value in values.items() if key.startswith("AIRFLOW__")})
from airflow.models import DagModel, DagRun
from airflow.models.serialized_dag import SerializedDagModel
from airflow.utils.session import create_session

with create_session() as db:
    ids = old_paths.keys() | new_paths.keys()
    rows = {row.dag_id: row for row in db.query(DagModel).filter(DagModel.dag_id.in_(ids))
            .order_by(DagModel.dag_id).with_for_update().all()}
    for dag_id, row in rows.items():
        if row.fileloc not in {old_paths.get(dag_id), new_paths.get(dag_id)} or not row.fileloc:
            raise RuntimeError(f"Airflow DAG {dag_id} is owned by a different source file")

    result = None
    if action == "snapshot":
        if old_paths.keys() - rows.keys():
            raise RuntimeError("An installed native DAG is missing from the Airflow registry")
        result = {dag_id: bool(row.is_paused) for dag_id, row in rows.items()}

    elif action == "pause":
        # Airflow's scheduler locks the same rows before creating scheduled DagRuns.
        pending = db.query(DagRun.id).filter(
            DagRun.dag_id.in_(ids), DagRun.state.in_(("queued", "running"))
        ).first()
        if pending is None:
            for dag_id, fileloc in new_paths.items():
                if dag_id not in rows:
                    row = DagModel(dag_id=dag_id, fileloc=fileloc, is_paused=True, is_active=False)
                    db.add(row)
                    rows[dag_id] = row
            for row in rows.values():
                row.is_paused = True
            result = dict.fromkeys(ids, True)

    elif action == "verify":
        serialized = {row.dag_id: row for row in db.query(SerializedDagModel).filter(
            SerializedDagModel.dag_id.in_(new_paths))}
        if all(dag_id in rows and rows[dag_id].is_active and rows[dag_id].is_paused
               and rows[dag_id].fileloc == path and dag_id in serialized
               and serialized[dag_id].fileloc == path
               and serialized[dag_id].dag.params.get("_studio_scheduled_release") == provenance[dag_id]
               for dag_id, path in new_paths.items()):
            result = True

    elif action == "restore":
        if states.keys() - rows.keys():
            raise RuntimeError("A native DAG disappeared before restoring its pause state")
        for dag_id, state in states.items():
            rows[dag_id].is_paused = state
        result = {dag_id: rows[dag_id].is_paused for dag_id in states}
    else:
        raise ValueError("Unknown native DAG cutover action")
print(json.dumps(result))
"""
