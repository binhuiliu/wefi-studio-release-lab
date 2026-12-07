"""Read the expected Airflow window and, on success, verify the actual UAT rows."""
import argparse
from datetime import datetime, timedelta
import json
from pathlib import Path
import sys
from tempfile import NamedTemporaryFile

from cutover import GkeTarget

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--kubeconfig", required=True, type=Path)
parser.add_argument("--helm", required=True, type=Path)
parser.add_argument("--chart", required=True, type=Path)
parser.add_argument("--schedule", required=True, type=Path, help="Recorded release Tag, operation and deployed jobs")
parser.add_argument("--window-start", required=True, type=datetime.fromisoformat, help="Logical interval start with UTC offset")
parser.add_argument("--expected", required=True, type=Path, help="Expected risk column and complete ODS/ADS rows as JSON")
parser.add_argument("--manual-run-id", help="Exact Airflow Run ID used by both DAGs for an early manual run")
parser.add_argument("--receipt", type=Path, help="Write the proof only when both DAGs and tables pass")
args = parser.parse_args()
start = args.window_start
if start.utcoffset() != timedelta(0):
    parser.error("--window-start must have a UTC offset of +00:00")

schedule = json.loads(args.schedule.read_text())
jobs = schedule["jobs"]
if set(jobs) != {"studio-1018", "studio-1019"} or len(set(jobs.values())) != 2 or not all(
    isinstance(job, str) and job.isascii() and job.isdecimal() for job in jobs.values()
):
    parser.error("The schedule must identify the customer sync and dbt DAGs")
expected = json.loads(args.expected.read_text())
if type(expected["risk_column"]) is not bool or set(expected["tables"]) != {
    "lab_mysql_customer", "lab_mysql_customer_risk",
}:
    parser.error("The expected JSON must identify both customer tables and the risk column")
end = start + timedelta(days=1)
target = GkeTarget("uat", args.kubeconfig, args.helm, args.chart)
target.guard()

query = """
BEGIN READ ONLY;
WITH selected(asset,job_id) AS (VALUES ('studio-1018', :'sync'), ('studio-1019', :'dbt'))
SELECT json_object_agg(selected.asset, json_build_object(
  'job_id',dag.dag_id, 'paused',dag.is_paused, 'next_create_at',dag.next_dagrun_create_after,
  'active',dag.is_active, 'next_logical_date',dag.next_dagrun,
  'next_interval',json_build_array(dag.next_dagrun_data_interval_start,dag.next_dagrun_data_interval_end),
  'definition',(SELECT json_agg(t->'__var'->>'task_id')
                FROM serialized_dag s
                CROSS JOIN LATERAL json_array_elements(s.data->'dag'->'tasks') AS t
                WHERE s.dag_id=dag.dag_id),
  'runs',COALESCE((SELECT json_agg(json_build_object(
             'state',r.state, 'run_id',r.run_id,
             'interval',json_build_array(r.data_interval_start,r.data_interval_end),
             'tasks',(SELECT json_object_agg(task_id,json_build_object(
                               'state',state,'start',start_date,'end',end_date))
                      FROM task_instance WHERE dag_id=r.dag_id AND run_id=r.run_id)))
           FROM dag_run r WHERE r.dag_id=dag.dag_id
                      AND ((:'manual_run_id' = '' AND r.run_type = 'scheduled')
                           OR (r.run_type = 'manual' AND r.run_id = :'manual_run_id'))
                      AND r.execution_date=CAST(:'window_start' AS timestamptz)), '[]'::json)))
FROM selected JOIN dag ON dag.dag_id=selected.job_id;
ROLLBACK;
"""
output = target.run(target.kube,"-n",target.namespace,"exec","-i","release-lab-airflow-postgres-0",
                    "--","sh","-ec",
                    'PGPASSWORD="$POSTGRES_PASSWORD" exec psql -X -v ON_ERROR_STOP=1 '
                    '-Atq -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"',
                    "read-airflow","-v",f"sync={jobs['studio-1018']}","-v",f"dbt={jobs['studio-1019']}",
                    "-v", f"window_start={start.isoformat()}",
                    "-v", f"manual_run_id={args.manual_run_id or ''}", data=query, timeout=90)
airflow = json.loads(output)
assert set(airflow) == set(jobs)
assert set(airflow["studio-1018"]["definition"]) == {"customer_sync"}
assert set(airflow["studio-1019"]["definition"]) == {
    "release_dbt_project", "_injected_join", f"_injected_wait__{jobs['studio-1018']}__customer_sync",
}
for row in airflow.values():
    runs = row.pop("runs")
    assert len(runs) <= 1
    row.update(runs[0] if runs else {"state": "awaiting"})
    if runs:
        assert [datetime.fromisoformat(t) for t in row["interval"]] == [start, end]
summary = {"tag": schedule["tag"], "operation": schedule["operation"], "airflow": airflow}
if not all(row["state"] == "success" for row in airflow.values()):
    print(json.dumps(summary))
    sys.exit(1 if any(row["state"] == "failed" for row in airflow.values()) else 2)

sync = airflow["studio-1018"]["tasks"]
dbt = airflow["studio-1019"]["tasks"]
assert sync["customer_sync"]["state"] == "success"
assert dbt[f"_injected_wait__{jobs['studio-1018']}__customer_sync"]["state"] == "success"
model = dbt["release_dbt_project"]
assert model["state"] == "success"
assert datetime.fromisoformat(model["start"]) >= datetime.fromisoformat(sync["customer_sync"]["end"])

spark = '''
import json
from pyhive import hive
with hive.Connection(host="studio-spark.studio-qa-compute.svc.cluster.local",port=10000,
                     username="release_lab_probe",auth="NOSASL") as conn:
    cur = conn.cursor()
    result = {}
    for name in ("lab_mysql_customer","lab_mysql_customer_risk"):
        table = "iceberg.release_lab_spark_uat." + name
        cur.execute("DESCRIBE TABLE "+table)
        columns=[n for n,_,_ in cur.fetchall() if n and not n.startswith("#")]
        has_risk="risk_level" in columns
        assert has_risk == evolved, (table, columns)
        risk = "risk_level" if has_risk else "cast(null as string)"
        cur.execute(f"SELECT customer_id,cast(business_date as string),{risk} FROM {table} ORDER BY 2,1")
        result[name] = cur.fetchall()
    print(json.dumps(result))
'''
output = target.run(target.kube, "-n", target.namespace, "exec", "studio-execution-0", "-c", "dp-server", "--",
                    "env", "HOME=/runtime", "python", "-c",
                    f"evolved={expected['risk_column']!r}\n" + spark)
tables = json.loads(output.splitlines()[-1])
for table, rows in expected["tables"].items():
    if tables[table] != rows:
        raise ValueError(f"Unexpected rows in {table}: {tables[table]}")
summary["tables"] = tables
encoded = json.dumps(summary) + "\n"
if args.receipt:
    with NamedTemporaryFile(mode="w", dir=args.receipt.parent, delete=False) as temporary:
        temporary.write(encoded)
    Path(temporary.name).replace(args.receipt)
print(encoded, end="")
