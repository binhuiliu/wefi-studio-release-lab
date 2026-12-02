# Studio Release Lab

Private rehearsal project for our GKE DEV → UAT → PROD workflow. PROD is a lab target using test resources. The Python workflow is a synthetic fixture. Its HTTP operation protocol is provided by the included mock server and has not been verified against live Fineract or dfbm-fbs.

- `project.json` declares the sample assets and promotion order.
- `airflow/dags/native_fineract_batch_v1.py` is a manually triggered Airflow 2.10.5 DAG. Pass `{"business_date":"YYYY-MM-DD"}`.
- `lab/mock_service.py` implements the lab service protocol. Run it separately for each service and target. Provide each instance a target-local `LAB_TOKEN`; bind only the matching service URL and token to the task execution identity.
- `release/manifest.py` hashes the whole Git release tree, including the dependency lock. Keep the generated manifest as separate release evidence. Target preflight checks the immutable source and records the digest of an independently supplied environment configuration. The sample environment files contain only reference names.

For local verification, install `requirements.lock` under Python 3.11 and use a clean `AIRFLOW_HOME` for each case in `tests/run_airflow.py` (`success`, `failed`, `reconciled`). For release verification, use `python release/manifest.py release-v0.1.0`; compare the result in each target with `--expected-manifest` and `--environment-config`.

Read-only Git credentials and target secrets are provisioned separately. Keep all real credentials and customer source files outside this repository.

For GKE preflight, `python lab/render_kubernetes.py dev` renders only the
internal mock services. Use `uat` or `prod` for the other lab targets. Each
fixture expects its own namespace, pre-provisioned Secrets and task Pods in
that namespace labeled `studio-release-lab-worker=<environment>`. Operation
receipts are in memory, so start a fresh test after a mock restart and never
use this fixture to model durable production receipts.
