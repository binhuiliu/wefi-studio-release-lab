# Studio Release Lab

Public rehearsal repository for our GKE DEV → UAT → PROD workflow. PROD is a lab target using test resources. The Python workflow is a synthetic fixture. Its HTTP operation protocol is provided by the included mock server and has not been verified against live Fineract or dfbm-fbs.

- `project.json` declares the sample assets and promotion order.
- `airflow/dags/native_fineract_batch_v1.py` is a manually triggered Airflow 2.10.5 DAG. Pass `{"business_date":"YYYY-MM-DD"}`.
- `lab/mock_service.py` implements the lab service protocol. Run it separately for each service and target. Provide each instance a target-local `LAB_TOKEN`; bind only the matching service URL and token to the task execution identity.
- `release/manifest.py` hashes the whole Git release tree, including the dependency lock. Keep the generated manifest as separate release evidence. Target preflight checks the immutable source and records the digest of an independently supplied environment configuration. The sample environment files contain only reference names.

For local verification, install `requirements.lock` under Python 3.11 and use a clean `AIRFLOW_HOME` for each case in `tests/run_airflow.py` (`success`, `failed`, `reconciled`, `retry`). For release verification, use `python release/manifest.py release-v0.1.0`; compare the result in each target with `--expected-manifest` and `--environment-config`.

### Target service probes

The target DP Server reads an operator-managed profile from `STUDIO_RELEASE_SERVICE_PROFILES_FILE`, keyed by Studio project ID, environment ID and service alias. The profile fixes the exact base URL, a read-only GET path and its expected status. A profile can reference a bearer token file mounted read-only. When the Studio resource declares a credential, the profile must match its provider, name, key and version. Store Secret references and tokens in the execution environment. Keep them out of the Git release.

The lab Fineract mock accepts a read-only lookup of a reserved operation ID. Its authenticated response is 404 and the same lookup without credentials returns 401. Both are verified before an authenticated check passes. When the release has no credential binding, a target-managed probe identity can verify reachability. The cutover renderer preserves the dedicated `release-service-profiles` and `release-service-credentials` mounts across Git releases.

The business-date step uses the lab operation protocol by default. To test a versioned business-date service, set `LAB_DFBM_PROTOCOL=snapshot` in the target worker and supply `LAB_DFBM_URL`, `LAB_DFBM_TOKEN`, `LAB_DFBM_SNAPSHOT_PATH`, and `LAB_DFBM_CHANGE_PATH` through environment-local configuration and Secret references. The lookup must return the current version and date. The change must accept the next version and return HTTP 204. Airflow waits for that exact version and date before allowing downstream tasks to run. If the submission outcome is uncertain, check the effective snapshot and the service event log before clearing or rerunning the task. The trigger has no automatic retry.

To use the Apache Fineract job API in a target worker, set `LAB_FINERACT_PROTOCOL=jobs` and supply the target-local `LAB_FINERACT_URL`, `LAB_FINERACT_TENANT`, `LAB_FINERACT_USERNAME`, and `LAB_FINERACT_PASSWORD`. The Fineract account needs to authenticate, read the business date and job history, and submit the named test jobs. Use a test window with no overlapping scheduler or manual runs for the same jobs. The day-end step checks that the current business date precedes the requested increment. Its sensor confirms the next successful job version and the requested date before the DFBM step can run. The remaining job sensors also require the exact next successful run. Reconcile job history before retrying an uncertain submission.

Read-only Git credentials and target secrets are provisioned separately. Keep all real credentials and customer source files outside this repository.

For GKE preflight, `python lab/render_kubernetes.py dev` renders only the
internal mock services. Use the local environment name, such as `sit`, `uat`,
or `prod`, for the other lab targets. Each
fixture expects its own namespace, pre-provisioned Secrets and task Pods in
that namespace labeled `studio-release-lab-worker=<environment>`. Operation
receipts are in memory, so start a fresh test after a mock restart and never
use this fixture to model durable production receipts.

For GKE UAT fault tests, `python lab/render_uat_scenarios.py <uat-runtime-receipt>`
renders four one-shot Jobs pinned to the DAG digest in a completed UAT runtime
receipt. These Jobs use separate Airflow metadata and loopback-only mock
services. The timeout case delays the POST response past the client's read
deadline after persisting the operation. The manual retry case temporarily
hides an accepted receipt, then reruns the failed task instance with the same
Airflow run ID. The harness asserts the number of POSTs for every step.

For a reviewed release, `release/studio_target.py` fetches the stage's
preflight result from Studio and checks the exact PROD promotion approval
before preparing a target plan. It exports immutable DAG and catalog
ConfigMaps plus the Helm generation and orchestration overrides. The full
release manifest must come from the approved Tag and the commit must be
reachable from the fetched `origin/main`. Supply only environment-local
policy, configuration and current Helm values. Keep the Studio session in
a protected file and point the client at the authenticated Studio API.

To prepare a rollback, select the historical approved Tag and repeat target
preflight against the current Helm values. The prior source and catalog
ConfigMap names are reproduced when the environment inputs are identical.
The new activation gets a new generation while retaining all earlier
immutable publications.

Use `release/cutover.py` from the lab checkout for both promotion and rollback.
It pins the GKE context, cluster identity, Studio project and execution
namespace. `--inspect` reads Airflow runs, tasks, schedules and the live
execution generation. A publication without `--apply` checks the approved
Tag and reproduces the live Helm manifest before validating the candidate
render and server-side ConfigMap dry run. The renderer retains the live DP
Server image and Native Worker service bindings. Changes outside the intended
publication fields stop the operation.

For the rehearsal Fineract connection, create a target-local immutable
Kubernetes Secret and label it with `studio-release-lab-project`,
`studio-release-lab-environment` and `studio-release-lab-credential=fineract`.
In Studio, bind the Fineract service to a Secret reference whose provider
is `kubernetes`, key is the token data key, and version is the Kubernetes
object UID. Preflight binds the exact environment configuration revision
and checks ownership, UID, immutability and key presence. Kubernetes
projects the token directly into the Native Worker. The publisher only
records the reference, and confirms the worker can authenticate to the
target mock before resuming dispatch. Rotate the credential by creating a
new immutable Secret and approving the new environment configuration.

For an independent Studio control plane, pass its `--project-id`, production
`--environment-id`, and the release request ID created by the receiving Studio.
Pass `--namespace` when the target runs in a separate rehearsal namespace.
The runner checks the self-owned GKE cluster and requires the execution
namespace to carry matching `studio-release-lab-project` and
`studio-release-lab-environment` labels. Apply these labels after the execution
namespace has been enrolled with the target Studio. The manifest returned
during preflight must carry that environment ID.

Run `python release/cutover.py uat --help` for the required inputs. Preview the
release first. When the target has no direct manual runs being submitted,
repeat with `--apply --journal <new-local-file>`. Studio holds new native
dispatches while earlier dispatches reconcile. Airflow checks active runs,
active task instances and schedules due during the cutover window. After
in-flight work drains, the runner pauses native DAGs owned by the installed
catalog and stages new DAGs as paused before Scheduler can discover them.
An unrelated schedule due during this window still blocks the release.
The runner installs the immutable ConfigMaps, checks the live Helm manifest,
and verifies the catalog and source bytes in Scheduler and Worker plus the
approved release recorded in each serialized native DAG. It then restores
prior pause states for retained DAGs, keeps retired DAGs paused, and leaves
new DAGs paused for explicit activation. Studio resumes after the verification
and read-only mock connectivity checks pass.
Activate and manually trigger the first PROD rehearsal separately.

For a managed intermediate environment, pass its local namespace name and
explicit Studio environment ID. For example, `release/cutover.py sit` uses
`studio-release-lab-sit` by default. Set `environment` to `sit` in the
target configuration, pass `--environment-id`, and supply its approved
`--release-request-id` for manual or API deployment. The namespace must
carry matching project and environment labels. The flow's stage key can
differ from the local namespace name. The runner fetches the approved
preflight and the captured Git snapshot using the environment ID.

When a managed target uses the API deployment policy, pass its
`--release-request-id` and `--deployment-mode api`. The runner uses the
target's approved Git snapshot, stages and registers any Studio workflows,
then requests the cutover using the same plan and operation. Studio checks
the configured deployment window before granting the initial cutover hold.

For the automatic deployment policy, provision the target's assigned Studio
identity and run the same command with `--apply --deployment-mode automatic`
and `--automatic-state-directory <persistent-local-directory>`. Studio selects
the approved request and Tag, so omit `--tag`, `--release-request-id` and
`--journal`. Add `--poll-interval 30` for a resident runner. Use one persistent
state directory per target so restarts can reuse the same operation and journal.

For a managed offline or object-storage request, import the signed package
and approve preflight in Studio. Use the managed request ID and Tag with
the cutover command. It reads deployment files from the target's verified
local package. The Git checkout and `--manifest` are required for Git-based
requests and are optional for package-based requests.

If Helm or post-upgrade verification fails, retain the local journal and
keep new dispatches paused. For automatic deployments, authorize recovery
on the Studio release request. The runner resumes the queued operation
with its recorded generation and migration receipts. If Helm installed the
candidate, the runner verifies its mounts and continues activation. If Helm
settled on the original manifest and values after an atomic rollback, the
runner retries the pinned candidate upgrade. A pending Helm revision or
different manifest, configuration or candidate requires reconciliation.
For other managed deployments, use the original operation journal and
operator account. For an intentional rollback, select the older approved
Tag and manifest with the current environment configuration.

### 跨控制面自动发布的内部 HTTPS

`lab/render_release_peer.py` 为自用 GKE 的 `studio-qa-control` 和
`studio-release-lab-target` 各生成一个 ClusterIP 入口。源控制面开放签名验收回执，
独立目标开放签名 Git 交付凭证。两边只允许对方命名空间的 Studio API Pod 访问各自的 POST 路径。

部署前在相应命名空间准备名为 `studio-release-peer` 的 TLS Secret。证书 SAN
使用 `studio-release-peer.<命名空间>.svc.cluster.local`。在 Studio API 挂载对端
CA 的公开证书，通过 `STUDIO_RELEASE_PEER_CA_BUNDLES` 配置
`{"studio-release-peer.<对端命名空间>.svc.cluster.local:8443":"/挂载目录/ca.crt"}`。
设置目标登记对应的签名交付地址和回执返回地址后，先验证连接使用预期的 CA 和主机名，
再用已审批的演练发布请求验证 Git 接收和回执入库。Git 仓库不保存证书私钥或签名密钥。

```sh
python3 lab/render_release_peer.py studio-release-lab-target --image "$PINNED_STUDIO_WEB_IMAGE"
```

### MySQL 到 Iceberg 的业务演练

`lab/fixtures/mysql_customer_seed.sql` 用于空的演练 MySQL 数据库。导入后，在每个
Studio 环境把 `mysql_customer_source` 绑定到该环境独立的只读 MySQL 连接，
并在连接映射中指定演练数据库。目标 Iceberg 表使用环境的
`rehearsal_spark` 连接和自己的 Catalog／Schema，下游模型由
`release_spark_models` 指向该环境的 dbt 目标。各环境自行配置连接凭据。

选择完整 Git 版本后，预检应确认 MySQL 源表可读，Iceberg 目标的读检查会在
发布阶段 SQL 创建目标后进行。客户同步和风险模型均配置为每日 03:00 UTC。
风险模型等待同一调度区间的 `customer_sync` 成功，最长等待一小时。
在 DEV、UAT 和隔离 PROD 的「项目设置 → 环境资源」为 `studio-1018` 和
`studio-1019` 设置工作流激活覆盖为 `paused`，确认目标配置版本后再接收演练 Tag。
定时验收只在批准的隔离环境中开启。选定 03:00 UTC 时段，读回上游同步与模型批次，
随后恢复两项暂停设置。

已部署 02:00 基线的 UAT 演练先等待 12 月 7 日 02:00 UTC 自然批次完成，
确认 12 月 6 日的双列结果，之后停旧调度并切换。新版本以 12 月 8 日
03:00 UTC 作为首个触发点，读取 12 月 7 日的两条合成源记录。已有演练库只增补该日
源记录，保留 12 月 6 日的历史。新增列对旧记录为 NULL，03:00 新批次的风险等级
必须完整。旧 Tag 回退不删除 risk_level，也不补写历史记录。

每次同步以调度区间起点的 UTC 日期为业务日，按「客户 ID + 业务日」写入 Iceberg。
从空表验证时，可显式运行 2026-12-05 和 2026-12-06 两个区间，再重跑 12 月 5 日。
ODS 和风险模型应各保留四条记录。客户 1 在两个业务日分别为 `HIGH` 和 `MEDIUM`，
12 月 4 日的边界样本不应进入目标表。

已部署 UAT 候选可使用同一条命令核对自然批次与实际结果。调度文件保存部署读回的
`tag`、`operation` 和 `jobs`，其中 `jobs` 以 `studio-1018`、`studio-1019` 为键，
值为两个已部署的 Airflow DAG ID。预期文件的 `risk_column` 为布尔值，
`tables` 以 `lab_mysql_customer` 和 `lab_mysql_customer_risk` 为键，分别列出按
业务日和客户 ID 排序的完整预期行，每行包含客户 ID、业务日和风险级别。

```sh
python release/verify_mysql_customer_window.py \
  --kubeconfig "$LAB_UAT_KUBECONFIG" --helm "$LAB_HELM" --chart "$LAB_EXECUTION_CHART" \
  --schedule "$LAB_UAT_SCHEDULE" --expected "$LAB_UAT_EXPECTED_ROWS" \
  --window-start 2026-12-07T03:00:00+00:00 --receipt "$LAB_UAT_RECEIPT"
```

`--window-start` 指 Airflow 逻辑区间开始时间。示例的自然批次将在次日 03:00 UTC
触发。退出码 2 表示仍等待该区间的批次或终态，退出码 1 表示批次失败或验证错误。
成功时写出包含原操作、两个 DagRun 和两表结果的 JSON 回执。检查过程只读取数据。
若已按相同逻辑区间提前执行，可加 `--manual-run-id` 并传入两条 DAG 共用的实际 Run ID。

### 发布审批演练

使用两个具备演练仓写权限的账号。提交者发起 PR，审核账号确认最终提交。
创建受保护 Tag 时，Studio 核对该审批及合并提交，并读回 Tag 的完整提交和清单摘要。
同一 Tag 重试应指向同一提交并返回同一版本记录。

在 Studio 打开「项目设置 → Git 评审」。有项目开发权限的提交者发起 PR。
绑定个人 GitHub 身份的独立评审者确认 PR 的最终提交后，可评论、请求修改或批准。
评审者只需要读取该 Studio 项目，合并由有项目设置写权限的身份执行，仍须满足
GitHub 的独立批准和必需检查。提交更新后应刷新差异，并重新评审该提交。

一次文档评审可只验证上述权限。完成 PR 后若要继续演练发布，再从合并提交创建
保护 Tag，并分别接收、预检和部署该完整版本。
