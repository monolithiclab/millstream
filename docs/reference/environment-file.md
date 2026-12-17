# Environment file reference

<!-- Generated from the settings by `go test ./internal/cli -run Test_environmentReference -update`. -->

The environment file, `millstream.yaml` by default, says where pipelines run: the store, the artifacts, the
addresses, the tokens. A package holds none of it, so the same package runs on a laptop and on a server. The
[deployment guide](../guides/deployment.md) shows the settings of each setup, and `millstream init environment`
writes a file with the keys commented out at their defaults. A "spec section" below is a section of the
[platform design](../specs/20261014.platform-design.md).

## How a key gets its value

The file is `--env-file`, else `MILLSTREAM_ENV_FILE`, else `./millstream.yaml` when it exists. It is optional, and
read strictly: an unknown or duplicate key is an error. Over the defaults, the last of these that sets a key wins:

1. the environment file;
2. the key's variable, when it is set and not empty;
3. the key's flag, when it has one (`--db` for `store.dsn`).

A path in the file is relative to the file; one in a variable or a flag, to the working directory.

| Type | In the file | In a variable |
| --- | --- | --- |
| string, boolean, integer, number | The value | The same |
| duration | `30s`, `1h30m`, or whole days, `90d` | The same |
| secret source | `{ env: NAME }` or `{ file: path }`, never the secret | The secret itself |
| mapping | A mapping | The whole mapping in YAML flow syntax, replacing the file's: `{ lab: ghcr.io/x }` |

Other variables are not keys of the file: the [CLI reference](cli.md) names those the commands read, and the
[pipeline file reference](pipeline-file.md) those that set a pipeline's variables and secrets.

## Single keys

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `environment` | string | none; example `production` | `MILLSTREAM_ENVIRONMENT` | production or development (spec section 11.2); empty: serve defaults to production, run to development |
| `listen` | string | none; example `127.0.0.1:7070` | `MILLSTREAM_LISTEN` | host:port serve serves the API and the UI on (run: after ui.listen); empty: 127.0.0.1:7070 |
| `registries` | mapping | none; example `{ lab: ghcr.io/monolithiclab/millstream-actions }` | `MILLSTREAM_REGISTRIES` | registry namespace to OCI repository prefix, such as { lab: ghcr.io/monolithiclab/millstream-actions }, or to { repository: \<prefix>, identity: \<regexp>, issuer: \<url> } to run only images under that prefix cosign verifies were signed by that identity (spec section 15.5) |
| `secrets` | mapping | none; example `{ my-pipeline: { apiKey: { env: MY_API_KEY } } }` | `MILLSTREAM_SECRETS` | per pipeline, each secret's source ({ env } or { file }); unset: secrets read MILLSTREAM_SECRET_\<NAME> |
| `prices` | mapping | none; example `{ claude-sonnet-5-5: { inPerMtok: 3, outPerMtok: 15 } }` | `MILLSTREAM_PRICES` | token prices of agent models, by model: { \<model>: { inPerMtok, outPerMtok } } in USD per million tokens |

## `store`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `store.dsn` | string | `sqlite://.millstream/millstream.db` | `MILLSTREAM_STORE_DSN` | sqlite://\<path>, or postgres://[host][:port]/[database][?options] with libpq's PG* variables (PGPASSWORD) for the rest |

## `artifacts`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `artifacts.url` | string | none; example `file://.millstream/artifacts` | `MILLSTREAM_ARTIFACTS_URL` | file://\<dir>, or s3://\<bucket>[/\<prefix>] with the AWS_* variables for credentials, region and endpoint; empty: artifacts beside the SQLite database (else beside .millstream/) |

## `auth`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `auth.token` | secret source | none; example `{ env: MILLSTREAM_AUTH_TOKEN }` | `MILLSTREAM_AUTH_TOKEN` | source of the API's bearer token (at least 32 characters); unset: the API serves loopback clients only |
| `auth.user` | string | `operator` | `MILLSTREAM_AUTH_USER` | who decides the reviews of a token session |

## `tls`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `tls.cert` | string | none; example `/etc/millstream/tls/cert.pem` | `MILLSTREAM_TLS_CERT` | PEM certificate chain serve and run serve HTTPS with; unset: plain HTTP behind a TLS proxy |
| `tls.key` | string | none; example `/etc/millstream/tls/key.pem` | `MILLSTREAM_TLS_KEY` | PEM private key of tls.cert |

## `metrics`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `metrics.public` | boolean | `false` | `MILLSTREAM_METRICS_PUBLIC` | /metrics answers without the token |

## `node`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `node.embedded` | boolean | `true` | `MILLSTREAM_NODE_EMBEDDED` | serve runs a node inside the engine |
| `node.token` | secret source | none; example `{ env: MILLSTREAM_NODE_TOKEN }` | `MILLSTREAM_NODE_TOKEN` | source of the token remote nodes join with (at least 32 characters); unset: no remote nodes |

## `retention`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `retention.events` | duration | none; example `90d` | `MILLSTREAM_RETENTION_EVENTS` | how long events are kept, such as 90d; unset: for ever |
| `retention.transcripts` | duration | none; example `30d` | `MILLSTREAM_RETENTION_TRANSCRIPTS` | how long agent transcripts are kept, such as 30d; unset: for ever |
| `retention.rollups` | duration | none; example `400d` | `MILLSTREAM_RETENTION_ROLLUPS` | how long metric rollups are kept, such as 400d; unset: for ever |
| `retention.every` | duration | `1h` | `MILLSTREAM_RETENTION_EVERY` | how often the engine's retention job runs |

## `lessons`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `lessons.maxTokens` | integer | `2000` | `MILLSTREAM_LESSONS_MAX_TOKENS` | size limit of a lessons file, in approximate tokens |

## `ui`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `ui.baseUrl` | string | `http://127.0.0.1:7070` | `MILLSTREAM_UI_BASE_URL` | where the web UI is reached, for inbox links and the origins a token server accepts |
| `ui.listen` | string | none; example `127.0.0.1:7070` | `MILLSTREAM_UI_LISTEN` | loopback host:port run serves the API and the UI on; unset: listen, else 127.0.0.1:7070 |

## `improve`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `improve.enabled` | boolean | `false` | `MILLSTREAM_IMPROVE_ENABLED` | run the improve pipeline (development only) |
| `improve.harness` | string | none; example `claude-code` | `MILLSTREAM_IMPROVE_HARNESS` | agent harness drafting proposals: claude-code or api |
| `improve.minSeverity` | string | `warning` | `MILLSTREAM_IMPROVE_MIN_SEVERITY` | the least severity of the problems considered: info, warning or error; opportunities (reviewPattern, distillable) start whatever theirs |
| `improve.publish` | string | none; example `patch-file` | `MILLSTREAM_IMPROVE_PUBLISH` | publisher of accepted proposals: apply or patch-file |
| `improve.patchFile.dir` | string | none; example `./patches` | `MILLSTREAM_IMPROVE_PATCH_FILE_DIR` | where the patch-file publisher writes each accepted proposal's patch |
| `improve.budget.dayUsd` | number | none; example `5` | `MILLSTREAM_IMPROVE_BUDGET_DAY_USD` | what backtests may spend a day, in USD; unset: no limit |
| `improve.evidence.sample` | integer | `500` | `MILLSTREAM_IMPROVE_EVIDENCE_SAMPLE` | items an evidence bundle samples |
| `improve.evidence.ttl` | duration | `30d` | `MILLSTREAM_IMPROVE_EVIDENCE_TTL` | how long an evidence bundle lasts |
| `improve.backtest.sample` | integer | `200` | `MILLSTREAM_IMPROVE_BACKTEST_SAMPLE` | past items a backtest replays |
| `improve.validation.timeout` | duration | `30m` | `MILLSTREAM_IMPROVE_VALIDATION_TIMEOUT` | how long a proposal's validation may run |
| `improve.distill.minDeliveries` | integer | `500` | `MILLSTREAM_IMPROVE_DISTILL_MIN_DELIVERIES` | deliveries of an agent step before a distill is proposed |
| `improve.distill.language` | string | `go` | `MILLSTREAM_IMPROVE_DISTILL_LANGUAGE` | language of distilled actions: go, the only one for now |
| `improve.distill.minAgreement` | number | `0.98` | `MILLSTREAM_IMPROVE_DISTILL_MIN_AGREEMENT` | agreement with the agent a distilled action needs, from 0 to 1 |
| `improve.distill.minCoverage` | number | `0.6` | `MILLSTREAM_IMPROVE_DISTILL_MIN_COVERAGE` | share of the holdout a distilled action must answer, from 0 to 1 |
| `improve.distill.auditRate` | number | `0.02` | `MILLSTREAM_IMPROVE_DISTILL_AUDIT_RATE` | share of a distilled step's items also checked by the agent, from 0 (none) to 1; needs the agent's effects to be none |
| `improve.filter.maxFalseDrop` | number | `0.01` | `MILLSTREAM_IMPROVE_FILTER_MAX_FALSE_DROP` | share of past approvals a proposed filter may drop, from 0 to 1 |
| `improve.measure.runs` | integer | `5` | `MILLSTREAM_IMPROVE_MEASURE_RUNS` | fewest settled runs, reaching the judged step, that an applied proposal is measured over before its seven days end |
| `improve.measure.minItems` | integer | `20` | `MILLSTREAM_IMPROVE_MEASURE_MIN_ITEMS` | items to measure after an applied proposal before its seven days end, and on each side for a verdict |

## `runtime`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `runtime.container` | string | `docker` | `MILLSTREAM_RUNTIME_CONTAINER` | container runtime: docker or podman |

## `agents`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `agents.allowUnsandboxed` | boolean | `false` | `MILLSTREAM_AGENTS_ALLOW_UNSANDBOXED` | agents may run without a container sandbox |
| `agents.image` | string | none; example `ghcr.io/org/agent-sandbox@sha256:0000000000000000000000000000000000000000000000000000000000000000` | `MILLSTREAM_AGENTS_IMAGE` | image the agent sandbox runs (CA certificates, the claude CLI for claude-code); unset: no sandbox |
| `agents.linuxBinary` | string | none; example `./millstream-linux-arm64` | `MILLSTREAM_AGENTS_LINUX_BINARY` | Linux build of millstream mounted into the sandbox as the adapter; unset: the running binary, on Linux |

## `engine`

| Key | Type | Default | Variable | Meaning |
| --- | --- | --- | --- | --- |
| `engine.lockCheck` | duration | `5s` | `MILLSTREAM_ENGINE_LOCK_CHECK` | how often an idle engine checks its write connection, and the lock with it |
| `engine.keepalive` | duration | `5s` | `MILLSTREAM_ENGINE_KEEPALIVE` | period of the write connection's TCP keepalives |
