# costql-agent

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/pulsusiq/costql-agent/badge)](https://scorecard.dev/viewer/?uri=github.com/pulsusiq/costql-agent)

Cloud billing agent for PulsusDB CostQL

The agent reads a cloud bill, writes it as FOCUS 1.5 rows and brings them to
PulsusDB, where CostQL answers questions about them. This version reads a Google
Cloud bill, one run at a time.

## A Google Cloud bill

**1. The export.** In Google's billing console, switch on the *detailed usage cost*
export to BigQuery. Google fills a new export over the days that follow.

**2. The login.** The agent uses the credentials that Google's libraries find where
it runs: a service account on Google Cloud, workload identity federation, or a key
file named by `GOOGLE_APPLICATION_CREDENTIALS`. They need two roles:

| Role | On |
|---|---|
| `roles/bigquery.dataViewer` | The export's dataset |
| `roles/bigquery.jobUser` | The project that the statements run in, `job_project` |

The agent follows no redirect, neither of BigQuery nor of the address that a key file
or a federation is logged in at. Only the metadata server of Google Cloud is asked by
Google's library alone.

**3. The source.** Register it once in PulsusDB, with the one billing account that
the export is for. That account cannot be changed later.

```text
POST /api/v1/cost/sources
{"source_id": "gcp-a", "account_scope": ["0A0A0A-0A0A0A-0A0A0A"],
 "expected_coverage": {"datasets": ["CostAndUsage"], "within_hours": 24}}
```

**4. The configuration.**

```yaml
# agent.yaml
pulsusdb: {url: https://pulsus.example.internal, tenant: acme}
sources:
  - id: gcp-a
    provider: gcp
    settings:
      export_table: billing-project.billing.gcp_billing_export_resource_v1_0A0A0A_0A0A0A_0A0A0A
      job_project: billing-project
      location: EU
      billing_account: 0A0A0A-0A0A0A-0A0A0A
      start_day: 2026-12-30
      max_bytes_billed: 50000000000
```

| Setting | Meaning |
|---|---|
| `export_table` | The export's table, `project.dataset.table` |
| `job_project` | The project that the statements run in and are billed to |
| `location` | The dataset's location |
| `billing_account` | The Cloud Billing account. Lines of another one end the run |
| `start_day` | The first whole day of the export, in UTC; see below. Not before 2025-08-02 |
| `max_bytes_billed` | A statement that would read more is refused by BigQuery before it reads |

Beside them, at the top of the file: `state_file` (`state/agent.json`), `spool_dir`
(`spool`), `max_rows_per_part` (1,000,000, which is also the most), `poll_timeout`
(`30m`), and `username` and `password_file` under `pulsusdb`.

**5. Where a source begins.** `start_day` is the first UTC day of which the export
has every hour:

| The export | `start_day` |
|---|---|
| Was switched on for the first time in a dataset in EU or US: Google fills it from the 1st of the month before | The 2nd of that month |
| Any other | The day after it was switched on |
| Is older, and less is wanted | The 2nd of a month |

It can be moved back later. It cannot be moved forward past days that have been sent.

**6. Check, then run.**

```text
$ costql-agent check --config agent.yaml --source gcp-a
{"source":"gcp-a","first_day":"2026-12-29","lines":8,"start_day":"2026-12-30","newest_export":"2027-01-02T04:35:12.329528Z","read_bytes":41943040,"warnings":[]}
$ costql-agent run --config agent.yaml --once; echo $?
{"source":"gcp-a","result":"ok","published":6,"unchanged":0,"reported_to":"2027-01-02"}
0
```

`check` has BigQuery plan the statements of a run, which reads nothing but shows a
column that is missing or of another type, if BigQuery names the columns of a statement
that it only plans, and then
reads four columns of the export to find its first day. It sends nothing to PulsusDB.
If Google refuses a statement, `detail` is what Google says.

`run --once` sends each day that has new lines, and ends. Have a timer start it every
few hours, but not before the last one has ended. A run that is stopped is gone on
with by the next one.

| `result` | Exit status | |
|---|---|---|
| `ok` | 0 | All is sent |
| `blocked` | 1 | A day is refused, by PulsusDB or by the agent's own checks: `day`, `bill` and `reason` say which. The run stops in front of it, and the next one tries again once the day has new lines |
| `refused` | 1 | Asking again would change nothing: a login, a permission, a setting |
| `retryable` | 2 | No answer, or not in time. The next run goes on |
| `error` | 3 | This machine, or the configuration; `lines_missing`: the export gave fewer new lines of a day than it had counted just before, so the day is not sent, and the next run reads it again |

With more than one source the exit status is the highest. `--source <id>` runs one.

**When the export moves to another dataset**, the agent refuses to go on, since the
new table lacks the days before the move: copy the old table's partitions into the new
one, then move the state file away. Without its state file the agent reads everything
again, and nothing is counted twice. It does the same when `url` or `tenant` is another.

## What the log says

The log is JSON lines on stderr. It holds no value of the bill and no text of Google's
or PulsusDB's answers.

`unknown value` is a value that the agent's tables do not have: the charge is sent with
its whole cost, but may stand under `Other` or as plain usage. The line has the column,
how many there were, and day and bill of the first. Which value it was, the export says:

```sql
SELECT DISTINCT service.description
FROM `billing-project.billing.gcp_billing_export_resource_v1_0A0A0A_0A0A0A_0A0A0A`
WHERE _PARTITIONTIME >= TIMESTAMP('2026-12-29')
  AND DATE(usage_start_time) = '2026-12-30' AND invoice.month = '202612'
```

| `column` in the log | In the statement, in place of `service.description` |
|---|---|
| `service_description` | `service.description` |
| `cost_type` | `cost_type` |
| `usage_unit`, `pricing_unit` | `usage.unit`, `usage.pricing_unit` |
| `adjustment_type` | `adjustment_info.type` |
| `transaction_type` | `transaction_type, invoice.publisher_type` |
| `credits` | `(SELECT STRING_AGG(type) FROM UNNEST(credits))` |

Services can also be asked of PulsusDB, over the charges that its answer covers:

```text
sum by (cloud_service) (sum_over_time(costql:effective{service_category="Other"}[30d]))
```

## What this version leaves out

Every credit stays on the line that it came with, and the fee of a commitment is shown
as usage. Billed and effective cost are exact; discounts, savings and the use of
commitments are not worked out yet.

## A FOCUS file

`costql-agent push` sends one FOCUS 1.5 CSV file under a manifest of your own. With
`--validate-only` PulsusDB checks it and stores nothing. A source that is sent by day
needs `--source-read-at`, the time up to which it was read.

## Tests against a PulsusDB

```text
COSTQL_AGENT_E2E_URL=http://127.0.0.1:8080 go test -tags e2e ./test/e2e/
```

They need a PulsusDB with cost retention set, and make a tenant of their own.
