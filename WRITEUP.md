# Risk Alert Service — Design Writeup

## Overview

A production-ready, cloud-deployable Python service that ingests monthly account health data from Parquet, identifies At Risk accounts, computes continuous-risk duration, routes Slack alerts by region, and prevents duplicate sends on replay.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        FastAPI Service                          │
│                                                                 │
│  POST /runs ──────────────────────────────────────────────────┐ │
│  POST /preview ────────────────────────────────────────────┐  │ │
│  GET  /runs/{id} ──────────────────────────────────────┐   │  │ │
│  GET  /health                                          │   │  │ │
└────────────────────────────────────────────────────────│───│──│─┘
                                                         │   │  │
           ┌─────────────────────────────────────────────┘   │  │
           │                                                  │  │
           ▼                                                  │  │
┌──────────────────┐    ┌──────────────┐    ┌─────────────┐  │  │
│  storage.py      │    │  data.py     │    │  db.py      │◄─┘  │
│  open_uri()      │───►│  load_and_  │    │  SQLite     │     │
│                  │    │  process()   │    │  runs +     │◄────┘
│  file://  ───────┤    │              │    │  alert_     │
│  gs://    ───────┤    │  PyArrow     │    │  outcomes   │
│  s3://    ──stub─┤    │  pred. push  │    └─────────────┘
└──────────────────┘    │              │
                        │  deduplicate │    ┌─────────────┐
                        │  duration    │───►│  alerts.py  │
                        └──────────────┘    │  routing +  │
                                            │  formatting │
                                            └──────┬──────┘
                                                   │
                                                   ▼
                                        ┌─────────────────┐
                                        │  slack_client   │
                                        │  exponential    │
                                        │  backoff +      │
                                        │  429 handling   │
                                        └────────┬────────┘
                                                 │
                                    ┌────────────┴────────────┐
                                    │   Slack Webhook          │
                                    │   (real or mock server)  │
                                    └──────────────────────────┘
```

## Sequence Diagram — POST /runs

```
Client          FastAPI         storage     data        alerts      Slack
  │                │               │          │            │           │
  │  POST /runs    │               │          │            │           │
  │───────────────►│               │          │            │           │
  │                │  open_uri()   │          │            │           │
  │                │──────────────►│          │            │           │
  │                │◄──────────────│          │            │           │
  │                │  load_and_process()      │            │           │
  │                │─────────────────────────►│            │           │
  │                │  [PyArrow filtered scan] │            │           │
  │                │  [deduplicate rows]      │            │           │
  │                │  [compute duration]      │            │           │
  │                │◄─────────────────────────│            │           │
  │                │                          │            │           │
  │                │  for each At Risk alert: │            │           │
  │                │─────────────────────────────────────►│           │
  │                │  [route_alert → channel]             │           │
  │                │◄─────────────────────────────────────│           │
  │                │                                       │           │
  │                │  [check DB for existing outcome]      │           │
  │                │  [skip if already sent]               │           │
  │                │                                       │           │
  │                │  send_slack_message(channel, payload)            │
  │                │──────────────────────────────────────────────────►
  │                │  [retry on 429/5xx with backoff]                 │
  │                │◄──────────────────────────────────────────────────
  │                │  [persist outcome to SQLite]          │           │
  │                │                                       │           │
  │                │  [notify_unknown_region_accounts]     │           │
  │                │  [stub email log]                     │           │
  │                │                                       │           │
  │  {run_id}      │                                       │           │
  │◄───────────────│                                       │           │
```

---

## Design Decisions

### Storage abstraction (`open_uri`)

All callers receive a binary file-like object — they never import GCS or S3 clients. Adding a new scheme is a single `elif` in `storage.py`. In GKE/Cloud Run, GCS auth uses Workload Identity automatically; `GOOGLE_APPLICATION_CREDENTIALS` is the local-dev fallback. S3 is a documented stub (commented boto3 call in `_open_s3`) to demonstrate the interface is extensible without shipping untested code.

### PyArrow predicate pushdown

`pq.read_table(filters=[("month", "in", [...])])` pushes the month filter to the Parquet reader. Only row groups that overlap the requested months are read from disk/GCS — the rest are skipped based on min/max statistics in the Parquet footer. For a 50GB file with 24 months of data, a single-month query reads roughly 1/24th of the file. `pd.read_parquet()` would load everything first.

### Deduplication vs. idempotency — two separate concerns

**Deduplication** is a data quality problem: multiple rows per `(account_id, month)` arrive due to late-arriving updates. Resolution: keep the row with the latest `updated_at`. This happens in `data.py` before any business logic runs, and the count is reported in the run result.

**Idempotency** is an operational safety problem: re-running the same month must not send duplicate Slack alerts. Resolution: a UNIQUE constraint on `(account_id, month, alert_type)` in SQLite enforces this at the database level. App-level "check before send" has a race condition under concurrent runs; the DB constraint does not.

### Re-run behavior for previously failed alerts

On re-run, if an outcome exists with `status = "failed"`, the old record is deleted and the alert is retried. Rationale: a failed delivery is unresolved — silence is worse than a potential duplicate. This behavior is documented and can be changed to `skipped_replay` by removing the delete-and-retry block in `main.py`.

### ARR threshold default: 0

The spec says "configurable, explain your default." Zero means alert on all At Risk accounts regardless of ARR. This is the safe default in a churn-prediction context — a missed alert cannot be recovered. Customers raise the threshold once they've calibrated what signal-to-noise ratio works for their team.

### Unknown region handling

No default channel, no silent drop. Accounts with a missing or unrecognized region are recorded as `failed` with reason `unknown_region`, and `notify_unknown_region_accounts()` in `alerts.py` fires a single aggregated stub log after each run. The stub has a clean interface (`send_email(to, subject, body)` comment) so swapping in SendGrid or SES is a one-function change.

### Synchronous `POST /runs`

The spec explicitly requires blocking until complete. The async evolution path (enqueue on `POST /runs`, poll on `GET /runs/{id}`) is documented in the route docstring. That split also enables fan-out: process each region in a separate Cloud Tasks worker and merge results into the run record.

---

## Configuration Reference

| Variable | Required | Default | Description |
|---|---|---|---|
| `SLACK_WEBHOOK_BASE_URL` | one of two | — | Base URL for mock or multi-channel mode. Takes precedence over `SLACK_WEBHOOK_URL`. Posts to `{base}/{channel}`. |
| `SLACK_WEBHOOK_URL` | one of two | — | Single webhook URL for real Slack. |
| `REGION_CHANNEL_MAP` | no | AMER/EMEA/APAC defaults | JSON object mapping region codes to channel names. Accepts `{"AMER": "channel"}` or `{"regions": {"AMER": "channel"}}`. |
| `ARR_THRESHOLD` | no | `0` | Minimum ARR (int) to include in alerts. 0 = alert on all. |
| `DETAILS_BASE_URL` | no | `https://app.yourcompany.com/accounts` | Prefix for account detail URLs in Slack messages. |
| `DB_PATH` | no | `risk_alerts.db` | SQLite file path. |
| `GOOGLE_APPLICATION_CREDENTIALS` | no | — | Path to GCS service account JSON. Omit in GKE/Cloud Run (Workload Identity). |
| `UNKNOWN_REGION_EMAIL` | no | `support@quadsci.ai` | Recipient for unknown-region stub notifications. |
| `SLACK_MAX_RETRIES` | no | `5` | Max Slack delivery attempts per alert. |
| `SLACK_BACKOFF_BASE` | no | `1.0` | Backoff base in seconds: `min(cap, base * 2^attempt) + jitter`. |
| `SLACK_BACKOFF_CAP` | no | `60.0` | Maximum backoff sleep in seconds. |

---

## Running Locally

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Start the mock Slack server (separate terminal)
python3 -m uvicorn mock_slack.server:app --port 9000

# 3. Start the service (separate terminal)
SLACK_WEBHOOK_BASE_URL=http://localhost:9000/slack/webhook \
python3 -m uvicorn app.main:app --reload --port 8000
```

`source_uri` is passed per-request in the POST body — there is no `SOURCE_URI` env var.

---

## Example: POST /preview

**Request:**
```json
POST /preview
{
  "source_uri": "file:///path/to/monthly_account_status.parquet",
  "month": "2026-01-01",
  "dry_run": false
}
```

**Response** (truncated to 2 of 151 alerts):
```json
{
  "month": "2026-01-01",
  "source_uri": "file:///path/to/monthly_account_status.parquet",
  "rows_scanned": 10587,
  "duplicate_rows": 308,
  "alerts": [
    {
      "account_id": "a00636",
      "account_name": "Account 0636",
      "account_region": "EMEA",
      "arr": 10211,
      "renewal_date": "2026-06-01",
      "account_owner": "owner36@example.com",
      "duration_months": 2,
      "risk_start_month": "2025-12-01",
      "channel": "emea-risk-alerts",
      "would_send": true
    },
    {
      "account_id": "a00090",
      "account_name": "Account 0090",
      "account_region": null,
      "arr": 34200,
      "renewal_date": null,
      "account_owner": null,
      "duration_months": 2,
      "risk_start_month": "2025-12-01",
      "channel": null,
      "would_send": false
    }
  ]
}
```

---

## Example: GET /runs/{run_id}

**Response** (from actual test run against `monthly_account_status.parquet`):
```json
{
  "run_id": "6ff03feb-6e69-48f3-8c07-5a9d767d9125",
  "status": "succeeded",
  "month": "2026-01-01",
  "source_uri": "file:///path/to/monthly_account_status.parquet",
  "dry_run": false,
  "started_at": "2026-06-30 17:36:57.041341",
  "completed_at": "2026-06-30 17:37:23.038506",
  "counts": {
    "rows_scanned": 10587,
    "duplicate_rows": 308,
    "alerts_sent": 147,
    "skipped_replay": 0,
    "failed_deliveries": 0,
    "unknown_region": 4
  },
  "sample_sent": [
    {
      "account_id": "a00636",
      "account_name": "Account 0636",
      "channel": "emea-risk-alerts",
      "sent_at": "2026-06-30 17:36:57.090514"
    },
    {
      "account_id": "a00076",
      "account_name": "Account 0076",
      "channel": "apac-risk-alerts",
      "sent_at": "2026-06-30 17:36:57.093204"
    }
  ],
  "sample_failed": [
    {
      "account_id": "a00090",
      "status": "unknown_region",
      "error": "unknown_region: None"
    },
    {
      "account_id": "a00559",
      "status": "unknown_region",
      "error": "unknown_region: None"
    }
  ]
}
```

**Re-run (idempotency check)** — same month, second `POST /runs`:
```json
{
  "counts": {
    "rows_scanned": 10587,
    "duplicate_rows": 308,
    "alerts_sent": 0,
    "skipped_replay": 151,
    "failed_deliveries": 0,
    "unknown_region": 4
  }
}
```

---

## Example Slack Message

```
🚩 *At Risk: Account 0636 (a00636)*
• Region: EMEA
• At Risk for: 2 month(s) (since 2025-12-01)
• ARR: $10,211
• Renewal Date: 2026-06-01
• Owner: owner36@example.com
• Details: https://app.yourcompany.com/accounts/a00636
```

---

## SQLite Schema

```sql
CREATE TABLE runs (
  id TEXT PRIMARY KEY,
  month TEXT NOT NULL,
  source_uri TEXT NOT NULL,
  dry_run INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'running',
  started_at DATETIME NOT NULL,
  completed_at DATETIME,
  rows_scanned INTEGER,
  duplicate_rows INTEGER,
  alerts_sent INTEGER,
  skipped_replay INTEGER,
  failed_deliveries INTEGER,
  unknown_region INTEGER,
  error TEXT
);

CREATE TABLE alert_outcomes (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  account_id TEXT NOT NULL,
  account_name TEXT,
  month TEXT NOT NULL,
  alert_type TEXT NOT NULL DEFAULT 'at_risk',
  channel TEXT,
  status TEXT NOT NULL,    -- sent / skipped_replay / failed / unknown_region
  sent_at DATETIME,
  error TEXT,
  UNIQUE (account_id, month, alert_type)
);
```

---

## Known Limitations & Production Evolution

| Area | Current | Production |
|---|---|---|
| Concurrency | Single-threaded sync | Async `POST /runs` (enqueue) + background worker |
| Persistence | SQLite single file | Postgres for concurrent writes and multi-customer |
| Config | Per-run env vars | Per-customer config in DB or secrets manager |
| Email | Log stub | SendGrid / SES / SMTP |
| Auth | None | API key or mTLS between caller and service |
| Observability | stdlib logging | Structured JSON logs → Cloud Logging / Datadog; counters as metrics |
| S3 | Documented stub | boto3 with IAM role; `_open_s3` uncommented |
