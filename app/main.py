import logging
import uuid
from datetime import date, datetime, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sqlalchemy.exc import IntegrityError

from app.alerts import build_slack_payload, notify_unknown_region_accounts, route_alert
from app.config import config
from app.data import AccountAlert, load_and_process
from app.db import AlertOutcome, Run, get_session
from app.slack_client import send_slack_message
from app.storage import open_uri

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Risk Alert Service")


# ---------------------------------------------------------------------------
# Request / Response models
# ---------------------------------------------------------------------------

class RunRequest(BaseModel):
    source_uri: str
    month: str   # YYYY-MM-DD, expected to be first of month
    dry_run: bool = False


class RunResponse(BaseModel):
    run_id: str


# ---------------------------------------------------------------------------
# Core pipeline
# ---------------------------------------------------------------------------

def _parse_month(month_str: str) -> date:
    try:
        return date.fromisoformat(month_str)
    except ValueError:
        raise HTTPException(status_code=422, detail=f"Invalid month format: {month_str!r}. Use YYYY-MM-DD.")


def _execute_run(run_id: str, req: RunRequest) -> Run:
    """
    Full pipeline: ingest → deduplicate → compute alerts → send Slack → persist.
    Runs synchronously; the caller blocks until complete.
    """
    target_month = _parse_month(req.month)
    session = get_session()

    # Persist the run record immediately so GET /runs/{id} can return "running"
    run = Run(
        id=run_id,
        month=req.month,
        source_uri=req.source_uri,
        dry_run=int(req.dry_run),
        status="running",
        started_at=datetime.now(timezone.utc),
    )
    session.add(run)
    session.commit()

    try:
        fileobj = open_uri(req.source_uri)
        result = load_and_process(
            fileobj,
            target_month=target_month,
            arr_threshold=config.arr_threshold,
        )
    except Exception as exc:
        run.status = "failed"
        run.error = str(exc)
        run.completed_at = datetime.now(timezone.utc)
        session.commit()
        logger.error("Run %s failed during ingest: %s", run_id, exc)
        return run

    counts = {
        "alerts_sent": 0,
        "skipped_replay": 0,
        "failed_deliveries": 0,
        "unknown_region": 0,
    }

    unknown_region_accounts = []

    for alert in result.alerts:
        channel = route_alert(alert)

        if channel is None:
            # No channel for this region — record as failed, do not send
            counts["unknown_region"] += 1
            unknown_region_accounts.append(alert)
            outcome = AlertOutcome(
                id=str(uuid.uuid4()),
                run_id=run_id,
                account_id=alert.account_id,
                account_name=alert.account_name,
                month=req.month,
                alert_type="at_risk",
                channel=None,
                status="unknown_region",
                error=f"unknown_region: {alert.account_region!r}",
            )
            try:
                session.add(outcome)
                session.commit()
            except IntegrityError:
                session.rollback()
                counts["skipped_replay"] += 1
            continue

        # Check idempotency — UNIQUE constraint is the authoritative guard,
        # but we also check here to avoid an unnecessary Slack call on replay.
        existing = session.query(AlertOutcome).filter_by(
            account_id=alert.account_id,
            month=req.month,
            alert_type="at_risk",
        ).first()

        if existing and existing.status == "sent":
            counts["skipped_replay"] += 1
            logger.info("Skipping replay for %s / %s", alert.account_id, req.month)
            continue

        # Previously failed → retry (we delete the old record and attempt again)
        if existing and existing.status == "failed":
            session.delete(existing)
            session.commit()

        if req.dry_run:
            # Dry run: log but do not send or persist outcome
            logger.info("[dry_run] Would send to #%s: %s", channel, alert.account_id)
            counts["alerts_sent"] += 1
            continue

        payload = build_slack_payload(alert)
        success, error_msg = send_slack_message(channel, payload)

        outcome = AlertOutcome(
            id=str(uuid.uuid4()),
            run_id=run_id,
            account_id=alert.account_id,
            account_name=alert.account_name,
            month=req.month,
            alert_type="at_risk",
            channel=channel,
            status="sent" if success else "failed",
            sent_at=datetime.now(timezone.utc) if success else None,
            error=error_msg,
        )
        try:
            session.add(outcome)
            session.commit()
        except IntegrityError:
            # A concurrent run already inserted this record
            session.rollback()
            counts["skipped_replay"] += 1
            continue

        if success:
            counts["alerts_sent"] += 1
        else:
            counts["failed_deliveries"] += 1
            logger.warning("Failed to deliver alert for %s: %s", alert.account_id, error_msg)

    # Send aggregated unknown-region notification (stub)
    notify_unknown_region_accounts(unknown_region_accounts)

    run.status = "succeeded"
    run.completed_at = datetime.now(timezone.utc)
    run.rows_scanned = result.rows_scanned
    run.duplicate_rows = result.duplicate_rows
    run.alerts_sent = counts["alerts_sent"]
    run.skipped_replay = counts["skipped_replay"]
    run.failed_deliveries = counts["failed_deliveries"]
    run.unknown_region = counts["unknown_region"]
    session.commit()

    return run


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health")
def health():
    return {"ok": True}


@app.post("/runs", response_model=RunResponse)
def create_run(req: RunRequest):
    """
    Execute a full alert run synchronously. Blocks until complete.
    Returns run_id for subsequent GET /runs/{run_id}.

    Production evolution: split into POST /runs (enqueue, return run_id immediately)
    + GET /runs/{id} (poll for status). This avoids HTTP timeout on large files and
    enables fan-out across regions.
    """
    run_id = str(uuid.uuid4())
    _execute_run(run_id, req)
    return RunResponse(run_id=run_id)


@app.get("/runs/{run_id}")
def get_run(run_id: str):
    session = get_session()
    run = session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"Run {run_id!r} not found")

    outcomes = session.query(AlertOutcome).filter_by(run_id=run_id).all()

    sample_sent = [
        {"account_id": o.account_id, "account_name": o.account_name, "channel": o.channel, "sent_at": str(o.sent_at)}
        for o in outcomes if o.status == "sent"
    ][:5]

    sample_failed = [
        {"account_id": o.account_id, "status": o.status, "error": o.error}
        for o in outcomes if o.status in ("failed", "unknown_region")
    ][:5]

    return {
        "run_id": run_id,
        "status": run.status,
        "month": run.month,
        "source_uri": run.source_uri,
        "dry_run": bool(run.dry_run),
        "started_at": str(run.started_at),
        "completed_at": str(run.completed_at),
        "counts": {
            "rows_scanned": run.rows_scanned,
            "duplicate_rows": run.duplicate_rows,
            "alerts_sent": run.alerts_sent,
            "skipped_replay": run.skipped_replay,
            "failed_deliveries": run.failed_deliveries,
            "unknown_region": run.unknown_region,
        },
        "sample_sent": sample_sent,
        "sample_failed": sample_failed,
    }


@app.post("/preview")
def preview(req: RunRequest):
    """
    Compute alerts for the given month and return them without sending to Slack
    or writing alert outcomes. Safe to call repeatedly — no side effects.
    """
    target_month = _parse_month(req.month)

    try:
        fileobj = open_uri(req.source_uri)
        result = load_and_process(
            fileobj,
            target_month=target_month,
            arr_threshold=config.arr_threshold,
        )
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))

    alerts_out = []
    for alert in result.alerts:
        channel = route_alert(alert)
        alerts_out.append({
            "account_id": alert.account_id,
            "account_name": alert.account_name,
            "account_region": alert.account_region,
            "arr": alert.arr,
            "renewal_date": str(alert.renewal_date) if alert.renewal_date else None,
            "account_owner": alert.account_owner,
            "duration_months": alert.duration_months,
            "risk_start_month": str(alert.risk_start_month),
            "channel": channel,
            "would_send": channel is not None,
        })

    return {
        "month": req.month,
        "source_uri": req.source_uri,
        "rows_scanned": result.rows_scanned,
        "duplicate_rows": result.duplicate_rows,
        "alerts": alerts_out,
    }
