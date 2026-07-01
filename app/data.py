"""
Parquet ingestion, deduplication, duration calculation, and at-risk filtering.

Scale design:
- PyArrow filtered scan with predicate pushdown — only row groups containing
  the requested months are read from disk/GCS. The full file is never loaded.
- Only At Risk candidates are materialized into Python objects for duration calc.
- Lookback window is bounded (default 24 months) to cap memory for long histories.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from typing import BinaryIO, Dict, List, Optional, Tuple

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


@dataclass
class AccountAlert:
    account_id: str
    account_name: str
    account_region: Optional[str]
    month: date
    arr: Optional[int]
    renewal_date: Optional[date]
    account_owner: Optional[str]
    duration_months: int
    risk_start_month: date


@dataclass
class IngestResult:
    alerts: List[AccountAlert]
    rows_scanned: int
    duplicate_rows: int


def _months_in_lookback(target_month: date, lookback_months: int) -> List[date]:
    """Return list of date objects for target month + prior lookback_months."""
    months = []
    y, m = target_month.year, target_month.month
    for _ in range(lookback_months + 1):
        months.append(date(y, m, 1))
        m -= 1
        if m == 0:
            m = 12
            y -= 1
    return months


def _prev_month(d: date) -> date:
    if d.month == 1:
        return date(d.year - 1, 12, 1)
    return date(d.year, d.month - 1, 1)


def _compute_duration(
    history: Dict[str, str],  # month_iso -> status
    target_month: date,
) -> Tuple[int, date]:
    """
    Walk backward from target_month counting consecutive At Risk months.
    A gap (missing month) or non-At-Risk status resets the streak.
    Returns (duration_months, risk_start_month).
    """
    duration = 1
    risk_start = target_month
    current = _prev_month(target_month)

    while True:
        status = history.get(current.isoformat())
        if status != "At Risk":
            break
        duration += 1
        risk_start = current
        current = _prev_month(current)

    return duration, risk_start


def load_and_process(
    fileobj: BinaryIO,
    target_month: date,
    arr_threshold: int = 0,
    lookback_months: int = 24,
) -> IngestResult:
    target_iso = target_month.isoformat()
    month_window = _months_in_lookback(target_month, lookback_months)

    # Predicate pushdown: PyArrow only reads row groups that contain months in
    # our window. For a 50GB file this is the difference between reading ~1% of
    # data vs. the whole file.
    # Note: month column is date32 — pass date objects, not strings, to the filter.
    table = pq.read_table(
        fileobj,
        filters=[("month", "in", month_window)],
        columns=[
            "account_id", "account_name", "account_region",
            "month", "status", "renewal_date", "account_owner",
            "arr", "updated_at",
        ],
    )

    rows_scanned = len(table)
    df = table.to_pandas()

    # Normalize month column: date32 comes back as python date objects via pandas;
    # convert to ISO strings for consistent dict keying.
    df["month"] = df["month"].apply(
        lambda d: d.isoformat() if hasattr(d, "isoformat") else str(d)
    )

    # Deduplication: multiple rows per (account_id, month) from late-arriving
    # updates. Keep the row with the latest updated_at.
    df["updated_at"] = pd.to_datetime(df["updated_at"])
    df_sorted = df.sort_values("updated_at", ascending=False)
    df_deduped = df_sorted.drop_duplicates(subset=["account_id", "month"], keep="first")
    duplicate_rows = rows_scanned - len(df_deduped)

    # Filter to At Risk accounts in the target month above ARR threshold
    target_df = df_deduped[df_deduped["month"] == target_iso].copy()
    at_risk = target_df[target_df["status"] == "At Risk"]
    if arr_threshold > 0:
        at_risk = at_risk[at_risk["arr"].fillna(0) >= arr_threshold]

    # Build per-account history lookup for duration calculation
    # Only include accounts that appear at risk in target month to avoid
    # materializing the full history for every account.
    at_risk_ids = set(at_risk["account_id"].tolist())
    history_df = df_deduped[df_deduped["account_id"].isin(at_risk_ids)]
    history_map: Dict[str, Dict[str, str]] = {}
    for _, row in history_df.iterrows():
        acct = row["account_id"]
        if acct not in history_map:
            history_map[acct] = {}
        history_map[acct][row["month"]] = row["status"]

    alerts: List[AccountAlert] = []
    for _, row in at_risk.iterrows():
        acct_id = row["account_id"]
        duration, risk_start = _compute_duration(
            history_map.get(acct_id, {}), target_month
        )

        renewal = row.get("renewal_date")
        if pd.isna(renewal) if renewal is not None else False:
            renewal = None
        elif renewal is not None:
            renewal = pd.to_datetime(renewal).date()

        arr_val = row.get("arr")
        if arr_val is not None and pd.isna(arr_val):
            arr_val = None
        else:
            arr_val = int(arr_val) if arr_val is not None else None

        owner = row.get("account_owner")
        if owner is not None and pd.isna(owner):
            owner = None

        region = row.get("account_region")
        if region is not None and pd.isna(region):
            region = None

        alerts.append(AccountAlert(
            account_id=acct_id,
            account_name=str(row["account_name"]),
            account_region=region,
            month=target_month,
            arr=arr_val,
            renewal_date=renewal,
            account_owner=owner or None,
            duration_months=duration,
            risk_start_month=risk_start,
        ))

    return IngestResult(
        alerts=alerts,
        rows_scanned=rows_scanned,
        duplicate_rows=duplicate_rows,
    )
