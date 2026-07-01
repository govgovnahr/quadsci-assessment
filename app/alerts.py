"""
Alert formatting, region routing, and unknown-region notification stub.
"""

from __future__ import annotations

import logging
from typing import List, Optional

from app.config import config
from app.data import AccountAlert

logger = logging.getLogger(__name__)


def build_slack_payload(alert: AccountAlert) -> dict:
    renewal = (
        alert.renewal_date.strftime("%Y-%m-%d") if alert.renewal_date else "Unknown"
    )
    arr_display = f"${alert.arr:,}" if alert.arr is not None else "Unknown"
    owner_display = alert.account_owner or "Unknown"
    details_url = f"{config.details_base_url}/{alert.account_id}"

    text = (
        f"🚩 *At Risk: {alert.account_name} ({alert.account_id})*\n"
        f"• Region: {alert.account_region or 'Unknown'}\n"
        f"• At Risk for: {alert.duration_months} month(s) "
        f"(since {alert.risk_start_month.strftime('%Y-%m-%d')})\n"
        f"• ARR: {arr_display}\n"
        f"• Renewal Date: {renewal}\n"
        f"• Owner: {owner_display}\n"
        f"• Details: {details_url}"
    )
    return {"text": text}


def route_alert(alert: AccountAlert) -> Optional[str]:
    """Return the Slack channel for this alert's region, or None if unroutable."""
    region = alert.account_region
    if not region:
        return None
    return config.region_channel_map.get(region)


def notify_unknown_region_accounts(unknown_accounts: List[AccountAlert]) -> None:
    """
    Stub for the aggregated notification sent after a run when accounts could
    not be routed due to a missing or unrecognized region.

    In production this would use an email sender (SendGrid, AWS SES, etc.).
    The interface is intentionally kept clean — replacing the log calls below
    with an API call to the email provider is a one-function change.
    """
    if not unknown_accounts:
        return

    lines = [
        f"  - {a.account_name} ({a.account_id}), region={a.account_region!r}"
        for a in unknown_accounts
    ]
    body = "\n".join(lines)

    logger.warning(
        "[STUB EMAIL] To: %s\n"
        "Subject: Unknown-region accounts skipped in risk alert run\n"
        "Body:\n"
        "The following accounts were At Risk but could not be routed to a Slack "
        "channel because their region is missing or not in the channel map:\n%s\n"
        "(In production: send via SendGrid / SES / SMTP to %s)",
        config.unknown_region_email,
        body,
        config.unknown_region_email,
    )
    # Production replacement:
    # send_email(
    #     to=config.unknown_region_email,
    #     subject="Unknown-region accounts skipped in risk alert run",
    #     body=body,
    # )
