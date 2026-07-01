import json
import os
from dataclasses import dataclass, field
from typing import Dict, Optional


@dataclass
class Config:
    # Slack
    slack_webhook_base_url: Optional[str] = None  # takes precedence over webhook_url
    slack_webhook_url: Optional[str] = None

    # Region → channel mapping
    region_channel_map: Dict[str, str] = field(default_factory=lambda: {
        "AMER": "amer-risk-alerts",
        "EMEA": "emea-risk-alerts",
        "APAC": "apac-risk-alerts",
    })

    # Alert filtering — default 0 so no accounts are silently dropped;
    # customers raise this once they've calibrated signal quality.
    arr_threshold: int = 0

    # URL prefix for the account details link in each Slack message
    details_base_url: str = "https://app.yourcompany.com/accounts"

    # SQLite database path
    db_path: str = "risk_alerts.db"

    # GCS auth — used by storage.py; if unset, falls back to ADC / Workload Identity
    google_application_credentials: Optional[str] = None

    # Email for unknown-region stub notifications
    unknown_region_email: str = "support@quadsci.ai"

    # Slack retry settings
    slack_max_retries: int = 5
    slack_backoff_base: float = 1.0
    slack_backoff_cap: float = 60.0


def load_config() -> Config:
    region_map_raw = os.getenv("REGION_CHANNEL_MAP")
    if region_map_raw:
        parsed = json.loads(region_map_raw)
        # Accept either {"AMER": "channel"} or {"regions": {"AMER": "channel"}}
        region_channel_map = parsed.get("regions", parsed)
    else:
        region_channel_map = {
            "AMER": "amer-risk-alerts",
            "EMEA": "emea-risk-alerts",
            "APAC": "apac-risk-alerts",
        }

    return Config(
        slack_webhook_base_url=os.getenv("SLACK_WEBHOOK_BASE_URL"),
        slack_webhook_url=os.getenv("SLACK_WEBHOOK_URL"),
        region_channel_map=region_channel_map,
        arr_threshold=int(os.getenv("ARR_THRESHOLD", "0")),
        details_base_url=os.getenv("DETAILS_BASE_URL", "https://app.yourcompany.com/accounts"),
        db_path=os.getenv("DB_PATH", "risk_alerts.db"),
        google_application_credentials=os.getenv("GOOGLE_APPLICATION_CREDENTIALS"),
        unknown_region_email=os.getenv("UNKNOWN_REGION_EMAIL", "support@quadsci.ai"),
        slack_max_retries=int(os.getenv("SLACK_MAX_RETRIES", "5")),
        slack_backoff_base=float(os.getenv("SLACK_BACKOFF_BASE", "1.0")),
        slack_backoff_cap=float(os.getenv("SLACK_BACKOFF_CAP", "60.0")),
    )


# Module-level singleton — imported by all other modules
config = load_config()
