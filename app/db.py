import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    Column, DateTime, Integer, String, Text, UniqueConstraint, create_engine
)
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from app.config import config


class Base(DeclarativeBase):
    pass


class Run(Base):
    __tablename__ = "runs"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    month = Column(String, nullable=False)
    source_uri = Column(String, nullable=False)
    dry_run = Column(Integer, nullable=False, default=0)  # 0/1 bool
    status = Column(String, nullable=False, default="running")  # running / succeeded / failed
    started_at = Column(DateTime, nullable=False, default=lambda: datetime.now(timezone.utc))
    completed_at = Column(DateTime, nullable=True)

    # Counts populated at completion
    rows_scanned = Column(Integer, nullable=True)
    duplicate_rows = Column(Integer, nullable=True)
    alerts_sent = Column(Integer, nullable=True)
    skipped_replay = Column(Integer, nullable=True)
    failed_deliveries = Column(Integer, nullable=True)
    unknown_region = Column(Integer, nullable=True)

    error = Column(Text, nullable=True)


class AlertOutcome(Base):
    __tablename__ = "alert_outcomes"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    run_id = Column(String, nullable=False)
    account_id = Column(String, nullable=False)
    account_name = Column(String, nullable=True)
    month = Column(String, nullable=False)
    alert_type = Column(String, nullable=False, default="at_risk")
    channel = Column(String, nullable=True)
    status = Column(String, nullable=False)  # sent / skipped_replay / failed / unknown_region
    sent_at = Column(DateTime, nullable=True)
    error = Column(Text, nullable=True)

    __table_args__ = (
        # Enforces idempotency at the DB level — a second insert for the same
        # (account, month, alert_type) raises IntegrityError regardless of
        # app-level checks, making concurrent re-runs safe.
        UniqueConstraint("account_id", "month", "alert_type", name="uq_account_month_alert"),
    )


def make_engine(db_path: str | None = None):
    path = db_path or config.db_path
    engine = create_engine(f"sqlite:///{path}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    return engine


_engine = None
_SessionLocal = None


def get_session() -> Session:
    global _engine, _SessionLocal
    if _engine is None:
        _engine = make_engine()
        _SessionLocal = sessionmaker(bind=_engine, expire_on_commit=False)
    return _SessionLocal()
