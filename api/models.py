from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)

from api.database import Base


class LogEntry(Base):
    __tablename__ = "raw_logs_processed"

    id = Column(Integer, primary_key=True)
    event_id = Column(String(64), nullable=False, unique=True)
    timestamp = Column(DateTime, nullable=False)
    service = Column(String(100), nullable=False)
    level = Column(String(20), nullable=False)
    message = Column(Text, nullable=True)
    is_failure = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("FALSE"),
    )

    __table_args__ = (
        Index("idx_logs_service_ts", "service", "timestamp"),
        Index("idx_logs_failure", "is_failure"),
    )


class ServiceHealthMetric(Base):
    __tablename__ = "service_health_metrics"

    id = Column(Integer, primary_key=True)
    window_start = Column(DateTime, nullable=False)
    window_end = Column(DateTime, nullable=False)
    service = Column(String(100), nullable=False)
    total_logs = Column(Integer, nullable=False)
    failure_count = Column(Integer, nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "service",
            "window_start",
            "window_end",
            name="uq_service_metric_window",
        ),
        Index("idx_metrics_service_window", "service", "window_start"),
    )


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"

    id = Column(Integer, primary_key=True)
    dag_run_id = Column(Text, nullable=False, unique=True)
    run_ts = Column(DateTime, nullable=False)
    files_processed = Column(Integer, nullable=True)
    status = Column(String(20), nullable=True)
