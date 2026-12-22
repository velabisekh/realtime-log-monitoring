import os
from datetime import datetime, timedelta
from typing import List, Optional

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Query
from sqlalchemy import func, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from api import models, schemas
from api.database import get_db

load_dotenv()

FAILURE_THRESHOLD = float(os.getenv("FAILURE_THRESHOLD", "5"))

if not 0 <= FAILURE_THRESHOLD <= 100:
    raise ValueError("FAILURE_THRESHOLD must be between 0 and 100")

app = FastAPI(
    title="Real-Time Application Log Monitoring API",
    description="API for application logs, failures, and service health metrics.",
    version="1.0.0",
)


@app.get("/health")
def health_check(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
        return {"status": "ok", "database": "connected"}
    except SQLAlchemyError:
        raise HTTPException(
            status_code=503,
            detail="Database connection unavailable",
        )


@app.get("/logs/failures", response_model=List[schemas.LogEntryOut])
def get_recent_failures(
    limit: int = Query(default=50, ge=1, le=500),
    db: Session = Depends(get_db),
):
    return (
        db.query(models.LogEntry)
        .filter(models.LogEntry.is_failure.is_(True))
        .order_by(models.LogEntry.timestamp.desc())
        .limit(limit)
        .all()
    )


@app.get(
    "/services/{service_name}/health",
    response_model=schemas.ServiceStatus,
)
def get_service_health(
    service_name: str,
    window_minutes: int = Query(default=15, ge=1, le=1440),
    db: Session = Depends(get_db),
):
    cutoff = datetime.utcnow() - timedelta(minutes=window_minutes)

    result = (
        db.query(
            func.sum(models.ServiceHealthMetric.total_logs),
            func.coalesce(
                func.sum(models.ServiceHealthMetric.failure_count), 0
            ),
        )
        .filter(
            models.ServiceHealthMetric.service == service_name,
            models.ServiceHealthMetric.window_start >= cutoff,
        )
        .first()
    )

    total_logs, failure_count = result

    if not total_logs:
        raise HTTPException(
            status_code=404,
            detail="No data for this service in the requested time window",
        )

    failure_rate = round((failure_count / total_logs) * 100, 2)
    status = (
        "DEGRADED"
        if failure_rate > FAILURE_THRESHOLD
        else "HEALTHY"
    )

    return schemas.ServiceStatus(
        service=service_name,
        status=status,
        failure_rate_pct=failure_rate,
    )


@app.get("/metrics", response_model=List[schemas.ServiceHealthOut])
def get_metrics(
    service: Optional[str] = Query(default=None, min_length=1, max_length=100),
    db: Session = Depends(get_db),
):
    query = db.query(models.ServiceHealthMetric)

    if service:
        query = query.filter(models.ServiceHealthMetric.service == service)

    return (
        query.order_by(models.ServiceHealthMetric.window_start.desc())
        .limit(200)
        .all()
    )
