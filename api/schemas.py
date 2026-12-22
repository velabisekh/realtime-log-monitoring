from datetime import datetime
from typing import Optional

from pydantic import BaseModel, ConfigDict


class LogEntryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    timestamp: datetime
    service: str
    level: str
    message: Optional[str] = None
    is_failure: bool


class ServiceHealthOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    window_start: datetime
    window_end: datetime
    service: str
    total_logs: int
    failure_count: int


class ServiceStatus(BaseModel):
    service: str
    status: str
    failure_rate_pct: float
