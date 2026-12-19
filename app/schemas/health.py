from __future__ import annotations

from typing import Literal

from pydantic import BaseModel


class HealthStatus(BaseModel):
    """Состояние сервиса."""

    status: Literal["ok"]
