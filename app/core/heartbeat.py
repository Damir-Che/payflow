"""Признак живости процессов без HTTP: consumer и relay.

Процесс зовёт beat() из рабочего цикла, healthcheck смотрит на возраст отметки:
python -m app.core.heartbeat <предел в секундах>. Зависший цикл отметку не обновит,
хотя сам процесс ещё числится запущенным.
"""

from __future__ import annotations

import sys
import tempfile
import time
from pathlib import Path

HEARTBEAT_FILE = Path(tempfile.gettempdir()) / "payflow-heartbeat"


def beat(path: Path = HEARTBEAT_FILE) -> None:
    path.touch()


def is_alive(max_age_seconds: float, path: Path = HEARTBEAT_FILE) -> bool:
    try:
        modified_at = path.stat().st_mtime
    except FileNotFoundError:
        return False
    return time.time() - modified_at <= max_age_seconds


if __name__ == "__main__":
    sys.exit(0 if is_alive(float(sys.argv[1])) else 1)
