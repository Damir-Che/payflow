from __future__ import annotations

import os
import subprocess
import sys
import time

from app.core.heartbeat import beat, is_alive


def test_fresh_beat_is_alive_and_stale_is_not(tmp_path):
    path = tmp_path / "heartbeat"
    beat(path)
    assert is_alive(30, path)

    minute_ago = time.time() - 60
    os.utime(path, (minute_ago, minute_ago))
    assert not is_alive(30, path)

    beat(path)
    assert is_alive(30, path)


def test_process_that_never_beat_is_not_alive(tmp_path):
    assert not is_alive(30, tmp_path / "missing")


def test_healthcheck_command_reports_through_exit_code(tmp_path):
    def healthcheck() -> int:
        command = [sys.executable, "-m", "app.core.heartbeat", "30"]
        return subprocess.run(command, env={**os.environ, "TMPDIR": str(tmp_path)}, check=False).returncode

    assert healthcheck() == 1
    beat(tmp_path / "payflow-heartbeat")
    assert healthcheck() == 0
