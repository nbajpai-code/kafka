"""Release smoke tests for kafka v1.0.0 scripts and metadata."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_release_docs_present() -> None:
    for name in ("README.md", "LICENSE", "CHANGELOG.md", "SECURITY.md"):
        p = ROOT / name
        assert p.is_file() and p.stat().st_size > 0


def test_validator_and_simulator_cli_output_valid_json() -> None:
    for script in ("scripts/validate_kafka_repo.py", "scripts/stream_bench.py"):
        proc = subprocess.run(
            [sys.executable, str(ROOT / script)],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            check=True,
        )
        payload = json.loads(proc.stdout)
        assert isinstance(payload, dict)
