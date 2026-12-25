from __future__ import annotations

import json
from pathlib import Path

from scripts.validate_kafka_repo import (
    check_avro_backward_compatibility,
    validate_avro_schema,
    validate_repository,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_repo_avro_python_and_json_pass_validation():
    report = validate_repository(REPO_ROOT)
    assert report["avsc_files"] >= 1
    assert report["python_files"] >= 7
    assert report["compose_files"] >= 3
    assert report["error_count"] == 0
    assert report["passed"] is True
    assert len(report["validation_sha256"]) == 64


def test_avro_backward_compatibility_evolution_checks():
    v1 = json.loads(
        (REPO_ROOT / "04-advanced-patterns/schema-registry-avro/order.avsc").read_text(encoding="utf-8")
    )
    assert validate_avro_schema(v1) == []

    # Adding optional field with default is backward compatible
    v2_ok = dict(v1, fields=v1["fields"] + [{"name": "currency", "type": "string", "default": "USD"}])
    assert check_avro_backward_compatibility(v1, v2_ok)["compatible"] is True

    # Adding required field WITHOUT default breaks backward compatibility
    v2_bad = dict(v1, fields=v1["fields"] + [{"name": "region", "type": "string"}])
    res_bad = check_avro_backward_compatibility(v1, v2_bad)
    assert res_bad["compatible"] is False
    assert any("default" in e for e in res_bad["errors"])
