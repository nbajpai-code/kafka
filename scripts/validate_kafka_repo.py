#!/usr/bin/env python3
"""
Avro Schema Validator, Backward-Compatibility Checker & Kafka Repo Auditor (v1.0.0).

Zero extra dependencies (Python stdlib only):
- Validates Avro .avsc record definitions (name, namespace, fields, types)
- Checks Avro schema evolution backward compatibility (new fields require defaults;
  existing field types cannot break readers)
- Compiles all Python examples via AST parsing and validates JSON configs
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
from pathlib import Path
import sys
from typing import Any, Dict, List, Sequence

AVRO_PRIMITIVES = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}


def _is_valid_avro_type(t: Any) -> bool:
    if isinstance(t, str):
        return t in AVRO_PRIMITIVES or "." in t
    if isinstance(t, list):
        return len(t) > 0 and all(_is_valid_avro_type(item) for item in t)
    if isinstance(t, dict):
        return "type" in t
    return False


def validate_avro_schema(schema: Dict[str, Any], *, filename: str = "<memory>") -> List[str]:
    """Validate an Avro record schema dictionary."""
    errors: List[str] = []
    if schema.get("type") != "record":
        errors.append(f"{filename}: top-level 'type' must be 'record'.")
    if not schema.get("name"):
        errors.append(f"{filename}: missing record 'name'.")
    if not schema.get("namespace"):
        errors.append(f"{filename}: missing record 'namespace'.")
    fields = schema.get("fields")
    if not isinstance(fields, list) or not fields:
        errors.append(f"{filename}: missing or empty 'fields' list.")
        return errors

    seen = set()
    for idx, f in enumerate(fields):
        if not isinstance(f, dict):
            errors.append(f"{filename}: field #{idx} must be an object.")
            continue
        fname = f.get("name")
        if not fname:
            errors.append(f"{filename}: field #{idx} missing 'name'.")
        elif fname in seen:
            errors.append(f"{filename}: duplicate field name '{fname}'.")
        else:
            seen.add(fname)
        if not _is_valid_avro_type(f.get("type")):
            errors.append(f"{filename}: field '{fname}' has invalid Avro type {f.get('type')!r}.")
    return errors


def check_avro_backward_compatibility(
    old_schema: Dict[str, Any], new_schema: Dict[str, Any]
) -> Dict[str, Any]:
    """Verify new_schema can safely read data written with old_schema (BACKWARD mode)."""
    errors: List[str] = []
    old_fields = {f["name"]: f for f in old_schema.get("fields", []) if isinstance(f, dict) and "name" in f}
    new_fields = {f["name"]: f for f in new_schema.get("fields", []) if isinstance(f, dict) and "name" in f}

    # Any newly added field in reader schema must have a default value
    for fname, nf in new_fields.items():
        if fname not in old_fields and "default" not in nf:
            errors.append(f"New field '{fname}' lacks a 'default' value (breaks BACKWARD compatibility).")

    # Shared fields cannot change incompatible types
    for fname, of in old_fields.items():
        if fname in new_fields:
            ot = of.get("type")
            nt = new_fields[fname].get("type")
            if ot != nt:
                # Allow safe promotion int -> long/double or non-null -> [null, same]
                safe_union = isinstance(nt, list) and ot in nt
                safe_promo = (ot == "int" and nt in ("long", "double")) or (ot == "float" and nt == "double")
                if not (safe_union or safe_promo):
                    errors.append(f"Field '{fname}' changed type incompatibly from {ot!r} to {nt!r}.")

    return {"compatible": len(errors) == 0, "errors": errors}


IGNORED_DIRS = {".git", "dist", "build", ".venv", ".pytest_cache", ".ruff_cache", "node_modules"}


def _is_ignored(path: Path) -> bool:
    return any(part in IGNORED_DIRS for part in path.parts)


def validate_repository(root: Path = Path(".")) -> Dict[str, Any]:
    errors: List[str] = []

    avsc_files = sorted(p for p in root.rglob("*.avsc") if not _is_ignored(p))
    for f in avsc_files:
        try:
            schema = json.loads(f.read_text(encoding="utf-8"))
            errors.extend(validate_avro_schema(schema, filename=str(f)))
        except Exception as exc:
            errors.append(f"{f}: invalid JSON ({exc})")

    py_files = sorted(p for p in root.rglob("*.py") if not _is_ignored(p))
    for f in py_files:
        try:
            ast.parse(f.read_text(encoding="utf-8"), filename=str(f))
        except SyntaxError as exc:
            errors.append(f"{f}: Python syntax error ({exc})")

    json_files = sorted(p for p in root.rglob("*.json") if not _is_ignored(p))
    for f in json_files:
        try:
            json.loads(f.read_text(encoding="utf-8"))
        except Exception as exc:
            errors.append(f"{f}: invalid JSON ({exc})")

    compose_files = sorted(p for p in root.rglob("docker-compose*.yml") if not _is_ignored(p))
    report: Dict[str, Any] = {
        "avsc_files": len(avsc_files),
        "python_files": len(py_files),
        "json_files": len(json_files),
        "compose_files": len(compose_files),
        "error_count": len(errors),
        "passed": len(errors) == 0,
        "errors": errors,
    }
    canonical = json.dumps(report, sort_keys=True, separators=(",", ":")).encode("utf-8")
    report["validation_sha256"] = hashlib.sha256(canonical).hexdigest()
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kafka Repo & Avro Schema Validator")
    parser.add_argument("--root", type=Path, default=Path("."))
    args = parser.parse_args(argv)
    report = validate_repository(args.root)
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
