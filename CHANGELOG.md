# Changelog

All notable changes to this repository are documented in this file.

## [1.0.1] - 2026-12-25

### Fixed
- Excluded `dist/`, `build/`, and cache directories in `scripts/validate_kafka_repo.py` so redirected JSON release reports in `dist/` are not self-scanned during automated GitHub Release generation.

## [1.0.0] - 2026-12-25

### Added
- **Avro Schema Validator & Repo Auditor** (`scripts/validate_kafka_repo.py`): zero-dependency Avro `.avsc` record validator, backward-compatibility schema evolution checker, AST Python compiler, and JSON config auditor with unit tests (`tests/test_kafka_validator.py`).
- **Offline Kafka Stream Simulator** (`scripts/stream_bench.py`): deterministic hash partitioning, consumer group offset & lag tracking, idempotent message deduplication, partition skew metrics, and poison-pill DLQ routing with unit tests (`tests/test_stream_bench.py`).
- **CI & Automated SemVer Releases** (`.github/workflows/ci.yml`, `.github/workflows/release.yml`): Ruff, Bandit, pytest, live validator/simulator gates, and SHA-256 checksummed release artifacts on `v*.*.*` tags.
- **Security Policy** (`SECURITY.md`).
