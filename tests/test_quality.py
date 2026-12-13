from unittest.mock import MagicMock

import pytest

from src import quality


def test_quality_summary():
    results = [
        quality.CheckResult(1, "s3_subscriber_sessions", "S3_04", "business", "VALID"),
        quality.CheckResult(1, "s3_subscriber_sessions", "S3_04", "business", "ERROR"),
        quality.CheckResult(1, "s3_subscriber_sessions", "S3_02", "business", "WARNING"),
    ]
    stats, violations = quality._summarize(results)

    assert violations == results[1:]
    assert {s["rule_code"]: (s["rows_checked"], s["rows_failed"], s["status"]) for s in stats} == {
        "S3_04": (2, 1, "FAIL"),
        "S3_02": (1, 1, "WARN"),
    }


def test_missing_files_stop_pipeline(tmp_path):
    with pytest.raises(RuntimeError, match="TECH_01"):
        quality.check_files(MagicMock(), 1, str(tmp_path))
