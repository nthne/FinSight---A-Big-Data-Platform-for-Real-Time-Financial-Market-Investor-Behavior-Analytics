import hashlib
import importlib.util
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

spec = importlib.util.spec_from_file_location("full_replay_audit", Path(__file__).with_name("full_replay_audit.py"))
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


def test_month_ranges_cover_the_fence_without_gaps_or_overlap():
    start = datetime(2025, 6, 1, tzinfo=UTC)
    end = datetime(2026, 12, 13, 11, 22, 2, 559518, tzinfo=UTC)
    ranges = list(audit.month_ranges(start, end))
    assert len(ranges) == 19
    assert ranges[0][0] == start
    assert ranges[-1][1] == end
    for previous, current in zip(ranges, ranges[1:]):
        assert previous[1] + timedelta(microseconds=1) == current[0]


def test_source_check_rejects_a_partial_export_even_when_ids_are_valid(tmp_path):
    expected_ids = ["a", "b"]
    (tmp_path / "source-id-audit.json").write_text(json.dumps({"yahoo": {
        "rows": 2, "sorted_price_ids_md5": hashlib.md5(",".join(expected_ids).encode()).hexdigest(),
    }}))
    path = tmp_path / "source-2026-01.jsonl"
    path.write_text(json.dumps({"source": "yahoo", "payload": {"quote_id": "a"}}) + "\n")
    with pytest.raises(RuntimeError, match="differ"):
        audit.verify_source_snapshot(SimpleNamespace(directory=str(tmp_path)))
    assert json.loads((tmp_path / "source-verification.json").read_text())["passed"] is False
    with path.open("a") as stream:
        stream.write(json.dumps({"source": "yahoo", "payload": {"quote_id": "b"}}) + "\n")
    audit.verify_source_snapshot(SimpleNamespace(directory=str(tmp_path)))
    assert json.loads((tmp_path / "source-verification.json").read_text())["passed"] is True
