from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace

import pytest

from spark.jobs.serving import batch_views


def test_negative_settle_minutes_are_rejected_before_spark_starts(monkeypatch, capsys):
    class UnexpectedBuilder:
        def appName(self, _name):
            raise AssertionError("Spark must not start for invalid settle minutes")

    monkeypatch.setattr(
        batch_views,
        "SparkSession",
        SimpleNamespace(builder=UnexpectedBuilder()),
    )

    with pytest.raises(SystemExit) as exc:
        batch_views.main(
            ["--root", "batch", "--run-id", "test", "--settle-minutes", "-1"]
        )

    assert exc.value.code == 2
    assert "--settle-minutes must be non-negative" in capsys.readouterr().err


@pytest.mark.parametrize("settle_minutes", [0, 10])
def test_nonnegative_settle_minutes_reach_publish_settings(monkeypatch, settle_minutes):
    captured = {}

    class FakeSpark:
        def stop(self):
            pass

    class FakeBuilder:
        def appName(self, _name):
            return self

        def config(self, *_args):
            return self

        def getOrCreate(self):
            return FakeSpark()

    def fake_publish_run(_spark, **kwargs):
        captured.update(kwargs)
        return {"published": True}

    monkeypatch.setattr(
        batch_views,
        "SparkSession",
        SimpleNamespace(builder=FakeBuilder()),
    )
    monkeypatch.setattr(batch_views, "publish_run", fake_publish_run)

    batch_views.main(
        [
            "--root",
            "batch",
            "--run-id",
            "test",
            "--settle-minutes",
            str(settle_minutes),
        ]
    )

    assert captured["settings"].settle == timedelta(minutes=settle_minutes)
