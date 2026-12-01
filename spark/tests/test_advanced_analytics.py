from __future__ import annotations

import math
import os
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyspark.sql import functions as F

from spark.jobs.analytics import advanced_batch
from spark.jobs.analytics.behavior_ml import (
    FEATURE_COLUMNS,
    InsufficientFeatureDataError,
    add_behavior_classification,
    classify_behavior,
    train_investor_segments,
)
from spark.jobs.analytics.market_graph import build_interaction_graph
from spark.jobs.analytics.statistics import reference_statistics
from spark.jobs.batch.market_batch import build_market_analytics
from spark.lib.quality import validate_and_normalize
from spark.tests.batch_fixtures import bronze_frame, market_events, portfolio_events


def test_behavior_classification_handles_null_invalid_and_observed_signals():
    assert classify_behavior(None, 0.2, 0.0, 0.01) == "insufficient_data"
    assert classify_behavior(2, float("nan"), 0.0, 0.01) == "insufficient_data"
    assert classify_behavior(12, 0.2, 0.0, 0.01) == "high_activity"
    assert classify_behavior(2, 0.7, 0.0, 0.01) == "concentrated_activity"


def test_udf_output_is_educational_and_safe_for_nulls(spark):
    frame = spark.createDataFrame(
        [(2, 0.25, -0.01, 0.02), (None, None, None, None)],
        "trade_frequency long, concentration_hhi double, maximum_drawdown double, portfolio_volatility double",
    )
    labels = [row.educational_signal for row in add_behavior_classification(frame).collect()]
    assert labels == ["moderate_observed_activity", "insufficient_data"]


def test_mllib_segments_record_features_scaling_and_silhouette(spark):
    rows = [
        (1.0, 10.0, 0.1, -0.01, 0.01, 5.0, 2.0),
        (2.0, 20.0, 0.2, -0.02, 0.02, 4.0, 3.0),
        (10.0, 500.0, 0.8, -0.3, 0.2, -50.0, 20.0),
        (12.0, 700.0, 0.9, -0.4, 0.3, -80.0, 30.0),
        (3.0, float("nan"), 0.3, -0.03, 0.03, 3.0, 4.0),
    ]
    features = spark.createDataFrame(rows, list(FEATURE_COLUMNS))

    result = train_investor_segments(features, max_clusters=2, seed=7)

    assert result.assignments.count() == 5
    assert result.assignments.select("cluster").distinct().count() == 2
    assert result.metadata["effective_clusters"] == 2
    assert math.isfinite(result.metadata["silhouette"])
    assert result.metadata["feature_columns"] == list(FEATURE_COLUMNS)
    assert result.metadata["zero_imputed_feature_values"]["turnover"] == 1


def test_mllib_reports_insufficient_distinct_features_with_specific_error(spark):
    row = (1.0, 10.0, 0.1, -0.01, 0.01, 5.0, 2.0)
    features = spark.createDataFrame([row, row], list(FEATURE_COLUMNS))

    with pytest.raises(InsufficientFeatureDataError, match="distinct feature vectors"):
        train_investor_segments(features)


@pytest.mark.parametrize(
    ("error", "expected_status"),
    [
        (InsufficientFeatureDataError("not enough distinct rows"), 42),
        (RuntimeError("storage unavailable"), None),
    ],
)
def test_advanced_batch_cli_only_uses_skip_status_for_insufficient_data(
    monkeypatch, error, expected_status
):
    class FakeSpark:
        stopped = False

        def stop(self):
            self.stopped = True

    class FakeBuilder:
        def appName(self, _name):
            return self

        def config(self, *_args):
            return self

        def getOrCreate(self):
            return fake_spark

    fake_spark = FakeSpark()
    monkeypatch.setattr(
        advanced_batch,
        "SparkSession",
        SimpleNamespace(builder=FakeBuilder()),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "advanced_batch",
            "--features",
            "features",
            "--silver",
            "silver",
            "--output",
            "output",
            "--run-id",
            "test",
        ],
    )

    def fail_run(*_args, **_kwargs):
        raise error

    monkeypatch.setattr(advanced_batch, "run_advanced_analytics", fail_run)
    if expected_status is None:
        with pytest.raises(RuntimeError, match="storage unavailable"):
            advanced_batch.main()
    else:
        assert advanced_batch.main() == expected_status
    assert fake_spark.stopped


@pytest.mark.parametrize(
    ("failure_kind", "expected_status"),
    [("insufficient", 42), ("unexpected", None)],
)
def test_advanced_batch_process_exit_status(failure_kind, expected_status):
    child_script = textwrap.dedent(
        """
        import sys
        from types import SimpleNamespace
        from spark.jobs.analytics import advanced_batch

        failure_kind = sys.argv[1]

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

        advanced_batch.SparkSession = SimpleNamespace(builder=FakeBuilder())

        def fail_run(*_args, **_kwargs):
            if failure_kind == "insufficient":
                raise advanced_batch.InsufficientFeatureDataError("not enough distinct rows")
            raise RuntimeError("storage unavailable")

        advanced_batch.run_advanced_analytics = fail_run
        sys.argv = [
            "advanced_batch",
            "--features", "features",
            "--silver", "silver",
            "--output", "output",
            "--run-id", "test",
        ]
        raise SystemExit(advanced_batch.main())
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", child_script, failure_kind],
        cwd=Path(__file__).resolve().parents[2],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    if expected_status is not None:
        assert result.returncode == expected_status
        assert "advanced analytics skipped" in result.stderr
    else:
        assert result.returncode != 0
        assert result.returncode != 42
        assert "RuntimeError: storage unavailable" in result.stderr


def test_statistics_reference_and_spark_series_match(spark):
    reference = reference_statistics([100.0, 102.0, 101.0])
    silver, rejected = validate_and_normalize(bronze_frame(spark, market_events()))
    assert rejected.count() == 0
    series = build_market_analytics(silver)["market_time_series"].orderBy("event_time")
    values = series.select("simple_return", "drawdown").collect()
    assert values[1].simple_return == pytest.approx(102.0 / 100.0 - 1.0)
    assert values[-1].drawdown == pytest.approx(reference["maximum_drawdown"])
    assert reference["return_variance"] is not None


def test_graph_analysis_requires_graphframes_or_returns_graph_metrics(spark):
    silver, rejected = validate_and_normalize(bronze_frame(spark, portfolio_events()))
    assert rejected.count() == 0
    try:
        import graphframes  # noqa: F401
    except ImportError:
        with pytest.raises(RuntimeError, match="GraphFrames is required"):
            build_interaction_graph(silver)
        return
    if os.environ.get("FINSIGHT_TEST_GRAPHFRAMES") != "1":
        pytest.skip("Set FINSIGHT_TEST_GRAPHFRAMES=1 with the Spark GraphFrames jar to run")
    result = build_interaction_graph(silver, max_iterations=2)
    assert result["metadata"]["vertices"] >= 3
    assert result["metadata"]["edges"] >= 2
    assert {"degree", "pagerank", "community"} <= set(result["vertices"].columns)
