import pytest

from serving.mongo_sink import (
    BATCH_ASSET_TIME_SERIES,
    BATCH_PORTFOLIO_RISK,
    BATCH_SEGMENTS,
    BATCH_USER_ACTIVITY,
)
from spark.jobs.batch.experiments import _batch_view_report


class FakeCollection:
    def __init__(self, documents):
        self.documents = documents
        self.filters = []

    def count_documents(self, filter_doc):
        self.filters.append(filter_doc)
        return sum(
            document.get("publication_id") == filter_doc["publication_id"]
            for document in self.documents
        )


class FakeDatabase:
    def __init__(self, collections):
        self.collections = collections
        self.requested = []

    def __getitem__(self, name):
        self.requested.append(name)
        return self.collections[name]


def test_experiment_report_counts_only_its_committed_publication():
    publication_id = "publication-2"
    expected_names = (
        BATCH_ASSET_TIME_SERIES,
        BATCH_USER_ACTIVITY,
        BATCH_PORTFOLIO_RISK,
        BATCH_SEGMENTS,
    )
    collections = {
        name: FakeCollection(
            [
                {"publication_id": publication_id},
                {"publication_id": "older-publication"},
            ]
        )
        for name in expected_names
    }
    db = FakeDatabase(collections)

    summary = {
        "published": True,
        "publication_id": publication_id,
        "datasets": {"market:1m": {"rows": 1}},
        "views": ["portfolio_risk_views"],
    }
    report = _batch_view_report({"elapsed_seconds": 4.0}, summary, db)

    assert report["publication_id"] == publication_id
    assert report["elapsed_seconds"] == 4.0
    assert report["datasets"] == summary["datasets"]
    assert report["views"] == summary["views"]
    assert report["collections"] == {name: 1 for name in expected_names}
    assert tuple(db.requested) == expected_names
    assert all(
        collection.filters == [{"publication_id": publication_id}]
        for collection in collections.values()
    )


@pytest.mark.parametrize(
    "summary",
    [
        {"published": False, "publication_id": "uncommitted"},
        {"published": True, "publication_id": ""},
        {"published": True},
    ],
)
def test_experiment_report_refuses_missing_or_uncommitted_publication(summary):
    with pytest.raises(RuntimeError, match="publication"):
        _batch_view_report({}, summary, FakeDatabase({}))
