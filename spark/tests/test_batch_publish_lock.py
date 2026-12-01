from __future__ import annotations

import datetime as dt
import threading
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from types import SimpleNamespace

import pytest
from pymongo.errors import DuplicateKeyError

from serving.batch_publication import BatchPublicationLease, run_publication_stages
from serving.mongo_sink import BATCH_PUBLICATION_STATE


class FakeCollection:
    """Atomic single-document update fake; real Mongo behavior has separate tests below."""

    def __init__(self):
        self.document = None
        self.lock = threading.Lock()

    @staticmethod
    def _value(document, key):
        value = document
        for part in key.split("."):
            if not isinstance(value, dict) or part not in value:
                return False, None
            value = value[part]
        return True, value

    @classmethod
    def _matches_field(cls, document, key, condition):
        exists, actual = cls._value(document, key)
        if isinstance(condition, dict):
            for operator, value in condition.items():
                if operator == "$exists" and exists is not value:
                    return False
                if operator == "$lte" and (not exists or actual > value):
                    return False
                if operator == "$lt" and (not exists or actual >= value):
                    return False
                if operator == "$gt" and (not exists or actual <= value):
                    return False
            return True
        return exists and actual == condition

    @classmethod
    def _matches(cls, document, filter_doc):
        for key, condition in filter_doc.items():
            if key == "$and":
                if not all(cls._matches(document, clause) for clause in condition):
                    return False
            elif key == "$or":
                if not any(cls._matches(document, clause) for clause in condition):
                    return False
            elif not cls._matches_field(document, key, condition):
                return False
        return True

    @staticmethod
    def _apply(document, update):
        document.update(deepcopy(update.get("$set", {})))
        for key in update.get("$inc", {}):
            document[key] = document.get(key, 0) + update["$inc"][key]
        for key in update.get("$unset", {}):
            document.pop(key, None)

    def update_one(self, filter_doc, update, upsert=False):
        with self.lock:
            if self.document is not None and self._matches(self.document, filter_doc):
                self._apply(self.document, update)
                return SimpleNamespace(matched_count=1, upserted_id=None)
            if not upsert:
                return SimpleNamespace(matched_count=0, upserted_id=None)
            if self.document is not None:
                raise DuplicateKeyError("duplicate publisher control document")
            self.document = {"_id": filter_doc["_id"]}
            self._apply(self.document, update)
            return SimpleNamespace(matched_count=0, upserted_id=filter_doc["_id"])

    def find_one(self, filter_doc, projection=None):
        with self.lock:
            if self.document is None or not self._matches(self.document, filter_doc):
                return None
            return deepcopy(self.document)


def lease(collection, run_id, started_at, now, duration=dt.timedelta(seconds=30)):
    return BatchPublicationLease(
        collection,
        run_id=run_id,
        started_at=started_at,
        lease_duration=duration,
        renew_interval=dt.timedelta(seconds=10),
        clock=lambda: now[0],
        start_heartbeat=False,
    )


T0 = dt.datetime(2026, 11, 1, tzinfo=dt.UTC)


def test_simultaneous_acquisitions_have_exactly_one_winner():
    collection = FakeCollection()
    barrier = threading.Barrier(2)

    def acquire(run_id):
        candidate = lease(collection, run_id, T0, [T0])
        barrier.wait()
        try:
            return candidate.acquire()
        except RuntimeError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(acquire, ("run-a", "run-b")))
    winners = [item for item in results if item is not None]
    assert len(winners) == 1
    winners[0].release()


def test_expired_lease_can_be_taken_over_and_old_owner_is_fenced():
    collection = FakeCollection()
    old_clock = [T0]
    old = lease(collection, "same-run", T0, old_clock, dt.timedelta(seconds=5)).acquire()
    old_expiry = collection.document["lease_expires_at"]

    new_clock = [T0 + dt.timedelta(seconds=6)]
    new = lease(
        collection,
        "same-run",
        T0 + dt.timedelta(seconds=6),
        new_clock,
    ).acquire()
    assert collection.document["lease_expires_at"] > old_expiry
    assert new.fence == old.fence + 1
    assert new.token != old.token

    new.commit({"cutoffs": {"market:1m": None}})
    assert old.release() is False
    with pytest.raises(RuntimeError, match="could not commit"):
        old.commit({"cutoffs": {"market:1m": T0}})
    assert collection.document["active_publication"]["publication_id"] == new.token
    new.release()


def test_reusing_run_id_still_creates_a_distinct_acquisition_token():
    collection = FakeCollection()
    first = lease(collection, "retry", T0, [T0]).acquire()
    first_token, first_fence = first.token, first.fence
    assert first.release()

    second = lease(collection, "retry", T0, [T0]).acquire()
    assert second.token != first_token
    assert second.fence == first_fence + 1
    second.release()


def test_stale_writer_output_is_invisible_after_takeover():
    collection = FakeCollection()
    old = lease(collection, "old", T0, [T0], dt.timedelta(seconds=5)).acquire()
    new_clock = [T0 + dt.timedelta(seconds=6)]
    new = lease(collection, "new", T0 + dt.timedelta(seconds=6), new_clock).acquire()
    new.commit({"cutoffs": {}, "views": ["risk"]})

    # An already-running Spark task may finish its private, token-scoped write.
    output_docs = [{"publication_id": old.token, "value": "stale"}]
    active_id = collection.document["active_publication"]["publication_id"]
    reader_visible = [doc for doc in output_docs if doc["publication_id"] == active_id]
    assert reader_visible == []
    with pytest.raises(RuntimeError, match="lease expired"):
        old.commit({"cutoffs": {}, "views": ["risk"]})
    assert collection.document["active_publication"]["publication_id"] == new.token
    old.release()
    new.release()


def test_lease_renewal_extends_expiry_and_stops_after_takeover():
    collection = FakeCollection()
    now = [T0]
    current = lease(collection, "current", T0, now, dt.timedelta(seconds=5)).acquire()
    original_expiry = collection.document["lease_expires_at"]
    now[0] += dt.timedelta(seconds=2)
    assert current.renew()
    assert collection.document["lease_expires_at"] > original_expiry

    now[0] += dt.timedelta(seconds=10)
    successor = lease(collection, "successor", now[0], now).acquire()
    assert current.renew(now[0]) is False
    with pytest.raises(RuntimeError, match="was lost"):
        current.assert_owned()
    current.release()
    successor.release()


def test_heartbeat_renewal_error_is_reported_and_blocks_commit():
    class FailingRenewalCollection(FakeCollection):
        def __init__(self):
            super().__init__()
            self.fail_renewal = False
            self.renewal_failed = threading.Event()

        def update_one(self, filter_doc, update, upsert=False):
            set_fields = update.get("$set", {})
            if (
                self.fail_renewal
                and "lease_expires_at" in set_fields
                and "active_publication" not in set_fields
                and "$unset" not in update
            ):
                self.renewal_failed.set()
                raise OSError("MongoDB renewal request failed")
            return super().update_one(filter_doc, update, upsert)

    collection = FailingRenewalCollection()
    current = BatchPublicationLease(
        collection,
        run_id="heartbeat",
        started_at=T0,
        lease_duration=dt.timedelta(seconds=5),
        renew_interval=dt.timedelta(milliseconds=10),
    ).acquire()
    collection.fail_renewal = True
    assert collection.renewal_failed.wait(1)
    with pytest.raises(RuntimeError, match="renewal failed"):
        current.assert_owned()
    with pytest.raises(RuntimeError, match="renewal failed"):
        current.commit({"cutoffs": {}, "views": []})
    current.release()


@pytest.mark.parametrize("failed_stage", ["market", "activity", "risk", "segments"])
def test_failure_at_any_publication_stage_keeps_previous_version_active(failed_stage):
    collection = FakeCollection()
    previous = lease(collection, "previous", T0, [T0]).acquire()
    previous.commit({"cutoffs": {"market:1m": T0}, "views": ["risk"]})
    previous.release()

    new_clock = [T0 + dt.timedelta(minutes=1)]
    current = lease(
        collection,
        "new",
        T0 + dt.timedelta(minutes=1),
        new_clock,
    ).acquire()

    def stage(name):
        def write():
            if name == failed_stage:
                raise OSError(f"{name} write failed")

        return write

    stages = [(name, stage(name)) for name in ("market", "activity", "risk", "segments")]
    with pytest.raises(OSError, match=f"{failed_stage} write failed"):
        run_publication_stages(current, stages, lambda: {"cutoffs": {}, "views": []})
    assert collection.document["active_publication"]["publication_id"] == previous.token
    current.release()


def test_partial_versioned_output_is_not_visible_until_manifest_switch():
    collection = FakeCollection()
    previous = lease(collection, "previous", T0, [T0]).acquire()
    previous.commit({"cutoffs": {"market:1m": T0}, "views": []})
    previous.release()
    new = lease(collection, "new", T0 + dt.timedelta(minutes=1), [T0 + dt.timedelta(minutes=1)]).acquire()

    private_docs = [{"publication_id": new.token, "series_key": "mkt|AAPL|1m|start"}]
    with pytest.raises(OSError):
        run_publication_stages(
            new,
            [("market", lambda: (_ for _ in ()).throw(OSError("later stage failed")))],
            lambda: {"cutoffs": {}, "views": []},
        )
    active_id = collection.document["active_publication"]["publication_id"]
    assert [doc for doc in private_docs if doc["publication_id"] == active_id] == []
    new.release()


def test_older_publication_cannot_replace_a_newer_active_version():
    collection = FakeCollection()
    old_clock = [T0]
    old = lease(collection, "old", T0, old_clock, dt.timedelta(seconds=5)).acquire()
    new_started = T0 + dt.timedelta(seconds=6)
    new_clock = [new_started]
    new = lease(collection, "new", new_started, new_clock).acquire()
    new.commit({"cutoffs": {"market:1m": new_started}, "views": []})
    with pytest.raises(RuntimeError, match="could not commit"):
        old.commit({"cutoffs": {"market:1m": T0}, "views": []})
    assert collection.document["active_publication"]["run_id"] == "new"
    old.release()
    new.release()


def test_mongodb_atomic_acquisition_has_one_winner(mongo_db):
    collection = mongo_db[BATCH_PUBLICATION_STATE]
    barrier = threading.Barrier(2)
    now = dt.datetime.now(dt.UTC)

    def acquire(run_id):
        candidate = BatchPublicationLease(
            collection,
            run_id=run_id,
            started_at=now,
            start_heartbeat=False,
        )
        barrier.wait()
        try:
            return candidate.acquire()
        except RuntimeError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(acquire, ("mongo-a", "mongo-b")))
    winners = [item for item in results if item is not None]
    assert len(winners) == 1
    winners[0].release()


def test_mongodb_takeover_fences_old_commit_and_release(mongo_db):
    collection = mongo_db[BATCH_PUBLICATION_STATE]
    now = dt.datetime.now(dt.UTC)
    old = BatchPublicationLease(
        collection,
        run_id="reused",
        started_at=now,
        lease_duration=dt.timedelta(seconds=1),
        clock=lambda: now,
        start_heartbeat=False,
    ).acquire()
    takeover_time = now + dt.timedelta(seconds=2)
    new = BatchPublicationLease(
        collection,
        run_id="reused",
        started_at=takeover_time,
        clock=lambda: takeover_time,
        start_heartbeat=False,
    ).acquire()
    new.commit({"cutoffs": {}, "views": []})

    assert old.release() is False
    with pytest.raises(RuntimeError, match="could not commit"):
        old.commit({"cutoffs": {"market:1m": now}, "views": []})
    assert collection.find_one({"_id": "control"})["active_publication"]["publication_id"] == new.token
    new.release()
