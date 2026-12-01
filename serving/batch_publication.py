"""Fenced lease and atomic active-version switch for batch publications."""

from __future__ import annotations

import datetime as dt
import threading
import uuid
from collections.abc import Callable, Iterable

from pymongo.errors import DuplicateKeyError

CONTROL_ID = "control"
DEFAULT_LEASE = dt.timedelta(minutes=5)
RENEW_INTERVAL = dt.timedelta(minutes=1)


class BatchPublicationLease:
    """Owns one fenced acquisition of the batch-publication lease."""

    def __init__(
        self,
        collection,
        *,
        run_id: str,
        started_at: dt.datetime,
        lease_duration: dt.timedelta = DEFAULT_LEASE,
        renew_interval: dt.timedelta = RENEW_INTERVAL,
        clock: Callable[[], dt.datetime] | None = None,
        start_heartbeat: bool = True,
    ):
        if started_at.tzinfo is None:
            raise ValueError("batch run started_at must include a UTC offset")
        if lease_duration <= dt.timedelta(0):
            raise ValueError("lease_duration must be positive")
        if renew_interval <= dt.timedelta(0):
            raise ValueError("renew_interval must be positive")
        self.collection = collection
        self.run_id = run_id
        self.started_at = started_at.astimezone(dt.UTC)
        self.lease_duration = lease_duration
        self.renew_interval = renew_interval
        self.clock = clock or (lambda: dt.datetime.now(dt.UTC))
        self.start_heartbeat = start_heartbeat
        self.token = uuid.uuid4().hex
        self.fence: int | None = None
        self._stop = threading.Event()
        self._lost = threading.Event()
        self._renewal_error: Exception | None = None
        self._heartbeat: threading.Thread | None = None

    def _active_run_filter(self) -> dict:
        return {
            "$or": [
                {"active_publication.started_at": {"$lt": self.started_at}},
                {"active_publication": {"$exists": False}},
                {
                    "active_publication.started_at": self.started_at,
                    "active_publication.run_id": self.run_id,
                },
            ]
        }

    def acquire(self) -> "BatchPublicationLease":
        now = self.clock()
        available = {
            "_id": CONTROL_ID,
            "$and": [
                {
                    "$or": [
                        {"lease_expires_at": {"$lte": now}},
                        {"lease_expires_at": {"$exists": False}},
                    ]
                },
                self._active_run_filter(),
            ],
        }
        try:
            result = self.collection.update_one(
                available,
                {
                    "$set": {
                        "owner_token": self.token,
                        "owner_run_id": self.run_id,
                        "owner_started_at": self.started_at,
                        "lease_expires_at": now + self.lease_duration,
                    },
                    "$inc": {"fence": 1},
                },
                upsert=True,
            )
        except DuplicateKeyError as error:
            raise RuntimeError(
                f"Refusing batch publication for {self.run_id!r}: another or newer batch run owns the publisher"
            ) from error

        if result.matched_count != 1 and result.upserted_id != CONTROL_ID:
            raise RuntimeError(
                f"Refusing batch publication for {self.run_id!r}: another or newer batch run owns the publisher"
            )
        document = self.collection.find_one(
            {"_id": CONTROL_ID, "owner_token": self.token},
            {"fence": 1},
        )
        if not document or not isinstance(document.get("fence"), int):
            raise RuntimeError(f"Batch publisher lease for {self.run_id!r} could not be verified")
        self.fence = document["fence"]
        if self.start_heartbeat:
            self._heartbeat = threading.Thread(
                target=self._heartbeat_loop,
                name=f"batch-publisher-lease-{self.fence}",
                daemon=True,
            )
            self._heartbeat.start()
        return self

    def _owner_filter(self, now: dt.datetime, *, require_valid_lease: bool) -> dict:
        if self.fence is None:
            raise RuntimeError("Batch publisher lease has not been acquired")
        result = {"_id": CONTROL_ID, "owner_token": self.token, "fence": self.fence}
        if require_valid_lease:
            result["lease_expires_at"] = {"$gt": now}
        return result

    def renew(self, now: dt.datetime | None = None) -> bool:
        current = now or self.clock()
        result = self.collection.update_one(
            self._owner_filter(current, require_valid_lease=True),
            {"$set": {"lease_expires_at": current + self.lease_duration}},
        )
        if result.matched_count != 1:
            self._lost.set()
            return False
        return True

    def _heartbeat_loop(self) -> None:
        while not self._stop.wait(self.renew_interval.total_seconds()):
            try:
                if not self.renew():
                    return
            except Exception as error:
                self._renewal_error = error
                self._lost.set()
                return

    def assert_owned(self) -> None:
        if self._renewal_error:
            raise RuntimeError("Batch publisher lease renewal failed") from self._renewal_error
        now = self.clock()
        document = self.collection.find_one(self._owner_filter(now, require_valid_lease=True), {"_id": 1})
        if not document:
            self._lost.set()
            raise RuntimeError(f"Batch publisher lease for {self.run_id!r} was lost or expired")
        if self._lost.is_set():
            raise RuntimeError(f"Batch publisher lease for {self.run_id!r} was lost or expired")

    def commit(self, manifest: dict) -> None:
        if self._renewal_error:
            raise RuntimeError("Batch publisher lease renewal failed") from self._renewal_error
        now = self.clock()
        update = self.collection.update_one(
            {
                **self._owner_filter(now, require_valid_lease=True),
                **self._active_run_filter(),
            },
            {
                "$set": {
                    "active_publication": {
                        **manifest,
                        "publication_id": self.token,
                        "run_id": self.run_id,
                        "started_at": self.started_at,
                        "published_at": now,
                        "fence": self.fence,
                    }
                }
            },
        )
        if update.matched_count != 1:
            raise RuntimeError(
                f"Batch publication {self.run_id!r} could not commit: its lease expired, "
                "was superseded, or a newer run is already active"
            )

    def release(self) -> bool:
        self._stop.set()
        if self._heartbeat:
            self._heartbeat.join()
        if self.fence is None:
            return False
        result = self.collection.update_one(
            self._owner_filter(self.clock(), require_valid_lease=False),
            {
                "$set": {"lease_expires_at": self.clock()},
                "$unset": {
                    "owner_token": "",
                    "owner_run_id": "",
                    "owner_started_at": "",
                },
            },
        )
        return result.matched_count == 1


def run_publication_stages(
    lease: BatchPublicationLease,
    stages: Iterable[tuple[str, Callable[[], None]]],
    manifest: Callable[[], dict],
) -> None:
    """Run all required writes before atomically making their version active."""
    for _, write_stage in stages:
        lease.assert_owned()
        write_stage()
    lease.assert_owned()
    lease.commit(manifest())
