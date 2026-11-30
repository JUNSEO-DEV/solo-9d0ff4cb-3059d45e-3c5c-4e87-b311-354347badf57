"""Expiry-window semantics added in the lifecycle refactor (SQLite level).

Covers:
  * read-only list/active views: a due ACTIVE window reads as EXPIRED while
    the stored row stays ACTIVE (no writes from GET endpoints), and no active
    window is returned for it;
  * a new window can be opened straight after the deadline, and the lazy
    write path then persists the old window as EXPIRED;
  * revoke loses the conflict when a newer window already replaced the one
    it looked up (new window keeps collecting DEBUG).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app import services
from app.database import get_sessionmaker
from app.models import DebugSession


def _open_then_force_expired(client, job_id: str) -> int:
    r = client.post(
        "/api/v1/debug/sessions",
        json={"job_id": job_id, "quota_limit": 5, "ttl_seconds": 3600},
    )
    assert r.status_code == 201, r.text
    sid = r.json()["id"]
    with get_sessionmaker()() as db:
        s = db.query(DebugSession).filter_by(id=sid).one()
        s.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        db.commit()
    return sid


def test_due_active_window_reads_expired_without_writes(client):
    sid = _open_then_force_expired(client, "job-ro")

    # GET list: displays EXPIRED ...
    lst = client.get(
        "/api/v1/debug/sessions", params={"job_id": "job-ro"}
    ).json()
    assert lst[0]["id"] == sid
    assert lst[0]["status"] == "EXPIRED"

    # ... but the row in the database was never modified by the read.
    with get_sessionmaker()() as db:
        row = db.get(DebugSession, sid)
        assert row.status == "ACTIVE"

    # GET active: no active window once the deadline has passed.
    r = client.get("/api/v1/debug/sessions/job-ro/active")
    assert r.status_code == 404

    # Still unmodified in storage.
    with get_sessionmaker()() as db:
        assert db.get(DebugSession, sid).status == "ACTIVE"


def test_reopen_after_expiry_persists_old_as_expired(client):
    old_id = _open_then_force_expired(client, "job-reopen")

    r = client.post(
        "/api/v1/debug/sessions",
        json={"job_id": "job-reopen", "quota_limit": 4, "ttl_seconds": 300},
    )
    assert r.status_code == 201, r.text
    new_id = r.json()["id"]
    assert new_id != old_id

    with get_sessionmaker()() as db:
        assert db.get(DebugSession, old_id).status == "EXPIRED"
        assert db.get(DebugSession, new_id).status == "ACTIVE"

    # The new window collects DEBUG; quota starts from zero.
    r = client.post(
        "/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": "job-reopen",
                    "shard_id": "s",
                    "level": "DEBUG",
                    "message": "fresh window line",
                }
            ]
        },
    )
    assert r.json()["accepted"] == 1
    active = client.get("/api/v1/debug/sessions/job-reopen/active").json()
    assert active["id"] == new_id and active["quota_used"] == 1


def test_revoke_after_normal_reopen_closes_only_current_window(client):
    # Window #1 revoked, window #2 active: a normal revoke closes #2 and
    # leaves the historical row #1 untouched. The cross-transaction
    # "revoke loses to a concurrent replacement -> 409" race is covered in
    # tests/test_postgres_locking.py against real PostgreSQL row locks.
    r1 = client.post(
        "/api/v1/debug/sessions",
        json={"job_id": "job-swap", "quota_limit": 5, "ttl_seconds": 3600},
    )
    first_id = r1.json()["id"]
    assert client.post("/api/v1/debug/sessions/job-swap/revoke").status_code == 200
    r2 = client.post(
        "/api/v1/debug/sessions",
        json={"job_id": "job-swap", "quota_limit": 7, "ttl_seconds": 3600},
    )
    second_id = r2.json()["id"]

    assert client.post("/api/v1/debug/sessions/job-swap/revoke").status_code == 200
    assert client.get("/api/v1/debug/sessions/job-swap/active").status_code == 404
    with get_sessionmaker()() as db:
        assert db.get(DebugSession, first_id).status == "REVOKED"
        assert db.get(DebugSession, second_id).status == "REVOKED"


def test_revoke_expired_window_returns_404_and_marks_expired(client):
    sid = _open_then_force_expired(client, "job-rev-exp")
    r = client.post("/api/v1/debug/sessions/job-rev-exp/revoke")
    assert r.status_code == 404
    with get_sessionmaker()() as db:
        assert db.get(DebugSession, sid).status == "EXPIRED"
    # and a fresh window can be opened immediately
    r = client.post(
        "/api/v1/debug/sessions",
        json={"job_id": "job-rev-exp", "quota_limit": 1, "ttl_seconds": 60},
    )
    assert r.status_code == 201
