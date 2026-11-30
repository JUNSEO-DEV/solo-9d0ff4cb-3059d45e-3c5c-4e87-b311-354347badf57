"""PostgreSQL-specific locking tests for the DEBUG window lifecycle.

These require a real Postgres server (row locks, FOR UPDATE semantics). In
the Docker workflow the compose stack provides it; in this sandbox the tests
boot a pip-packaged Postgres via tests/_pg_harness.py. They skip when no
Postgres can be started, so ``pytest`` stays green on SQLite-only machines.

Scenarios (from the requirements):
  1. cross-job lock independence: while txn A holds the row lock on job A's
     expired session, open / revoke / active-lookup / list for other jobs all
     return normally and never wait on A;
  2. same-job window swap after expiry: many concurrent reopens of one due
     window -> exactly one 201, the rest 409, old row persisted EXPIRED, and
     the new window keeps accepting DEBUG;
  3. revoke-vs-replace race: a revoke that located the old window returns 409
     when a newer window replaced it before the revoke's locked re-read; the
     new window stays ACTIVE and keeps collecting DEBUG.
"""
from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select, text

from app import database, services
from app.models import DebugSession

from _pg_harness import PgHarness, is_available

pytestmark = pytest.mark.skipif(
    not is_available(), reason="PostgreSQL test server unavailable"
)


@pytest.fixture(scope="module")
def pg_server():
    """One throwaway Postgres cluster for the whole module."""
    from app.config import get_settings

    harness = PgHarness()
    uri = harness.start()
    import os

    old_url = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = uri.replace(
        "postgresql://", "postgresql+psycopg://"
    )
    get_settings.cache_clear()  # drop the SQLite URL cached by conftest
    database.reset_engine()
    database.init_db()
    yield uri
    database.reset_engine()
    if old_url is None:
        os.environ.pop("DATABASE_URL", None)
    else:
        os.environ["DATABASE_URL"] = old_url
    get_settings.cache_clear()
    harness.stop()


@pytest.fixture()
def pg_sessionmaker(pg_server):
    # Fresh tables per test so ids and rows are deterministic.
    from app import models  # noqa: F401

    database.Base.metadata.drop_all(bind=database.get_engine())
    database.Base.metadata.create_all(bind=database.get_engine())
    yield database.get_sessionmaker()


def _backdate_expired(SessionLocal, job_id: str) -> int:
    """Open a window through the service then force its deadline into the past."""
    with SessionLocal() as db:
        sid = services.open_debug(
            db, job_id, quota_limit=5, ttl_seconds=3600
        ).id
    with SessionLocal() as db:
        row = db.get(DebugSession, sid)
        row.expires_at = datetime.now(timezone.utc) - timedelta(seconds=10)
        db.commit()
    return sid


# ---------------------------------------------------------------------------
# 1. Cross-job lock independence
# ---------------------------------------------------------------------------

def test_locked_expired_session_of_job_a_does_not_block_job_b(pg_sessionmaker):
    SessionLocal = pg_sessionmaker
    sid_a = _backdate_expired(SessionLocal, "job-A-lock")
    with SessionLocal() as db:
        services.open_debug(db, "job-B", quota_limit=3, ttl_seconds=3600)

    holder_ready = threading.Event()
    release = threading.Event()

    def hold_row_lock():
        with SessionLocal() as hdb:
            # Same lock shape as the service's job-scoped write path.
            row = hdb.get(DebugSession, sid_a, with_for_update=True)
            assert row is not None
            holder_ready.set()
            release.wait(timeout=30)
            hdb.rollback()

    t = threading.Thread(target=hold_row_lock)
    t.start()
    assert holder_ready.wait(timeout=10)

    try:
        # Open for a different job: must not wait on A's row lock.
        with SessionLocal() as db:
            ds = services.open_debug(db, "job-B2", quota_limit=2, ttl_seconds=60)
            assert ds.job_id == "job-B2" and ds.status == "ACTIVE"

        # Revoke for B: returns normally while A stays locked.
        with SessionLocal() as db:
            assert services.revoke_debug(db, "job-B").status == "REVOKED"

        # Active-window lookups (read-only) are unaffected.
        with SessionLocal() as db:
            assert services.get_active_session(db, "job-B") is None
        with SessionLocal() as db:
            assert services.get_active_session(db, "job-B2") is not None

        # List reads across all jobs are not blocked either; the due row of A
        # is presented as EXPIRED by the read-only view.
        with SessionLocal() as db:
            statuses = {
                s.job_id: services.effective_status(s)
                for s in services.list_sessions(db)
            }
            assert statuses["job-A-lock"] == "EXPIRED"
            assert statuses["job-B2"] == "ACTIVE"

        # The locked row itself was never modified by those calls.
        with SessionLocal() as db:
            assert db.get(DebugSession, sid_a).status == "ACTIVE"
    finally:
        release.set()
        t.join(timeout=10)


# ---------------------------------------------------------------------------
# 2. Same-job concurrent reopen after expiry
# ---------------------------------------------------------------------------

def test_concurrent_reopen_after_expiry_only_one_wins(pg_sessionmaker):
    SessionLocal = pg_sessionmaker
    old_id = _backdate_expired(SessionLocal, "job-reopen-race")
    threads_n = 8
    start_gate = threading.Event()
    outcomes: list[tuple[int, int | None]] = []
    outcomes_lock = threading.Lock()

    def reopen(i: int):
        start_gate.wait(timeout=30)
        with SessionLocal() as db:
            try:
                ds = services.open_debug(
                    db, "job-reopen-race", quota_limit=10 + i, ttl_seconds=300
                )
                with outcomes_lock:
                    outcomes.append((201, ds.id))
            except services.ServiceError as e:
                with outcomes_lock:
                    outcomes.append((e.status_code, None))
            except Exception as e:  # pragma: no cover - surface unexpected
                with outcomes_lock:
                    outcomes.append((-1, None))
                    raise AssertionError(f"unexpected error: {e!r}") from e

    threads = [threading.Thread(target=reopen, args=(i,)) for i in range(threads_n)]
    for t in threads:
        t.start()
    start_gate.set()
    for t in threads:
        t.join(timeout=60)

    wins = [o for o in outcomes if o[0] == 201]
    losses = [o for o in outcomes if o[0] == 409]
    assert len(wins) == 1, outcomes
    assert len(losses) == threads_n - 1, outcomes

    new_id = wins[0][1]
    with SessionLocal() as db:
        assert db.get(DebugSession, old_id).status == "EXPIRED"
        assert db.get(DebugSession, new_id).status == "ACTIVE"
        actives = (
            db.query(DebugSession)
            .filter_by(job_id="job-reopen-race", status="ACTIVE")
            .all()
        )
        assert len(actives) == 1

    # The new window is fully functional: DEBUG accepted and quota charged.
    with SessionLocal() as db:
        ok, reason, sid = services.ingest_one(
            db, "job-reopen-race", "shard-0", "DEBUG", "after swap", None
        )
        assert ok, reason
        assert sid == new_id
        assert db.get(DebugSession, new_id).quota_used == 1


# ---------------------------------------------------------------------------
# 3. Revoke-vs-replace race
# ---------------------------------------------------------------------------

def test_revoke_conflicts_when_replaced_between_lookup_and_write(
    pg_sessionmaker,
):
    """Drive the real services.revoke_debug through a deterministic race.

    The revoke's FOR UPDATE is paused on a transaction-level advisory lock
    (acquired through an SQLAlchemy ``do_orm_execute`` event) right after its
    candidate lookup. While it is parked, another transaction replaces the
    window. When the advisory lock is released the revoke resumes, re-reads
    its candidate under FOR UPDATE, sees the replacement, and must answer 409
    without touching the new window.
    """
    SessionLocal = pg_sessionmaker
    with SessionLocal() as db:
        old_id = services.open_debug(
            db, "job-rev-race", quota_limit=5, ttl_seconds=3600
        ).id

    advisory_key = 987654321
    control_ready = threading.Event()
    release_control = threading.Event()
    revoke_result: dict[str, object] = {}
    parked = threading.Event()
    thread_errors: list[BaseException] = []

    def control_hold():
        # Owns the advisory lock until the test has installed the replacement.
        try:
            with SessionLocal() as ctl:
                ctl.execute(text("SELECT pg_advisory_lock(:k)"), {"k": advisory_key})
                control_ready.set()
                release_control.wait(timeout=30)
                ctl.execute(
                    text("SELECT pg_advisory_unlock(:k)"), {"k": advisory_key}
                )
                ctl.commit()
        except BaseException as e:  # pragma: no cover - surface deadlocks
            thread_errors.append(e)
            control_ready.set()

    from sqlalchemy import event

    from sqlalchemy.orm import Session as OrmSession

    def _pause_on_for_update(exec_state):  # noqa: ANN001
        # Listener is process-global; only act for the revoker session and
        # only on its SELECT ... FOR UPDATE re-read.
        if getattr(_pause_on_for_update, "db", None) is not exec_state.session:
            return
        if not (
            exec_state.is_select
            and exec_state.bind_mapper is not None
            and exec_state.bind_mapper.class_ is DebugSession
        ):
            return
        if getattr(exec_state.statement, "_for_update_arg", None) is None:
            return
        parked.set()
        exec_state.session.execute(
            text("SELECT pg_advisory_xact_lock(:k)"), {"k": advisory_key}
        )

    def revoker():
        with SessionLocal() as db:
            _pause_on_for_update.db = db
            event.listen(OrmSession, "do_orm_execute", _pause_on_for_update)
            try:
                services.revoke_debug(db, "job-rev-race")
                revoke_result["status"] = 200
            except services.ServiceError as e:
                revoke_result["status"] = e.status_code
                revoke_result["detail"] = e.detail
            except BaseException as e:  # pragma: no cover - surface deadlocks
                thread_errors.append(e)
            finally:
                event.remove(OrmSession, "do_orm_execute", _pause_on_for_update)
                _pause_on_for_update.db = None

    ctl_thread = threading.Thread(target=control_hold)
    ctl_thread.start()
    try:
        assert control_ready.wait(timeout=10), "control thread failed to start"
        assert not thread_errors, thread_errors

        revoker_thread = threading.Thread(target=revoker)
        revoker_thread.start()
        assert parked.wait(timeout=15), "revoke never reached its locked re-read"
        # Give the advisory lock request a moment to actually block.
        threading.Event().wait(0.5)

        # Replace the window while the revoke is parked before FOR UPDATE.
        with SessionLocal() as db:
            assert services.revoke_debug(db, "job-rev-race").status == "REVOKED"
        with SessionLocal() as db:
            new_id = services.open_debug(
                db, "job-rev-race", quota_limit=9, ttl_seconds=3600
            ).id

        release_control.set()
        ctl_thread.join(timeout=10)
        revoker_thread.join(timeout=30)
    finally:
        release_control.set()
        ctl_thread.join(timeout=10)
        # Never leak a process-global listener into later tests.
        if event.contains(OrmSession, "do_orm_execute", _pause_on_for_update):
            event.remove(OrmSession, "do_orm_execute", _pause_on_for_update)

    assert not thread_errors, thread_errors
    assert revoke_result["status"] == 409, revoke_result
    assert str(new_id) in str(revoke_result["detail"])

    with SessionLocal() as db:
        assert db.get(DebugSession, old_id).status == "REVOKED"
        new = db.get(DebugSession, new_id)
        assert new.status == "ACTIVE"
        # The losing revoke must not have consumed or altered the new window.
        ok, reason, sid = services.ingest_one(
            db, "job-rev-race", "shard-1", "DEBUG", "still collecting", None
        )
        assert ok, reason
        assert sid == new_id
        assert db.get(DebugSession, new_id).quota_used == 1
