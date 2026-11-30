"""Core business logic: DEBUG session lifecycle and quota-safe log ingestion."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from .config import get_settings
from .models import DebugSession, LogEntry, utcnow


class ServiceError(Exception):
    """Business-level error mapped to HTTP 4xx in the API layer."""

    def __init__(self, status_code: int, detail: str):
        self.status_code = status_code
        self.detail = detail
        super().__init__(detail)


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _is_sqlite(session: Session) -> bool:
    return session.bind.dialect.name == "sqlite"


def _view_status(ds: DebugSession, now: datetime) -> str:
    """Effective status for a read-only response.

    A window whose ``expires_at`` has passed but whose row still says ACTIVE
    is presented as EXPIRED *without writing anything*: the list/active
    endpoints are pure reads and must never block on another transaction's
    row locks.
    """
    if ds.status == "ACTIVE" and _as_utc(ds.expires_at) <= now:
        return "EXPIRED"
    return ds.status


def _lock_job_session(
    session: Session, job_id: str, now: datetime
) -> DebugSession | None:
    """Lock the job's current ACTIVE window row, closing it if its deadline passed.

    Returns the locked ACTIVE session, or None when no ACTIVE window exists
    at the end of the call (never opened, already revoked, or just expired).
    Only this job's session row is ever touched, so a transaction that holds
    the lock on job A's row cannot block open/revoke/lookup of job B.
    PostgreSQL uses ``SELECT ... FOR UPDATE``; on SQLite the whole database
    write transaction (BEGIN IMMEDIATE) provides equivalent serialization and
    FOR UPDATE is a no-op.
    """
    stmt = select(DebugSession).where(
        DebugSession.job_id == job_id,
        DebugSession.status == "ACTIVE",
    )
    if not _is_sqlite(session):
        stmt = stmt.with_for_update()
    rows = list(session.scalars(stmt).all())
    if not rows:
        return None
    # FOR UPDATE under READ COMMITTED re-evaluates the WHERE against the
    # latest row version after a lock wait; take whatever row survived.
    ds = rows[0]
    if _as_utc(ds.expires_at) <= now:
        # Lazy expiry inside a write transaction: persist EXPIRED so the
        # partial unique index frees the job for a fresh window.
        ds.status = "EXPIRED"
        session.flush()
        return None
    return ds


def _find_active(session: Session, job_id: str) -> DebugSession | None:
    return session.scalars(
        select(DebugSession).where(
            DebugSession.job_id == job_id,
            DebugSession.status == "ACTIVE",
        )
    ).first()


def open_debug(
    session: Session,
    job_id: str,
    quota_limit: int,
    expires_at: datetime | None = None,
    ttl_seconds: int | None = None,
) -> DebugSession:
    """Open a DEBUG window for one job.

    The job-scoped row lock serializes concurrent opens against this job
    only. An expired window is closed in the same transaction so a new one
    can be opened immediately; concurrent reopens of the same expired window
    contend on that row and at most one insert wins (the partial unique
    index is the final backstop -> losers get 409).
    """
    now = utcnow()
    existing = _lock_job_session(session, job_id, now)
    if existing is None:
        # The locking SELECT can legitimately return nothing when (a) the job
        # never had a window, or (b) under READ COMMITTED another waiter
        # already expired/revoked the row we would have locked, or (c) a
        # concurrent transaction already inserted the replacement. Re-check
        # the current committed state before inserting.
        existing = _find_active(session, job_id)
    if existing is not None:
        session.rollback()  # release the row lock taken above
        raise ServiceError(
            409,
            f"job {job_id!r} already has ACTIVE debug session "
            f"id={existing.id} (used {existing.quota_used}/{existing.quota_limit}); "
            "revoke it before opening a new one",
        )

    if expires_at is None and ttl_seconds is None:
        session.rollback()
        raise ServiceError(422, "one of expires_at / ttl_seconds is required")
    if expires_at is not None:
        deadline = _as_utc(expires_at)
    else:
        deadline = now + timedelta(seconds=ttl_seconds)
    if deadline <= now:
        session.rollback()
        raise ServiceError(422, "expires_at must be in the future")

    ds = DebugSession(
        job_id=job_id,
        status="ACTIVE",
        quota_limit=quota_limit,
        quota_used=0,
        expires_at=deadline,
    )
    session.add(ds)
    try:
        session.commit()
    except IntegrityError:
        # Concurrent open raced past the row lock; partial unique index wins.
        session.rollback()
        raise ServiceError(
            409,
            f"job {job_id!r} already has an ACTIVE debug session (race)",
        ) from None
    session.refresh(ds)
    return ds


def revoke_debug(session: Session, job_id: str, reason: str | None = None) -> DebugSession:
    """Revoke the job's ACTIVE window. Only this job's rows are locked.

    Race handling: after locating the window to close, re-read its row under
    the writer lock. If another transaction already replaced it with a new
    ACTIVE window, the revoke returns 409 and the new window keeps collecting
    DEBUG untouched.
    """
    now = utcnow()
    candidate = session.scalars(
        select(DebugSession).where(
            DebugSession.job_id == job_id,
            DebugSession.status == "ACTIVE",
        )
    ).first()
    if candidate is None:
        session.rollback()
        raise ServiceError(404, f"no ACTIVE debug session for job {job_id!r}")
    candidate_id = candidate.id

    # Re-read the exact row under FOR UPDATE (PG) / inside the write txn
    # (SQLite) so a concurrent replacement is visible before we write.
    session.expunge(candidate)
    if not _is_sqlite(session):
        locked = session.scalars(
            select(DebugSession)
            .where(DebugSession.id == candidate_id)
            .with_for_update()
        ).first()
    else:
        locked = session.get(DebugSession, candidate_id)

    if locked is None or locked.status != "ACTIVE":
        # The candidate row disappeared (FOR UPDATE re-evaluated under READ
        # COMMITTED after a lock wait) or was already closed. Either way the
        # window we located has been replaced; check whether a newer ACTIVE
        # window exists before answering.
        session.rollback()
        replacement = _find_active(session, job_id)
        if replacement is not None:
            raise ServiceError(
                409,
                f"session id={candidate_id} was replaced by ACTIVE session "
                f"id={replacement.id} before revoke was written; new window "
                "remains ACTIVE",
            )
        raise ServiceError(404, f"no ACTIVE debug session for job {job_id!r}")

    if _as_utc(locked.expires_at) <= now:
        # Deadline crossed between the two reads: close as EXPIRED, nothing
        # left to revoke.
        locked.status = "EXPIRED"
        session.commit()
        raise ServiceError(
            404,
            f"debug session id={locked.id} for job {job_id!r} already expired",
        )

    locked.status = "REVOKED"
    locked.revoke_reason = reason or "manually revoked"
    session.commit()
    session.refresh(locked)
    return locked


def list_sessions(session: Session, job_id: str | None = None) -> list[DebugSession]:
    """List sessions (optionally one job). Strictly read-only.

    Due-but-still-ACTIVE rows carry an effective EXPIRED view status (see
    ``effective_status``); no UPDATE/COMMIT is issued, so a locked row on any
    job cannot block this call.
    """
    stmt = select(DebugSession).order_by(DebugSession.id.desc())
    if job_id:
        stmt = stmt.where(DebugSession.job_id == job_id)
    rows = list(session.scalars(stmt).all())
    session.rollback()  # release the read snapshot; nothing was written
    return rows


def effective_status(ds: DebugSession) -> str:
    """Status shown by read endpoints: due ACTIVE windows read as EXPIRED.

    The stored row is never modified by a read; this only adjusts what the
    API serializes.
    """
    return _view_status(ds, utcnow())


def get_active_session(session: Session, job_id: str) -> DebugSession | None:
    """Return the job's genuinely-active window, or None. Read-only.

    A window whose deadline has passed (row still ACTIVE) is treated as
    absent here, without persisting the transition; write paths and ingestion
    persist EXPIRED lazily under the job-scoped row lock.
    """
    now = utcnow()
    ds = session.scalars(
        select(DebugSession).where(
            DebugSession.job_id == job_id,
            DebugSession.status == "ACTIVE",
        )
    ).first()
    if ds is not None and _as_utc(ds.expires_at) <= now:
        ds = None
    session.rollback()
    return ds


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------

# Fault-injection counter (test only). Every Nth *would-be-accepted* DEBUG
# insert raises, proving quota is not consumed when the insert fails.
_fail_counter = {"n": 0}


def reset_fail_counter() -> None:
    _fail_counter["n"] = 0


def _maybe_inject_insert_failure() -> None:
    nth = get_settings().fail_every_nth_debug
    if nth <= 0:
        return
    _fail_counter["n"] += 1
    if _fail_counter["n"] % nth == 0:
        raise RuntimeError(
            f"injected storage failure on DEBUG insert (attempt #{_fail_counter['n']})"
        )


def _lock_active_session(
    session: Session, job_id: str, now: datetime
) -> DebugSession | None:
    """Load the job's ACTIVE session with a writer row lock.

    PostgreSQL: SELECT ... FOR UPDATE blocks concurrent ingesters, so the
    check-then-increment of quota_used is serialized and cannot overshoot.
    SQLite: the whole database is write-locked during a write transaction,
    giving the same serialization (busy_timeout makes contenders wait).

    Returns a tuple (session_or_none, expired): when ``expired`` is True the
    caller must COMMIT (not roll back) so the lazy EXPIRED transition flushed
    here is persisted.
    """
    stmt = select(DebugSession).where(
        DebugSession.job_id == job_id,
        DebugSession.status == "ACTIVE",
    )
    if not _is_sqlite(session):
        stmt = stmt.with_for_update()
    ds = session.scalars(stmt).first()
    if ds is None:
        return None, False
    if _as_utc(ds.expires_at) <= now:
        # Deadline crossed inside this transaction; close it and reject. The
        # caller commits so the expiry transition is not rolled back.
        ds.status = "EXPIRED"
        session.flush()
        return None, True
    return ds, False


def ingest_one(
    session: Session,
    job_id: str,
    shard_id: str,
    level: str,
    message: str,
    generated_at: datetime | None,
) -> tuple[bool, str, int | None]:
    """Ingest one log line. Returns (accepted, reason, session_id).

    Rules:
      * INFO/WARNING/ERROR always pass, never consume quota.
      * DEBUG requires an ACTIVE session at *arrival* time, and the line's
        generated_at must fall inside that session's window. Delayed delivery
        of a line generated while the window was open is accepted; lines
        generated before the window opened or after it closed are rejected.
      * Quota check and increment happen in the SAME transaction as the row
        insert, under a row lock. Any failure rolls the whole transaction
        back, so quota is never charged for a line that was not stored.
    """
    now = utcnow()
    gen = _as_utc(generated_at) if generated_at else now
    level = level.upper()

    try:
        if level != "DEBUG":
            entry = LogEntry(
                job_id=job_id,
                shard_id=shard_id,
                level=level,
                message=message,
                generated_at=gen,
                stored_at=now,
                session_id=None,
            )
            session.add(entry)
            session.commit()
            return True, f"{level} stored (no quota charged)", None

        # ---- DEBUG path: single serialized transaction ---------------------
        ds, just_expired = _lock_active_session(session, job_id, now)
        if ds is None:
            if just_expired:
                # Persist the lazy EXPIRED transition flushed above; the DEBUG
                # line itself is still rejected.
                session.commit()
            else:
                session.rollback()
            return (
                False,
                "rejected: no ACTIVE debug session at arrival "
                "(never opened / revoked / expired)",
                None,
            )

        # Validity of the line's own generation timestamp against the window.
        if gen < _as_utc(ds.created_at):
            session.rollback()
            return (
                False,
                f"rejected: generated_at {gen.isoformat()} predates session "
                f"opened_at {_as_utc(ds.created_at).isoformat()}",
                None,
            )
        if gen > _as_utc(ds.expires_at):
            session.rollback()
            return (
                False,
                f"rejected: generated_at {gen.isoformat()} is after session "
                f"expires_at {_as_utc(ds.expires_at).isoformat()}",
                None,
            )

        remaining = ds.quota_limit - ds.quota_used
        if remaining <= 0:
            session.rollback()
            return (
                False,
                f"rejected: shared DEBUG quota exhausted "
                f"({ds.quota_used}/{ds.quota_limit})",
                None,
            )

        # Test-only fault injection happens BEFORE quota increment and inside
        # the transaction; rollback below leaves quota_used untouched.
        _maybe_inject_insert_failure()

        entry = LogEntry(
            job_id=job_id,
            shard_id=shard_id,
            level="DEBUG",
            message=message,
            generated_at=gen,
            stored_at=now,
            session_id=ds.id,
        )
        session.add(entry)
        session.flush()  # fail here (e.g. constraint) -> rollback, no charge
        ds.quota_used += 1
        session.commit()
        return (
            True,
            f"DEBUG stored under session {ds.id}; quota "
            f"{ds.quota_used}/{ds.quota_limit}",
            ds.id,
        )
    except OperationalError as exc:
        session.rollback()
        return False, f"storage error (rolled back, quota unchanged): {exc.orig}", None
    except Exception as exc:  # noqa: BLE001 - any insert failure must not charge
        session.rollback()
        return False, f"insert failed (rolled back, quota unchanged): {exc}", None


def query_logs(
    session: Session,
    job_id: str,
    include_debug: bool | None = None,
    level: str | None = None,
    limit: int = 200,
    offset: int = 0,
) -> tuple[list[LogEntry], bool, bool]:
    """Query stored logs for a job.

    DEBUG filtering rule: when the job has no ACTIVE debug session, DEBUG
    lines are filtered out of the response (they remain stored in the DB and
    reappear if a session is active again). INFO and other levels always show.
    Pass include_debug=true/false to override the automatic decision.
    """
    now = utcnow()
    active = session.scalars(
        select(DebugSession).where(
            DebugSession.job_id == job_id,
            DebugSession.status == "ACTIVE",
        )
    ).first()
    # A deadline already crossed means no active window, even if the row has
    # not been lazily persisted as EXPIRED yet. Pure read: nothing is written.
    debug_active = active is not None and _as_utc(active.expires_at) > now
    if include_debug is None:
        include_debug = debug_active

    stmt = select(LogEntry).where(LogEntry.job_id == job_id)
    if level:
        stmt = stmt.where(LogEntry.level == level.upper())
    if not include_debug:
        stmt = stmt.where(LogEntry.level != "DEBUG")
    stmt = stmt.order_by(LogEntry.generated_at.asc(), LogEntry.id.asc())
    stmt = stmt.limit(min(max(limit, 1), 1000)).offset(max(offset, 0))
    rows = list(session.scalars(stmt).all())
    return rows, debug_active, include_debug
