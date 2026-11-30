"""End-to-end verification of the DEBUG-window expiry/locking requirements.

Run against the Docker Compose stack (or any live deployment):

    docker compose up --build -d
    python -I scripts/pg_verify.py http://localhost:8000

It exercises over real HTTP with PostgreSQL behind the API:

  1. read-only expiry view: a due ACTIVE window lists as EXPIRED and has no
     active-window endpoint, while its stored row is not rewritten;
  2. same-job reopen after expiry: many concurrent reopens -> exactly one
     201, all others 409, old row persisted EXPIRED, new window keeps
     collecting DEBUG;
  3. cross-job lock independence: while a transaction holds the row lock on
     job A's expired session, open / revoke / active-lookup / list for other
     jobs all return normally and never wait on A.

Scenarios needing direct Postgres row locks require a DSN (--dsn or
PG_VERIFY_DSN; defaults to the compose credentials). Without a reachable DSN
the HTTP-only scenarios (1, 2) still run. The deeper revoke-vs-replace 409
race is covered deterministically in tests/test_postgres_locking.py.
"""
from __future__ import annotations

import argparse
import os
import sys
import threading
import time

import httpx

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None

_PREFIX = "verify"  # made unique per run in main()


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
    if not cond:
        raise SystemExit(1)


def open_window(c: httpx.Client, job: str, quota: int = 5, ttl: int = 3600):
    r = c.post(
        "/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": quota, "ttl_seconds": ttl},
    )
    check(f"open window for {job}", r.status_code == 201, r.text)
    return r.json()


def backdate(dsn: str, sid: int) -> None:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE debug_sessions SET expires_at = now() - interval '10 second' "
            "WHERE id = %s",
            (sid,),
        )
        conn.commit()


def stored_status(dsn: str, sid: int) -> str:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT status FROM debug_sessions WHERE id = %s", (sid,))
        return cur.fetchone()[0]


def scenario_readonly_expiry_view(c: httpx.Client, dsn: str | None) -> None:
    job = f"{_PREFIX}-expiry-view"
    sid = open_window(c, job)["id"]
    if dsn:
        backdate(dsn, sid)
    else:  # HTTP-only fallback: a 1s TTL window expires naturally
        c.post(f"/api/v1/debug/sessions/{job}/revoke")
        sid = open_window(c, job, ttl=1)["id"]
        time.sleep(1.2)

    lst = c.get("/api/v1/debug/sessions", params={"job_id": job}).json()
    row = next(x for x in lst if x["id"] == sid)
    check("due ACTIVE window lists as EXPIRED", row["status"] == "EXPIRED", str(row))

    r = c.get(f"/api/v1/debug/sessions/{job}/active")
    check("active endpoint hides due window", r.status_code == 404, r.text)

    if dsn:
        check(
            "read endpoints did not rewrite the stored row",
            stored_status(dsn, sid) == "ACTIVE",
        )

    r = c.post(
        "/api/v1/debug/sessions",
        json={"job_id": job, "quota_limit": 3, "ttl_seconds": 300},
    )
    check("reopen after deadline -> 201", r.status_code == 201, r.text)
    if dsn:
        check(
            "reopen persisted old window as EXPIRED",
            stored_status(dsn, sid) == "EXPIRED",
        )


def scenario_concurrent_reopen(c: httpx.Client, dsn: str | None) -> None:
    job = f"{_PREFIX}-concurrent-reopen"
    old = open_window(c, job)["id"]
    if dsn:
        backdate(dsn, old)
    else:  # HTTP-only fallback: revoke first, then race the reopen
        c.post(f"/api/v1/debug/sessions/{job}/revoke")

    n = 8
    gate = threading.Event()
    outcomes: list[int] = []
    lock = threading.Lock()

    def reopen(i: int):
        gate.wait(timeout=30)
        r = c.post(
            "/api/v1/debug/sessions",
            json={"job_id": job, "quota_limit": 10 + i, "ttl_seconds": 300},
            timeout=30,
        )
        with lock:
            outcomes.append(r.status_code)

    threads = [threading.Thread(target=reopen, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    gate.set()
    for t in threads:
        t.join(timeout=60)

    wins = [x for x in outcomes if x == 201]
    conflicts = [x for x in outcomes if x == 409]
    check(
        "concurrent reopen: exactly one winner",
        len(wins) == 1 and len(conflicts) == n - 1,
        str(outcomes),
    )

    active = c.get(f"/api/v1/debug/sessions/{job}/active").json()
    r = c.post(
        "/api/v1/logs",
        json={
            "logs": [
                {
                    "job_id": job,
                    "shard_id": "s0",
                    "level": "DEBUG",
                    "message": "new window accepts DEBUG",
                }
            ]
        },
    )
    check(
        "winning window keeps collecting DEBUG",
        r.json()["accepted"] == 1
        and r.json()["results"][0]["session_id"] == active["id"],
        r.text,
    )


def scenario_cross_job_lock(c: httpx.Client, dsn: str) -> None:
    """Hold job A's expired session row locked; other jobs must be unaffected."""
    job_a = f"{_PREFIX}-job-A-locked"
    job_b = f"{_PREFIX}-job-B-free"
    sid_a = open_window(c, job_a)["id"]
    open_window(c, job_b)
    backdate(dsn, sid_a)

    ready = threading.Event()
    release = threading.Event()

    def hold_lock():
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT id FROM debug_sessions WHERE id = %s FOR UPDATE",
                (sid_a,),
            )
            cur.fetchone()
            ready.set()
            release.wait(timeout=30)
            conn.rollback()

    t = threading.Thread(target=hold_lock)
    t.start()
    check("lock holder ready", ready.wait(timeout=10))
    try:
        r = c.post(
            "/api/v1/debug/sessions",
            json={"job_id": f"{_PREFIX}-job-B2", "quota_limit": 2, "ttl_seconds": 60},
            timeout=10,
        )
        check("open for another job not blocked by A's lock", r.status_code == 201, r.text)

        r = c.post(f"/api/v1/debug/sessions/{job_b}/revoke", timeout=10)
        check("revoke for another job not blocked", r.status_code == 200, r.text)

        r = c.get(f"/api/v1/debug/sessions/{job_b}/active", timeout=10)
        check("active lookup for another job not blocked", r.status_code == 404)

        r = c.get("/api/v1/debug/sessions", timeout=10)
        check("session list (all jobs) not blocked", r.status_code == 200)
        view = {x["id"]: x["status"] for x in r.json()}
        check("locked due row reads EXPIRED in list", view.get(sid_a) == "EXPIRED")
        check("stored row untouched while locked", stored_status(dsn, sid_a) == "ACTIVE")
    finally:
        release.set()
        t.join(timeout=10)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("base_url", nargs="?", default="http://127.0.0.1:8000")
    ap.add_argument(
        "--dsn",
        default=os.environ.get(
            "PG_VERIFY_DSN",
            "postgresql://debug:debugpass@localhost:5432/debuglogs",
        ),
        help="Postgres DSN for lock scenarios (compose default if reachable).",
    )
    args = ap.parse_args()

    # Unique job prefix per run so repeated runs never collide on old data.
    run_tag = f"{int(time.time() * 1000)}-{os.getpid()}"
    global _PREFIX
    _PREFIX = f"verify-{run_tag}"

    c = httpx.Client(base_url=args.base_url.rstrip("/"), timeout=30)
    for _ in range(30):
        try:
            if c.get("/health").status_code == 200:
                break
        except httpx.TransportError:
            time.sleep(1)
    else:
        print("API not reachable:", args.base_url)
        return 1

    dsn = args.dsn if psycopg is not None else None
    if dsn:
        try:
            with psycopg.connect(dsn, connect_timeout=3) as conn:
                conn.execute("SELECT 1")
        except Exception as e:  # noqa: BLE001
            print(f"[info] Postgres DSN unreachable ({e}); running HTTP-only checks")
            dsn = None

    scenario_readonly_expiry_view(c, dsn)
    scenario_concurrent_reopen(c, dsn)
    if dsn:
        scenario_cross_job_lock(c, dsn)
    else:
        print("[info] skipping cross-job row-lock scenario (no Postgres DSN)")

    print("\nALL VERIFICATION CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
