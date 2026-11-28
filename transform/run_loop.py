"""Rebuild the dbt models as soon as a new snapshot has fully landed.

Instead of running dbt on a blind timer (which can fire just before fresh data arrives
and then sleep on stale results), this watches raw.poll_runs. When a new poll appears,
it waits until every row that poll published is in raw.stream_snapshots (completeness
check, up to SETTLE_SECONDS), then runs `dbt build`. A fallback rebuild still happens
every DBT_INTERVAL_SECONDS so source-freshness checks keep running even if no data
arrives.
"""

from __future__ import annotations

import logging
import os
import subprocess
import time

import psycopg2

log = logging.getLogger("transform")

CHECK_SECONDS = int(os.environ.get("DBT_CHECK_SECONDS", "10"))
FALLBACK_SECONDS = int(os.environ.get("DBT_INTERVAL_SECONDS", "900"))
SETTLE_SECONDS = int(os.environ.get("DBT_SETTLE_SECONDS", "60"))

LATEST_POLL = """
select
    r.snapshot_id,
    r.streams_published,
    (select count(*) from raw.stream_snapshots s where s.snapshot_id = r.snapshot_id)
from raw.poll_runs r
order by r.polled_at desc
limit 1
"""


def connect():
    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        user=os.environ.get("POSTGRES_USER", "twitch"),
        password=os.environ.get("POSTGRES_PASSWORD", "twitch"),
        dbname=os.environ.get("POSTGRES_DB", "twitch"),
    )
    conn.autocommit = True
    return conn


def build(reason: str) -> bool:
    log.info("running dbt (%s)", reason)
    started = time.monotonic()
    subprocess.run(["dbt", "source", "freshness"], check=False)
    ok = subprocess.run(["dbt", "build"], check=False).returncode == 0
    log.info("dbt %s in %.0fs", "succeeded" if ok else "FAILED", time.monotonic() - started)
    return ok


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    log.info(
        "watching for new snapshots every %ds (fallback rebuild every %ds)",
        CHECK_SECONDS,
        FALLBACK_SECONDS,
    )
    conn = None
    last_built: str | None = None
    last_build_at = float("-inf")
    incomplete_since: float | None = None

    while True:
        try:
            if conn is None or conn.closed:
                conn = connect()
            with conn.cursor() as cur:
                cur.execute(LATEST_POLL)
                row = cur.fetchone()
        except psycopg2.Error as exc:
            log.warning("can't read raw.poll_runs yet: %s", exc)
            conn = None
            time.sleep(CHECK_SECONDS)
            continue

        snapshot_id, published, loaded = row if row else (None, 0, 0)
        new_data = snapshot_id is not None and snapshot_id != last_built

        if new_data and loaded < published:
            # The poll summary can arrive before the last rows; give the consumer a moment.
            incomplete_since = incomplete_since or time.monotonic()
            if time.monotonic() - incomplete_since < SETTLE_SECONDS:
                time.sleep(2)
                continue
            log.warning(
                "snapshot %s still has %d of %d rows after %ds; building anyway",
                snapshot_id, loaded, published, SETTLE_SECONDS,
            )
        incomplete_since = None

        overdue = time.monotonic() - last_build_at >= FALLBACK_SECONDS
        if new_data or overdue:
            build(f"new snapshot {snapshot_id}" if new_data else "scheduled fallback")
            last_built = snapshot_id
            last_build_at = time.monotonic()

        time.sleep(CHECK_SECONDS)


if __name__ == "__main__":
    main()
