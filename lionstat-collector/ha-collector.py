#!/usr/bin/env python3
"""
Lionstat local Home Assistant collector for BOSGAME E5.

Polls Home Assistant over localhost (127.0.0.1:8123, zero tunnel traffic) every
10 seconds, buffers filtered entity states in a bounded local SQLite WAL queue,
and batch-ships them to the Lionstat droplet every 2 minutes over an
authenticated POST. On internet or tunnel blips, samples keep accumulating in
SQLite and replay cleanly on reconnect with zero chart gaps.

Zero third-party dependencies (Python 3 stdlib only).
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

LOG = logging.getLogger("lionstat-ha-collector")

DEFAULT_HA_URL = "http://127.0.0.1:8123"
DEFAULT_DB_PATH = "/var/lib/lionstat-collector/queue.db"
DEFAULT_SAMPLE_INTERVAL_SEC = 10
DEFAULT_PUSH_INTERVAL_SEC = 120
DEFAULT_MAX_BATCH_SAMPLES = 120
DEFAULT_MAX_ROWS = 100_000
DEFAULT_MAX_AGE_HOURS = 72
DEFAULT_HTTP_TIMEOUT_SEC = 15
DEFAULT_USER_AGENT = "curl/8.5.0"

KEPT_ATTR_KEYS = ("unit_of_measurement", "friendly_name", "device_class")
DEFAULT_DOMAIN_PREFIXES = ("sensor.", "switch.")


def _clamp_int(raw: str | None, default: int, lo: int, hi: int) -> int:
    if raw is None or not raw.strip():
        return default
    try:
        val = int(raw.strip())
    except ValueError:
        return default
    return max(lo, min(hi, val))


def _parse_allowlist(raw: str | None) -> tuple[str, ...]:
    if not raw or not raw.strip():
        return ()
    return tuple(p.strip().lower() for p in raw.split(",") if p.strip())


@dataclass(frozen=True)
class CollectorConfig:
    ha_url: str
    ha_token: str
    ingest_url: str
    ingest_secret: str
    db_path: str = DEFAULT_DB_PATH
    sample_interval_sec: int = DEFAULT_SAMPLE_INTERVAL_SEC
    push_interval_sec: int = DEFAULT_PUSH_INTERVAL_SEC
    max_batch_samples: int = DEFAULT_MAX_BATCH_SAMPLES
    max_rows: int = DEFAULT_MAX_ROWS
    max_age_hours: int = DEFAULT_MAX_AGE_HOURS
    http_timeout_sec: int = DEFAULT_HTTP_TIMEOUT_SEC
    entity_allowlist: tuple[str, ...] = ()

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "CollectorConfig":
        e = env if env is not None else dict(os.environ)
        ha_url = (e.get("COLLECTOR_HA_URL") or DEFAULT_HA_URL).rstrip("/")
        ha_token = (e.get("COLLECTOR_HA_TOKEN") or e.get("HA_TOKEN") or "").strip()
        if not ha_token and _is_supervisor_core_url(ha_url):
            # Home Assistant OS add-on: Supervisor injects SUPERVISOR_TOKEN, which
            # authenticates against the http://supervisor/core API proxy.
            ha_token = (e.get("SUPERVISOR_TOKEN") or "").strip()
        ingest_url = (e.get("COLLECTOR_INGEST_URL") or "").strip()
        ingest_secret = (
            e.get("COLLECTOR_INGEST_SECRET") or e.get("LIONSTAT_INGEST_SECRET") or ""
        ).strip()
        if not ha_token:
            raise ValueError("COLLECTOR_HA_TOKEN (or HA_TOKEN) is required.")
        if not ingest_url:
            raise ValueError("COLLECTOR_INGEST_URL is required.")
        if len(ingest_secret) < 16:
            raise ValueError("COLLECTOR_INGEST_SECRET must be at least 16 characters.")
        return cls(
            ha_url=ha_url,
            ha_token=ha_token,
            ingest_url=ingest_url,
            ingest_secret=ingest_secret,
            db_path=(e.get("COLLECTOR_DB_PATH") or DEFAULT_DB_PATH).strip(),
            sample_interval_sec=_clamp_int(
                e.get("COLLECTOR_SAMPLE_INTERVAL_SEC"), DEFAULT_SAMPLE_INTERVAL_SEC, 5, 60
            ),
            push_interval_sec=_clamp_int(
                e.get("COLLECTOR_PUSH_INTERVAL_SEC"), DEFAULT_PUSH_INTERVAL_SEC, 30, 600
            ),
            max_batch_samples=_clamp_int(
                e.get("COLLECTOR_MAX_BATCH_SAMPLES"), DEFAULT_MAX_BATCH_SAMPLES, 1, 500
            ),
            max_rows=_clamp_int(
                e.get("COLLECTOR_MAX_ROWS"), DEFAULT_MAX_ROWS, 1_000, 1_000_000
            ),
            max_age_hours=_clamp_int(
                e.get("COLLECTOR_MAX_AGE_HOURS"), DEFAULT_MAX_AGE_HOURS, 1, 720
            ),
            http_timeout_sec=_clamp_int(
                e.get("COLLECTOR_HTTP_TIMEOUT_SEC"), DEFAULT_HTTP_TIMEOUT_SEC, 3, 60
            ),
            entity_allowlist=_parse_allowlist(e.get("COLLECTOR_ENTITY_ALLOWLIST")),
        )


def _is_supervisor_core_url(ha_url: str) -> bool:
    """True when ha_url points at the Home Assistant Supervisor Core API proxy."""
    lowered = ha_url.strip().lower().rstrip("/")
    return lowered in ("http://supervisor/core", "https://supervisor/core")


def should_keep_entity(entity_id: str, allowlist: Sequence[str] = ()) -> bool:
    eid = entity_id.strip().lower()
    if not eid or "." not in eid:
        return False
    if allowlist:
        return any(
            eid == pat[:-1] or eid.startswith(pat) if pat.endswith("*") else eid == pat or eid.startswith(pat)
            for pat in (p.rstrip("*") for p in allowlist)
            if pat
        )
    return eid.startswith(DEFAULT_DOMAIN_PREFIXES)


def compact_ha_states(
    raw_states: Iterable[dict[str, Any]], allowlist: Sequence[str] = ()
) -> list[dict[str, Any]]:
    kept: list[dict[str, Any]] = []
    for item in raw_states:
        if not isinstance(item, dict):
            continue
        entity_id = item.get("entity_id")
        state = item.get("state")
        if not isinstance(entity_id, str) or not isinstance(state, str):
            continue
        if not should_keep_entity(entity_id, allowlist):
            continue
        raw_attrs = item.get("attributes")
        attrs: dict[str, Any] = {}
        if isinstance(raw_attrs, dict):
            for key in KEPT_ATTR_KEYS:
                if key in raw_attrs and raw_attrs[key] is not None:
                    attrs[key] = raw_attrs[key]
        entry: dict[str, Any] = {
            "entity_id": entity_id,
            "state": state[:120],
            "attributes": attrs,
        }
        if isinstance(item.get("last_updated"), str):
            entry["last_updated"] = item["last_updated"]
        if isinstance(item.get("last_reported"), str):
            entry["last_reported"] = item["last_reported"]
        kept.append(entry)
    return kept


class SampleQueue:
    """Bounded SQLite WAL queue keyed by (sample_ts_ms, entity_id)."""

    def __init__(self, db_path: str, max_rows: int = DEFAULT_MAX_ROWS, max_age_hours: int = DEFAULT_MAX_AGE_HOURS):
        self.db_path = db_path
        self.max_rows = max_rows
        self.max_age_ms = max_age_hours * 3_600_000
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(db_path, timeout=10.0)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA auto_vacuum=INCREMENTAL")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS queued_samples (
                sample_ts_ms INTEGER NOT NULL,
                entity_id TEXT NOT NULL,
                state TEXT NOT NULL,
                attributes_json TEXT NOT NULL,
                last_updated TEXT,
                last_reported TEXT,
                PRIMARY KEY (sample_ts_ms, entity_id)
            ) WITHOUT ROWID
            """
        )
        self.conn.commit()
        self._prune_counter = 0

    def close(self) -> None:
        self.conn.close()

    def enqueue(self, sample_ts_ms: int, states: Sequence[dict[str, Any]], now_ms: int | None = None) -> int:
        if not states:
            return 0
        ts = int(sample_ts_ms)
        rows = [
            (
                ts,
                s["entity_id"],
                s["state"],
                json.dumps(s.get("attributes") or {}, separators=(",", ":")),
                s.get("last_updated"),
                s.get("last_reported"),
            )
            for s in states
        ]
        with self.conn:
            self.conn.executemany(
                """
                INSERT OR REPLACE INTO queued_samples
                (sample_ts_ms, entity_id, state, attributes_json, last_updated, last_reported)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        self.prune(now_ms if now_ms is not None else ts)
        return len(rows)

    def prune(self, now_ms: int) -> int:
        cutoff = int(now_ms) - self.max_age_ms
        removed = 0
        with self.conn:
            cur = self.conn.execute(
                "DELETE FROM queued_samples WHERE sample_ts_ms < ?", (cutoff,)
            )
            removed += cur.rowcount or 0
            total = self.conn.execute("SELECT COUNT(*) FROM queued_samples").fetchone()[0]
            if total > self.max_rows:
                excess = total - self.max_rows
                # Drop oldest full timestamps so a sample is never half-pruned.
                cur2 = self.conn.execute(
                    """
                    DELETE FROM queued_samples
                    WHERE sample_ts_ms IN (
                        SELECT sample_ts_ms FROM (
                            SELECT sample_ts_ms,
                                   SUM(cnt) OVER (ORDER BY sample_ts_ms ASC) AS cum_cnt
                            FROM (
                                SELECT sample_ts_ms, COUNT(*) AS cnt
                                FROM queued_samples
                                GROUP BY sample_ts_ms
                            )
                        )
                        WHERE cum_cnt - (SELECT MIN(c) FROM (SELECT COUNT(*) AS c FROM queued_samples GROUP BY sample_ts_ms)) < ?
                    )
                    """,
                    (excess,),
                )
                removed += cur2.rowcount or 0
                # Guarantee strict upper bound even if a single timestamp was huge.
                total_after = self.conn.execute("SELECT COUNT(*) FROM queued_samples").fetchone()[0]
                if total_after > self.max_rows:
                    cur3 = self.conn.execute(
                        """
                        DELETE FROM queued_samples
                        WHERE (sample_ts_ms, entity_id) IN (
                            SELECT sample_ts_ms, entity_id FROM queued_samples
                            ORDER BY sample_ts_ms ASC, entity_id ASC
                            LIMIT ?
                        )
                        """,
                        (total_after - self.max_rows,),
                    )
                    removed += cur3.rowcount or 0
        self._prune_counter += 1
        if removed > 0 and self._prune_counter % 20 == 0:
            self.conn.execute("PRAGMA incremental_vacuum(200)")
        return removed

    def peek_batch(self, max_samples: int = DEFAULT_MAX_BATCH_SAMPLES) -> list[dict[str, Any]]:
        ts_rows = self.conn.execute(
            "SELECT DISTINCT sample_ts_ms FROM queued_samples ORDER BY sample_ts_ms ASC LIMIT ?",
            (max(1, int(max_samples)),),
        ).fetchall()
        if not ts_rows:
            return []
        timestamps = [r[0] for r in ts_rows]
        placeholders = ",".join("?" for _ in timestamps)
        rows = self.conn.execute(
            f"""
            SELECT sample_ts_ms, entity_id, state, attributes_json, last_updated, last_reported
            FROM queued_samples
            WHERE sample_ts_ms IN ({placeholders})
            ORDER BY sample_ts_ms ASC, entity_id ASC
            """,
            timestamps,
        ).fetchall()
        grouped: dict[int, list[dict[str, Any]]] = {t: [] for t in timestamps}
        for ts, eid, st, attrs_json, last_upd, last_rep in rows:
            try:
                attrs = json.loads(attrs_json)
            except json.JSONDecodeError:
                attrs = {}
            entry: dict[str, Any] = {
                "entity_id": eid,
                "state": st,
                "attributes": attrs,
            }
            if last_upd:
                entry["last_updated"] = last_upd
            if last_rep:
                entry["last_reported"] = last_rep
            grouped[ts].append(entry)
        return [{"t": t, "states": grouped[t]} for t in timestamps if grouped[t]]

    def delete_timestamps(self, timestamps: Sequence[int]) -> int:
        if not timestamps:
            return 0
        placeholders = ",".join("?" for _ in timestamps)
        with self.conn:
            cur = self.conn.execute(
                f"DELETE FROM queued_samples WHERE sample_ts_ms IN ({placeholders})",
                list(timestamps),
            )
            return cur.rowcount or 0

    def count(self) -> int:
        return int(self.conn.execute("SELECT COUNT(*) FROM queued_samples").fetchone()[0])


def fetch_ha_states(cfg: CollectorConfig) -> list[dict[str, Any]]:
    req = urllib.request.Request(
        f"{cfg.ha_url}/api/states",
        method="GET",
        headers={
            "Authorization": f"Bearer {cfg.ha_token}",
            "Accept": "application/json",
            "User-Agent": DEFAULT_USER_AGENT,
        },
    )
    with urllib.request.urlopen(req, timeout=cfg.http_timeout_sec) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HA returned HTTP {resp.status}")
        data = json.loads(resp.read().decode("utf-8"))
        if not isinstance(data, list):
            raise RuntimeError("HA /api/states did not return a JSON array")
        return compact_ha_states(data, cfg.entity_allowlist)


def post_batch(cfg: CollectorConfig, samples: Sequence[dict[str, Any]]) -> dict[str, Any]:
    payload = json.dumps({"samples": list(samples)}, separators=(",", ":")).encode("utf-8")
    req = urllib.request.Request(
        cfg.ingest_url,
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {cfg.ingest_secret}",
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": DEFAULT_USER_AGENT,
        },
    )
    with urllib.request.urlopen(req, timeout=cfg.http_timeout_sec) as resp:
        body = json.loads(resp.read().decode("utf-8"))
        if resp.status not in (200, 201) or not isinstance(body, dict) or not body.get("ok"):
            raise RuntimeError(f"Ingest rejected batch (HTTP {resp.status})")
        return body


class HaCollector:
    """Coordinates 10s local HA sampling and 2m batch-shipping with backoff."""

    def __init__(
        self,
        cfg: CollectorConfig,
        queue: SampleQueue,
        fetch_fn: Callable[[CollectorConfig], list[dict[str, Any]]] = fetch_ha_states,
        post_fn: Callable[[CollectorConfig, Sequence[dict[str, Any]]], dict[str, Any]] = post_batch,
        now_ms_fn: Callable[[], int] = lambda: int(time.time() * 1000),
    ):
        self.cfg = cfg
        self.queue = queue
        self.fetch_fn = fetch_fn
        self.post_fn = post_fn
        self.now_ms_fn = now_ms_fn
        self.consecutive_push_failures = 0
        self.next_push_at_ms = 0

    def sample_once(self) -> int:
        now_ms = self.now_ms_fn()
        try:
            states = self.fetch_fn(self.cfg)
        except Exception as exc:
            LOG.warning("Local HA sample failed: %s", type(exc).__name__)
            return 0
        stored = self.queue.enqueue(now_ms, states, now_ms=now_ms)
        LOG.debug("Buffered %d entities at %d (queue=%d)", stored, now_ms, self.queue.count())
        return stored

    def push_pending(self, max_batches: int = 5) -> int:
        now_ms = self.now_ms_fn()
        if now_ms < self.next_push_at_ms:
            return 0
        pushed_samples = 0
        for _ in range(max(1, max_batches)):
            batch = self.queue.peek_batch(self.cfg.max_batch_samples)
            if not batch:
                break
            try:
                self.post_fn(self.cfg, batch)
            except Exception as exc:
                self.consecutive_push_failures += 1
                backoff_sec = min(
                    self.cfg.push_interval_sec,
                    15 * (2 ** min(self.consecutive_push_failures - 1, 4)),
                )
                self.next_push_at_ms = self.now_ms_fn() + backoff_sec * 1000
                LOG.warning(
                    "Batch push failed (%s); %d queued rows kept, retry in %ds",
                    type(exc).__name__,
                    self.queue.count(),
                    backoff_sec,
                )
                return pushed_samples
            timestamps = [s["t"] for s in batch]
            self.queue.delete_timestamps(timestamps)
            pushed_samples += len(batch)
            self.consecutive_push_failures = 0
        self.next_push_at_ms = self.now_ms_fn() + self.cfg.push_interval_sec * 1000
        if pushed_samples:
            LOG.info("Pushed %d samples (remaining queue rows=%d)", pushed_samples, self.queue.count())
        return pushed_samples

    def run_forever(self) -> None:
        stop = False

        def _handle_stop(_signum: int, _frame: Any) -> None:
            nonlocal stop
            stop = True

        signal.signal(signal.SIGTERM, _handle_stop)
        signal.signal(signal.SIGINT, _handle_stop)

        self.next_push_at_ms = self.now_ms_fn() + self.cfg.push_interval_sec * 1000
        LOG.info(
            "Starting Lionstat local HA collector (sample=%ds, push=%ds, db=%s)",
            self.cfg.sample_interval_sec,
            self.cfg.push_interval_sec,
            self.cfg.db_path,
        )
        while not stop:
            loop_start = time.monotonic()
            self.sample_once()
            if self.now_ms_fn() >= self.next_push_at_ms:
                self.push_pending()
            elapsed = time.monotonic() - loop_start
            sleep_sec = max(0.2, self.cfg.sample_interval_sec - elapsed)
            # Wake quickly on SIGTERM
            end_at = time.monotonic() + sleep_sec
            while not stop and time.monotonic() < end_at:
                time.sleep(min(0.5, max(0.0, end_at - time.monotonic())))
        LOG.info("Shutting down collector cleanly (queued rows=%d)", self.queue.count())


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("COLLECTOR_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        cfg = CollectorConfig.from_env()
    except ValueError as exc:
        LOG.error("Configuration error: %s", exc)
        return 2
    queue = SampleQueue(cfg.db_path, max_rows=cfg.max_rows, max_age_hours=cfg.max_age_hours)
    try:
        HaCollector(cfg, queue).run_forever()
    finally:
        queue.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
