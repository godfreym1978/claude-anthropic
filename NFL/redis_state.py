"""
================================================================================
Module:       redis_state.py
Role:         Crash-Proof Per-Game Ephemeral State & Halftime TTL Snooze Store
Spec / ADRs:  NFL/SPEC.md (v4.1 | ADR-012, ADR-013, ADR-018)
Model:        None (Deterministic Infrastructure Helper)
Integrations: Homelab Redis Server (via redis.asyncio), NFL/.env (REDIS_URL)
Description:  Loads REDIS_URL from git-ignored NFL/.env (or shell env) and replaces
              fragile in-memory Python dicts/deques/sets with Redis keys backed by
              native TTLs so stopping or restarting the NFL monitor mid-game loses
              zero state and never re-fires old quarter summaries:
                - nfl:snapshot:<game_id>    (STRING JSON, 24h TTL)
                - nfl:alerts:<game_id>      (LIST JSON, bounded to last 3, 24h TTL)
                - nfl:milestones:<game_id>  (SET of END_Q1/HALFTIME/END_Q3/FINAL, 24h TTL)
                - nfl:snooze:<game_id>      (STRING lock, auto-expiring 600s / 10m TTL)
Usage:        python3 -u NFL/redis_state.py --test      # Verify .env -> Redis & TTLs
              python3 -u NFL/redis_state.py --inspect   # Inspect live nfl:* keys & TTLs
================================================================================
"""

import argparse
import asyncio
import json
import os
from urllib.parse import urlparse

from vault_config import load_dotenv_file

try:
    import redis.asyncio as aioredis
except ImportError as exc:
    raise RuntimeError(
        "The 'redis' package is not installed in your active virtualenv. "
        "Run: pip install redis"
    ) from exc

STATE_TTL_SEC = 86_400       # 24-hour retention for game snapshots, alerts, and milestones
HALFTIME_SNOOZE_SEC = 600    # 10-minute auto-expiring cooldown during 15-minute NFL halftime
MAX_RECENT_ALERTS = 3


# -----------------------------------------------------------------------------
# Safe Redis URL Display Formatter
# Formats REDIS_URL into a clean host:port/db label (stripping any credentials)
# for safe startup connection logs.
# -----------------------------------------------------------------------------
def _safe_redis_label(redis_url: str) -> str:
    """Return a credential-free scheme://host:port/db string for console logs."""
    parsed = urlparse(redis_url)
    host = parsed.hostname or "localhost"
    port = parsed.port or 6379
    db_path = parsed.path or "/0"
    return f"{parsed.scheme or 'redis'}://{host}:{port}{db_path}"


class RedisGameStateStore:
    """Async Redis adapter managing per-game snapshots, alert memory, milestones, and snoozes."""

    def __init__(self, redis_url: str):
        self.redis_url = redis_url
        self._display_url = _safe_redis_label(redis_url)
        self._redis = aioredis.from_url(
            redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
        )

    # -------------------------------------------------------------------------
    # Environment Factory Constructor
    # Reads REDIS_URL from git-ignored NFL/.env and initializes the async store.
    # -------------------------------------------------------------------------
    @classmethod
    def from_env(cls) -> "RedisGameStateStore":
        """Load REDIS_URL from NFL/.env (or shell environment)."""
        load_dotenv_file()
        redis_url = os.environ.get("REDIS_URL", "").strip()
        if not redis_url:
            raise RuntimeError(
                "REDIS_URL is not set in NFL/.env (e.g., REDIS_URL=redis://<host>:6379/0)."
            )
        return cls(redis_url=redis_url)

    async def __aenter__(self) -> "RedisGameStateStore":
        """Verify Redis connectivity on async context entry."""
        await self.verify_connection()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        """Close the async Redis connection pool cleanly on exit."""
        await self.close()

    # -------------------------------------------------------------------------
    # Startup Redis Health Check (PING)
    # Confirms the homelab Redis server is reachable before polling begins.
    # -------------------------------------------------------------------------
    async def verify_connection(self) -> None:
        """Execute an async Redis PING and print connection confirmation."""
        await self._redis.ping()
        print(f"  [REDIS] Connected to {self._display_url} (PING OK)")

    async def close(self) -> None:
        """Close the underlying async Redis client socket."""
        await self._redis.aclose()

    # --- Key Helpers ---
    @staticmethod
    def _snapshot_key(game_id: str) -> str:
        return f"nfl:snapshot:{game_id}"

    @staticmethod
    def _alerts_key(game_id: str) -> str:
        return f"nfl:alerts:{game_id}"

    @staticmethod
    def _milestones_key(game_id: str) -> str:
        return f"nfl:milestones:{game_id}"

    @staticmethod
    def _snooze_key(game_id: str) -> str:
        return f"nfl:snooze:{game_id}"

    # -------------------------------------------------------------------------
    # 1. Last Scoreboard Snapshot Persistence (24h TTL)
    # Saves and restores the last evaluated scoreboard state per game_id so a
    # mid-game restart resumes smoothly without losing score/play baselines.
    # -------------------------------------------------------------------------
    async def get_prev_snapshot(self, game_id: str) -> dict | None:
        """Fetch the last persisted scoreboard snapshot for `game_id`, or None."""
        raw = await self._redis.get(self._snapshot_key(game_id))
        return json.loads(raw) if raw else None

    async def set_prev_snapshot(self, game_id: str, snapshot: dict) -> None:
        """Store the latest scoreboard snapshot for `game_id` with a 24-hour TTL."""
        await self._redis.set(
            self._snapshot_key(game_id),
            json.dumps(snapshot),
            ex=STATE_TTL_SEC,
        )

    # -------------------------------------------------------------------------
    # 2. Bounded Last-3 Alert Memory (Atomic RPUSH + LTRIM -3 -1, 24h TTL)
    # Keeps strictly the 3 most recent dispatched alerts per game in Redis so
    # Claude can deduplicate extra-point (PAT) kicks and same-drive red-zone plays.
    # -------------------------------------------------------------------------
    async def get_recent_alerts(self, game_id: str) -> list[dict]:
        """Return up to the last 3 dispatched alert records for `game_id`."""
        items = await self._redis.lrange(self._alerts_key(game_id), 0, -1)
        return [json.loads(item) for item in items]

    async def push_recent_alert(self, game_id: str, alert_record: dict) -> None:
        """Atomically append an alert, trim list to last 3 items, and refresh 24h TTL."""
        key = self._alerts_key(game_id)
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.rpush(key, json.dumps(alert_record))
            pipe.ltrim(key, -MAX_RECENT_ALERTS, -1)
            pipe.expire(key, STATE_TTL_SEC)
            await pipe.execute()

    # -------------------------------------------------------------------------
    # 3. Completed Period & Bulletin Milestones Set (24h TTL)
    # Tracks END_Q1, HALFTIME, END_Q3, FINAL, and BULLETIN_PUBLISHED in a Redis
    # SET so quarter summaries and post-game articles never fire twice.
    # -------------------------------------------------------------------------
    async def get_completed_milestones(self, game_id: str) -> set[str]:
        """Return the set of completed milestone markers for `game_id`."""
        members = await self._redis.smembers(self._milestones_key(game_id))
        return set(members)

    async def add_completed_milestones(self, game_id: str, *milestones: str) -> None:
        """Add one or more milestone labels to the game's Redis SET (24h TTL)."""
        if not milestones:
            return
        key = self._milestones_key(game_id)
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.sadd(key, *milestones)
            pipe.expire(key, STATE_TTL_SEC)
            await pipe.execute()

    # -------------------------------------------------------------------------
    # 4. Auto-Expiring 10-Minute Halftime Snooze Lock (EX 600s, ADR-013)
    # Pauses per-game polling for 10 minutes during the 15-minute NFL halftime
    # break, with early wake-up deletion if Q3 kicks off ahead of schedule.
    # -------------------------------------------------------------------------
    async def set_halftime_snooze(
        self, game_id: str, matchup: str, ttl_sec: int = HALFTIME_SNOOZE_SEC
    ) -> None:
        """Activate an auto-expiring 600-second Halftime snooze key for `game_id`."""
        await self._redis.set(self._snooze_key(game_id), matchup, ex=ttl_sec)

    async def get_halftime_snooze_ttl(self, game_id: str) -> int:
        """Return remaining Halftime snooze seconds (>0 if active, 0 if expired)."""
        ttl = await self._redis.ttl(self._snooze_key(game_id))
        return ttl if ttl and ttl > 0 else 0

    async def clear_halftime_snooze(self, game_id: str) -> None:
        """Delete the Halftime snooze lock early when Q3 play resumes."""
        await self._redis.delete(self._snooze_key(game_id))

    # -------------------------------------------------------------------------
    # Live Key Inspector & End-to-End TTL Self-Test (--inspect / --test)
    # Provides CLI verification of active nfl:* keys, LTRIM bounds, and TTLs.
    # -------------------------------------------------------------------------
    async def inspect_live_keys(self) -> None:
        """Scan and print all live `nfl:*` Redis keys with types and remaining TTLs."""
        keys = sorted([k async for k in self._redis.scan_iter(match="nfl:*")])
        if not keys:
            print("  [REDIS] No active 'nfl:*' keys currently stored.")
            return
        print(f"  [REDIS] Found {len(keys)} active 'nfl:*' key(s):")
        for key in keys:
            key_type = await self._redis.type(key)
            ttl = await self._redis.ttl(key)
            print(f"    - {key:<32} (type={key_type:<6}, remaining_ttl={ttl}s)")

    async def run_self_test(self) -> None:
        """Verify snapshot persistence, 3-item LTRIM cap, milestone SET, and 600s TTL."""
        test_gid = "selftest_999"
        try:
            await self.set_prev_snapshot(test_gid, {"game_id": test_gid, "matchup": "KC @ BUF", "quarter": 2})
            snap = await self.get_prev_snapshot(test_gid)
            assert snap and snap["matchup"] == "KC @ BUF", "Snapshot round-trip mismatch"

            # Verify LTRIM bounds alerts strictly to last 3 even after pushing 4
            for i in range(1, 5):
                await self.push_recent_alert(test_gid, {"seq": i, "headline": f"Alert #{i}"})
            alerts = await self.get_recent_alerts(test_gid)
            assert [a["seq"] for a in alerts] == [2, 3, 4], f"Expected [2, 3, 4], got {alerts}"

            await self.add_completed_milestones(test_gid, "END_Q1", "HALFTIME")
            milestones = await self.get_completed_milestones(test_gid)
            assert milestones == {"END_Q1", "HALFTIME"}, f"Unexpected milestones: {milestones}"

            await self.set_halftime_snooze(test_gid, "KC @ BUF", ttl_sec=HALFTIME_SNOOZE_SEC)
            snooze_ttl = await self.get_halftime_snooze_ttl(test_gid)
            assert 0 < snooze_ttl <= HALFTIME_SNOOZE_SEC, f"Unexpected snooze TTL: {snooze_ttl}"

            print(
                f"  [REDIS SELF-TEST] Snapshot, bounded 3-alert LTRIM ({[a['seq'] for a in alerts]}), "
                f"milestone SET ({sorted(milestones)}), and {snooze_ttl}s Halftime TTL verified!"
            )
        finally:
            await self._redis.delete(
                self._snapshot_key(test_gid),
                self._alerts_key(test_gid),
                self._milestones_key(test_gid),
                self._snooze_key(test_gid),
            )


async def _run_cli(run_test: bool, run_inspect: bool) -> None:
    async with RedisGameStateStore.from_env() as store:
        if run_test:
            await store.run_self_test()
        if run_inspect:
            await store.inspect_live_keys()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Homelab Redis State & Halftime TTL Helper")
    parser.add_argument("--test", action="store_true", help="Run .env REDIS_URL round-trip self-test")
    parser.add_argument("--inspect", action="store_true", help="List live nfl:* keys and remaining TTLs")
    cli_args = parser.parse_args()

    if cli_args.test or cli_args.inspect:
        asyncio.run(_run_cli(cli_args.test, cli_args.inspect))
    else:
        parser.print_help()
