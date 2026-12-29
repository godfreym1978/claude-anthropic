"""
================================================================================
Module:       nfl_sunday_agent.py
Role:         Single Coordinating Async Orchestrator & Multi-Agent Newsroom
Spec / ADRs:  NFL/SPEC.md (v4.1 | ADR-001..ADR-018)
Models:       claude-haiku-4-5 (GameAgent live alerts + QuarterSummaryAgent tables)
              claude-sonnet-4-6 (SportscasterAgent 3-paragraph prose + footnote)
Integrations: ESPN Scoreboard REST API, vault_config.py (Vault KV v2 secrets),
              redis_state.py (24h state & 600s Halftime TTL snooze),
              kafka_events.py (3-Node Apache Kafka 4.0.0 24h highlight stream),
              quarter_summary_agent.py, sportscaster_agent.py
Description:  Single-command NFL telemetry and automated newsroom coordinator:
                1. Loads ANTHROPIC_API_KEY from HashiCorp Vault into memory.
                2. Persists crash-proof per-game state & 10-min Halftime TTL
                   snoozes in Redis, filtering routine plays locally at 0 tokens.
                3. Dispatches live high-urgency play alerts on Haiku 4.5 and
                   streams distilled PLAY_HIGHLIGHT events onto 3-node Kafka.
                4. Delegates END_Q1 / HALFTIME / END_Q3 / FINAL tabular ASCII
                   box-score cards to QuarterSummaryAgent (Haiku 4.5) and
                   streams structured QUARTER_SUMMARY cards onto Kafka.
                5. Schedules SportscasterAgent (Sonnet 4.6) as a non-blocking
                   background sub-agent 30 seconds after FINAL (allowing ESPN's
                   final-play box-score totals to settle) to read the 24h Kafka
                   timeline and save a 3-paragraph prose bulletin + deterministic
                   Markdown tabular footnote in `NFL/bulletins/`.
Usage:        python3 -u NFL/nfl_sunday_agent.py
================================================================================
"""

import asyncio
import json
import re
import time
import urllib.request
from anthropic import AsyncAnthropic

from kafka_events import KafkaEventBus
from quarter_summary_agent import QuarterSummaryAgent, SUMMARY_MODEL_ID, detect_new_milestone
from redis_state import HALFTIME_SNOOZE_SEC, RedisGameStateStore
from sportscaster_agent import SPORTSCASTER_MODEL_ID, SportscasterAgent
from vault_config import fetch_anthropic_api_key

# Public ESPN NFL Scoreboard endpoint (no API key required)
ESPN_SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard"

# Economical live model policy (ADR-006: Haiku 4.5 for fast real-time alerting)
LIVE_ALERT_MODEL_ID = "claude-haiku-4-5"

# Settle window after FINAL before running SportscasterAgent so ESPN boxscore tallies last play
POSTGAME_SETTLE_DELAY_SEC = 30

# Pre-game / non-live ESPN statuses (any started game that is not Final is treated as active,
# including "In Progress", "Two-Minute Warning", "End of Period", "Halftime", "End of Regulation", "Overtime")
INACTIVE_PREGAME_STATUSES = {"Scheduled", "Pre-Game", "Postponed", "Canceled"}

# Deterministic Regex Gates (ADR-007: Filter routine plays & PATs at 0 tokens)
PAT_PLAY_RE = re.compile(r"\bextra point is (?:good|no good)\b", re.IGNORECASE)
HIGH_IMPACT_PLAY_RE = re.compile(
    r"\b(touchdown|intercept(?:ed|ion)|fumbles?|blocked|safety|onside)\b",
    re.IGNORECASE,
)

# 1. Define Real-Time Alert Tools (CCA-F Domain 3 & 4: Strict JSON Schemas + Clear Boundaries)
TOOLS = [
    {
        "name": "classify_game_event",
        "description": (
            "REQUIRED FIRST STEP. Classify the detected NFL game state change into a structured "
            "event category before deciding whether to send an alert. Routine 1-point PAT kicks "
            "after an already-alerted touchdown or subsequent plays within an already-alerted "
            "red-zone trip MUST be classified as ROUTINE_UPDATE with LOW urgency."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "game_id": {"type": "string"},
                "matchup": {"type": "string", "description": "e.g., 'KC @ BUF'"},
                "event_type": {
                    "type": "string",
                    "enum": [
                        "TOUCHDOWN",
                        "LEAD_CHANGE",
                        "RED_ZONE_THREAT",
                        "TWO_MINUTE_DRILL",
                        "FINAL_UPSET",
                        "ROUTINE_UPDATE",
                    ],
                },
                "urgency": {"type": "string", "enum": ["HIGH", "MEDIUM", "LOW"]},
                "key_player": {
                    "type": ["string", "null"],
                    "description": "Name of player involved if mentioned in last play, otherwise null.",
                },
            },
            "required": ["game_id", "matchup", "event_type", "urgency", "key_player"],
            "additionalProperties": False,
        },
    },
    {
        "name": "dispatch_alert",
        "description": (
            "Send a push notification or webhook alert ONLY for genuinely new HIGH urgency events "
            "(touchdowns, lead changes, initial red-zone entries, 4th-quarter <2:00 two-minute drills, "
            "or final upsets). Never call for ROUTINE_UPDATE or events already covered in recent_alerts."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "headline": {"type": "string", "description": "Punchy <80 char alert headline"},
                "summary": {
                    "type": "string",
                    "description": "2-sentence context including down, distance, and clock",
                },
                "channel": {"type": "string", "enum": ["mobile_push", "console_log"]},
            },
            "required": ["headline", "summary", "channel"],
            "additionalProperties": False,
        },
    },
]


# -----------------------------------------------------------------------------
# Live Game Lifecycle Filter
# Treats any kicked-off NFL game that has not reached "Final" (including quarter
# breaks, Halftime, Two-Minute Warning, and Overtime) as actively monitored.
# -----------------------------------------------------------------------------
def is_game_active(status: str) -> bool:
    """Return True if an ESPN game has started and has not yet reached Final."""
    if not status or status in INACTIVE_PREGAME_STATUSES:
        return False
    return not status.startswith("Final")


# -----------------------------------------------------------------------------
# Deterministic ESPN Scoreboard Poller (ADR-001)
# Fetches the weekly NFL scoreboard snapshot in one lightweight HTTP call (0 LLM
# tokens) and extracts score, clock, red-zone status, and last-play text.
# -----------------------------------------------------------------------------
def fetch_nfl_games() -> list[dict]:
    """Poll ESPN's public NFL scoreboard API and return normalized game snapshots."""
    req = urllib.request.Request(ESPN_SCOREBOARD_URL, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    games = []
    for event in data.get("events", []):
        comp = event["competitions"][0]
        competitors = comp["competitors"]
        home = next(c for c in competitors if c["homeAway"] == "home")
        away = next(c for c in competitors if c["homeAway"] == "away")
        situation = comp.get("situation", {})

        games.append({
            "game_id": event["id"],
            "matchup": f"{away['team']['abbreviation']} @ {home['team']['abbreviation']}",
            "status": event["status"]["type"]["description"],
            "quarter": event["status"].get("period", 0),
            "clock": event["status"].get("displayClock", "0:00"),
            "away_score": int(away.get("score", 0)),
            "home_score": int(home.get("score", 0)),
            "is_red_zone": situation.get("isRedZone", False),
            "down_distance": situation.get("shortDownDistanceText", ""),
            "last_play": situation.get("lastPlay", {}).get("text", "No recent play text"),
        })
    return games


# -----------------------------------------------------------------------------
# Game Clock Parser (`MM:SS` -> Seconds)
# Converts display clock strings (e.g., "1:54") into numeric seconds so Python
# can deterministically detect 4th-quarter Two-Minute Drill entries.
# -----------------------------------------------------------------------------
def _clock_to_seconds(clock_str: str) -> float:
    """Convert an ESPN `MM:SS` game clock string into total remaining seconds."""
    try:
        if ":" in clock_str:
            mins, secs = clock_str.split(":", 1)
            return int(mins) * 60 + float(secs)
        return float(clock_str)
    except (ValueError, TypeError):
        return 999.0


# -----------------------------------------------------------------------------
# Zero-Token Python Pre-Filter Gate (ADR-007)
# Filters out ~85% of routine plays and +1 PAT extra-point kicks locally in
# Python so Claude Haiku 4.5 is only called on genuine high-impact moments.
# -----------------------------------------------------------------------------
def _check_material_change(prev: dict | None, curr: dict) -> tuple[bool, str]:
    """Return (should_invoke_llm, trigger_reason) by comparing consecutive snapshots."""
    curr_play = curr.get("last_play", "")

    if prev is None:
        if curr["is_red_zone"]:
            return True, "startup_in_red_zone"
        if curr["quarter"] >= 4 and _clock_to_seconds(curr["clock"]) <= 120:
            return True, "startup_two_minute_drill"
        if not PAT_PLAY_RE.search(curr_play) and HIGH_IMPACT_PLAY_RE.search(curr_play):
            return True, "startup_high_impact_play"
        return False, "initial_baseline"

    if is_game_active(prev["status"]) and curr["status"].startswith("Final"):
        return True, "game_final"

    away_delta = curr["away_score"] - prev["away_score"]
    home_delta = curr["home_score"] - prev["home_score"]
    total_delta = abs(away_delta) + abs(home_delta)

    if away_delta >= 2 or home_delta >= 2:
        return True, f"score_change(+{max(away_delta, home_delta)})"

    if not prev["is_red_zone"] and curr["is_red_zone"]:
        return True, "red_zone_entry"

    prev_sec = _clock_to_seconds(prev["clock"])
    curr_sec = _clock_to_seconds(curr["clock"])
    if curr["quarter"] >= 4 and (prev["quarter"] < 4 or prev_sec > 120) and curr_sec <= 120:
        return True, "two_minute_drill"

    if curr_play != prev.get("last_play", "") and not PAT_PLAY_RE.search(curr_play):
        match = HIGH_IMPACT_PLAY_RE.search(curr_play)
        if match:
            return True, f"regex_match({match.group(1).lower()})"

    if total_delta == 1 or PAT_PLAY_RE.search(curr_play):
        return False, "routine_pat_kick"

    if curr["status"] in {"End of Period", "Halftime"}:
        return False, "period_break"

    return False, "routine_play"


# 4. Per-Game Coordinator Agent Managing Redis State, Kafka Stream & Sub-Agents (ADR-004..015)
class GameAgent:
    SYSTEM_PROMPT = (
        "You are a dedicated NFL Telemetry Agent assigned to a single live game. "
        "Compare the Current state against the Previous state while checking Recent alerts already dispatched.\n"
        "1. Always call `classify_game_event` first.\n"
        "2. Only call `dispatch_alert` if a genuinely NEW high-urgency event occurred "
        "(touchdown, lead change, initial red-zone entry, turnover, 4th quarter <2:00, or game final).\n"
        "3. DEDUPLICATION & PAT RULE: Never re-alert on a scoring play or red-zone trip already covered "
        "in `Recent alerts already dispatched`. A 1-point PAT kick (+1 score immediately following an "
        "already-alerted touchdown) or subsequent downs within the same red-zone drive MUST be "
        "classified as `ROUTINE_UPDATE` (`LOW`) with no alert."
    )

    def __init__(
        self,
        game_id: str,
        matchup: str,
        client: AsyncAnthropic,
        summary_agent: QuarterSummaryAgent,
        sportscaster_agent: SportscasterAgent,
        state_store: RedisGameStateStore,
        event_bus: KafkaEventBus,
        pending_bulletin_tasks: set[asyncio.Task],
    ):
        self.game_id = game_id
        self.matchup = matchup
        self.client = client
        self.summary_agent = summary_agent
        self.sportscaster_agent = sportscaster_agent
        self.state_store = state_store
        self.event_bus = event_bus
        self.pending_bulletin_tasks = pending_bulletin_tasks
        self._hydrated = False
        self._bulletin_scheduled = False
        self._last_classification: dict = {}
        self.prev_snapshot: dict | None = None
        self.recent_alerts: list[dict] = []
        self.completed_milestones: set[str] = set()

    # -------------------------------------------------------------------------
    # Crash-Proof Redis State Hydration (ADR-012)
    # Restores last snapshot, bounded 3-alert memory, and completed milestones
    # from Redis on first poll so mid-game restarts pick up without amnesia.
    # -------------------------------------------------------------------------
    async def hydrate_from_redis(self) -> None:
        """Load persisted per-game state from Redis once when the agent attaches."""
        if self._hydrated:
            return
        self.prev_snapshot = await self.state_store.get_prev_snapshot(self.game_id)
        self.recent_alerts = await self.state_store.get_recent_alerts(self.game_id)
        self.completed_milestones = await self.state_store.get_completed_milestones(self.game_id)
        self._hydrated = True

        if self.prev_snapshot is not None:
            print(
                f"  [REDIS] Restored state for {self.matchup} "
                f"(Q{self.prev_snapshot.get('quarter')} {self.prev_snapshot.get('clock')}, "
                f"milestones={sorted(self.completed_milestones)}, recent_alerts={len(self.recent_alerts)})"
            )

    # -------------------------------------------------------------------------
    # Live Alert Tool Executor (`classify_game_event` & `dispatch_alert`)
    # Logs event classifications on Turn 1; when HIGH-urgency alerts fire on
    # Turn 2, records the alert in Redis and streams PLAY_HIGHLIGHT to Kafka.
    # -------------------------------------------------------------------------
    async def _execute_tool(self, name: str, tool_input: dict, snapshot: dict) -> str:
        """Execute live alerting tool call, persist to Redis, and append to Kafka."""
        if name == "classify_game_event":
            self._last_classification = tool_input
            print(
                f"  [CLASSIFIER | {LIVE_ALERT_MODEL_ID}] {tool_input['matchup']} -> "
                f"{tool_input['event_type']} ({tool_input['urgency']})"
            )
            return json.dumps({"status": "classified", "recorded": tool_input})

        if name == "dispatch_alert":
            score_str = f"{snapshot['away_score']}-{snapshot['home_score']}"
            alert_record = {
                "quarter": snapshot["quarter"],
                "clock": snapshot["clock"],
                "score": score_str,
                "headline": tool_input["headline"],
            }
            await self.state_store.push_recent_alert(self.game_id, alert_record)
            self.recent_alerts = await self.state_store.get_recent_alerts(self.game_id)

            # ADR-014: Append PLAY_HIGHLIGHT to 3-node Kafka 24h storyline stream (key=game_id)
            highlight_payload = {
                "matchup": self.matchup,
                "quarter": snapshot["quarter"],
                "clock": snapshot["clock"],
                "score": score_str,
                "event_type": self._last_classification.get("event_type", "HIGHLIGHT"),
                "key_player": self._last_classification.get("key_player"),
                "headline": tool_input["headline"],
                "summary": tool_input["summary"],
            }
            await asyncio.to_thread(
                self.event_bus.publish_event,
                self.game_id,
                "PLAY_HIGHLIGHT",
                highlight_payload,
            )

            print(f"\n🚨 [ALERT DISPATCHED via {tool_input['channel']} | {self.matchup}]")
            print(f"   HEADLINE: {tool_input['headline']}")
            print(f"   SUMMARY:  {tool_input['summary']}")
            print(f"   [KAFKA]   Appended PLAY_HIGHLIGHT -> '{self.event_bus.topic}'\n")
            return json.dumps({"status": "sent", "timestamp": time.time()})

        return json.dumps({"error": f"Unknown tool: {name}", "retryable": False})

    # -------------------------------------------------------------------------
    # Concurrency-Guarded Sub-Task Wrappers
    # Bound simultaneous Anthropic API requests across an 8+ game Sunday slate
    # using a shared asyncio.Semaphore, and stream QUARTER_SUMMARY cards to Kafka.
    # -------------------------------------------------------------------------
    async def _guarded_play_eval(
        self, snapshot: dict, prev: dict | None, semaphore: asyncio.Semaphore
    ) -> None:
        """Run real-time Haiku 4.5 play evaluation under the concurrency semaphore."""
        async with semaphore:
            await self._evaluate_update(snapshot, prev)

    async def _guarded_milestone_summary(
        self, snapshot: dict, milestone: str, semaphore: asyncio.Semaphore
    ) -> None:
        """Run QuarterSummaryAgent under the semaphore and publish card to Kafka."""
        async with semaphore:
            summary_card = await self.summary_agent.generate_summary(snapshot, milestone)
        if summary_card is not None:
            await asyncio.to_thread(
                self.event_bus.publish_event,
                self.game_id,
                "QUARTER_SUMMARY",
                summary_card,
            )

    # -------------------------------------------------------------------------
    # Non-Blocking 30-Second Post-Final Bulletin Scheduler (ADR-015)
    # Sleeps 30s in the background after FINAL (letting ESPN settle final-play
    # box-score stats while other live games keep polling), then invokes Sonnet.
    # -------------------------------------------------------------------------
    async def _delayed_postgame_bulletin(
        self, snapshot: dict, semaphore: asyncio.Semaphore, delay_sec: int = POSTGAME_SETTLE_DELAY_SEC
    ) -> None:
        """Wait 30s after FINAL so ESPN box-score stats settle, then run SportscasterAgent."""
        try:
            if delay_sec > 0:
                print(
                    f"  [COORDINATOR] Scheduled SportscasterAgent ({SPORTSCASTER_MODEL_ID}) for "
                    f"{self.matchup} in {delay_sec}s (allowing final ESPN boxscore to settle)..."
                )
                await asyncio.sleep(delay_sec)
            else:
                print(
                    f"  [COORDINATOR] Recovering unpublished SportscasterAgent bulletin "
                    f"({SPORTSCASTER_MODEL_ID}) for Final game {self.matchup}..."
                )
            async with semaphore:
                saved = await self.sportscaster_agent.generate_bulletin(snapshot)
            if saved is not None:
                self.completed_milestones.add("BULLETIN_PUBLISHED")
                await self.state_store.add_completed_milestones(self.game_id, "BULLETIN_PUBLISHED")
        except Exception as exc:
            self._bulletin_scheduled = False
            print(f"  [ERROR | SPORTSCASTER] {self.matchup} post-game bulletin failed: {exc}")

    def _schedule_postgame_bulletin(
        self, snapshot: dict, semaphore: asyncio.Semaphore, delay_sec: int = POSTGAME_SETTLE_DELAY_SEC
    ) -> None:
        """Spawn and track the background asyncio task for the post-game bulletin."""
        if "BULLETIN_PUBLISHED" in self.completed_milestones or self._bulletin_scheduled:
            return
        self._bulletin_scheduled = True
        task = asyncio.create_task(
            self._delayed_postgame_bulletin(snapshot, semaphore, delay_sec=delay_sec)
        )
        self.pending_bulletin_tasks.add(task)
        task.add_done_callback(self.pending_bulletin_tasks.discard)

    # -------------------------------------------------------------------------
    # Per-Game 30-Second Snapshot Coordinator
    # Orchestrates Redis Halftime snooze checks, milestone detection (Path B ->
    # QuarterSummaryAgent + 30s post-Final SportscasterAgent), and pre-filtered
    # live play evaluation (Path A -> Haiku 4.5) concurrently for one matchup.
    # -------------------------------------------------------------------------
    async def process_snapshot(self, snapshot: dict, semaphore: asyncio.Semaphore) -> None:
        """Evaluate a new 30s scoreboard snapshot for milestones, snoozes, and play alerts."""
        await self.hydrate_from_redis()

        # ADR-013: Native 10-minute Redis Halftime snooze lock (with early Q3 kickoff wake-up)
        snooze_ttl = await self.state_store.get_halftime_snooze_ttl(self.game_id)
        if snooze_ttl > 0:
            if snapshot["quarter"] >= 3 or (
                snapshot["status"] == "In Progress" and snapshot["quarter"] > 2
            ):
                await self.state_store.clear_halftime_snooze(self.game_id)
                print(
                    f"  [SNOOZE WAKE] {self.matchup}: 2nd half kicked off early -> cleared Redis snooze"
                )
            else:
                print(
                    f"  [HALFTIME SNOOZE] {self.matchup}: Cooling down "
                    f"({snooze_ttl}s left on Redis TTL) — 0 tokens"
                )
                return

        active = is_game_active(snapshot["status"])
        just_finished = (
            self.prev_snapshot is not None
            and is_game_active(self.prev_snapshot["status"])
            and snapshot["status"].startswith("Final")
        )
        needs_bulletin_recovery = (
            self.prev_snapshot is not None
            and snapshot["status"].startswith("Final")
            and "BULLETIN_PUBLISHED" not in self.completed_milestones
            and not self._bulletin_scheduled
        )

        if not (active or just_finished or needs_bulletin_recovery):
            return
        if snapshot == self.prev_snapshot and not needs_bulletin_recovery:
            return

        coros = []

        # Path B (ADR-010, ADR-014, ADR-015): Milestone check -> Kafka checkpoint + Sub-Agents
        before_milestones = set(self.completed_milestones)
        milestone = detect_new_milestone(
            self.prev_snapshot, snapshot, self.completed_milestones
        )
        newly_added = self.completed_milestones - before_milestones
        if newly_added:
            await self.state_store.add_completed_milestones(self.game_id, *newly_added)

        if milestone is not None:
            await asyncio.to_thread(
                self.event_bus.publish_event,
                self.game_id,
                "QUARTER_MILESTONE",
                {
                    "milestone": milestone,
                    "matchup": self.matchup,
                    "score": f"{snapshot['away_score']}-{snapshot['home_score']}",
                    "snapshot": snapshot,
                },
            )
            coros.append(self._guarded_milestone_summary(snapshot, milestone, semaphore))

            if milestone == "HALFTIME" and snapshot["status"] == "Halftime":
                await self.state_store.set_halftime_snooze(
                    self.game_id, self.matchup, ttl_sec=HALFTIME_SNOOZE_SEC
                )
                print(
                    f"  [HALFTIME SNOOZE] {self.matchup}: Activated {HALFTIME_SNOOZE_SEC}s "
                    "(10-min) Redis TTL snooze lock"
                )
            elif milestone == "FINAL":
                # Non-blocking background task: waits 30s, then generates 3-paragraph bulletin
                self._schedule_postgame_bulletin(snapshot, semaphore)
        elif needs_bulletin_recovery:
            # Game already hit FINAL earlier (or before a restart) without BULLETIN_PUBLISHED
            self._schedule_postgame_bulletin(snapshot, semaphore, delay_sec=0)

        # Path A (ADR-007): Deterministic Python pre-filter for real-time play alerts
        is_material, reason = _check_material_change(self.prev_snapshot, snapshot)
        if is_material:
            print(f"  [TRIGGER] {self.matchup}: {reason} -> invoking {LIVE_ALERT_MODEL_ID}")
            coros.append(self._guarded_play_eval(snapshot, self.prev_snapshot, semaphore))
        elif milestone is None:
            print(f"  [PRE-FILTER] {self.matchup}: Skipped ({reason}) — 0 tokens")

        if coros:
            await asyncio.gather(*coros)

        self.prev_snapshot = snapshot
        await self.state_store.set_prev_snapshot(self.game_id, snapshot)

    # -------------------------------------------------------------------------
    # Two-Turn Live Play Evaluation Loop (`claude-haiku-4-5`, ADR-006 & ADR-008)
    # Forces `classify_game_event` on Turn 1 and immediately short-circuits if
    # urgency != HIGH (saving ~50% of tokens on medium/routine borderline plays).
    # -------------------------------------------------------------------------
    async def _evaluate_update(self, game_snapshot: dict, previous_snapshot: dict | None) -> None:
        """Classify a material game change with Haiku 4.5 and dispatch HIGH-urgency alerts."""
        messages = [
            {
                "role": "user",
                "content": (
                    f"Recent alerts already dispatched for {self.matchup}: "
                    f"{json.dumps(self.recent_alerts)}\n"
                    f"Previous state: {json.dumps(previous_snapshot)}\n"
                    f"Current state: {json.dumps(game_snapshot)}"
                ),
            }
        ]

        next_tool_choice: dict = {"type": "tool", "name": "classify_game_event"}

        while True:
            response = await self.client.messages.create(
                model=LIVE_ALERT_MODEL_ID,
                max_tokens=1024,
                system=self.SYSTEM_PROMPT,
                tools=TOOLS,
                tool_choice=next_tool_choice,
                messages=messages,
            )

            next_tool_choice = {"type": "auto"}
            messages.append({"role": "assistant", "content": response.content})

            if response.stop_reason == "end_turn":
                break
            elif response.stop_reason == "tool_use":
                tool_results = []
                should_short_circuit = False
                for block in response.content:
                    if block.type == "tool_use":
                        result_str = await self._execute_tool(
                            block.name, block.input, game_snapshot
                        )
                        tool_results.append({
                            "type": "tool_result",
                            "tool_use_id": block.id,
                            "content": result_str,
                        })
                        if block.name == "classify_game_event":
                            urgency = block.input.get("urgency")
                            event_type = block.input.get("event_type")
                            if urgency != "HIGH" or event_type == "ROUTINE_UPDATE":
                                print(
                                    f"  [SHORT-CIRCUIT] {self.matchup}: {event_type} ({urgency}) "
                                    "-> breaking after Turn 1 (saved Turn 2)"
                                )
                                should_short_circuit = True

                if should_short_circuit:
                    break

                messages.append({"role": "user", "content": tool_results})
            else:
                print(
                    f"  [WARN] {self.matchup}: Stopping loop on unhandled "
                    f"stop_reason='{response.stop_reason}'"
                )
                break


# -----------------------------------------------------------------------------
# Primary Multi-Game Coordinator Loop (`run_monitor`)
# Loads secrets from Vault, connects Redis and 3-node Kafka, fans out concurrent
# per-game coroutines every 30s via `asyncio.gather`, sleeps globally if all
# active games are in Halftime snooze, and awaits pending post-game bulletins.
# -----------------------------------------------------------------------------
async def run_monitor(poll_interval_sec: int = 30, max_concurrency: int = 8) -> None:
    """Entry-point async coordinator managing the full Sunday NFL slate and newsroom."""
    print(
        f"Starting NFL Telemetry & Newsroom Coordinator "
        f"(v4.1 | alerts/quarters={LIVE_ALERT_MODEL_ID}, bulletins={SPORTSCASTER_MODEL_ID}, "
        f"state=Redis, stream=3-Node Kafka, secrets=Vault)..."
    )

    api_key = await asyncio.to_thread(fetch_anthropic_api_key)
    event_bus = KafkaEventBus.from_env()
    await asyncio.to_thread(event_bus.ensure_topic_exists)

    games = await asyncio.to_thread(fetch_nfl_games)
    agents: dict[str, GameAgent] = {}
    pending_bulletin_tasks: set[asyncio.Task] = set()
    semaphore = asyncio.Semaphore(max_concurrency)

    try:
        async with (
            RedisGameStateStore.from_env() as state_store,
            AsyncAnthropic(api_key=api_key) as client,
        ):
            summary_subagent = QuarterSummaryAgent(client)
            sportscaster_subagent = SportscasterAgent(client, event_bus)

            while True:
                for game in games:
                    gid = game["game_id"]
                    if gid in agents:
                        continue
                    if is_game_active(game["status"]):
                        agents[gid] = GameAgent(
                            gid,
                            game["matchup"],
                            client,
                            summary_subagent,
                            sportscaster_subagent,
                            state_store,
                            event_bus,
                            pending_bulletin_tasks,
                        )
                        print(f"  [SPAWNED] GameAgent for {game['matchup']} (game_id={gid})")
                    elif game["status"].startswith("Final"):
                        # Recover any game tracked earlier in Redis whose post-game bulletin hasn't published yet
                        prior_snap = await state_store.get_prev_snapshot(gid)
                        done_milestones = await state_store.get_completed_milestones(gid)
                        if prior_snap is not None and "BULLETIN_PUBLISHED" not in done_milestones:
                            agents[gid] = GameAgent(
                                gid,
                                game["matchup"],
                                client,
                                summary_subagent,
                                sportscaster_subagent,
                                state_store,
                                event_bus,
                                pending_bulletin_tasks,
                            )
                            print(
                                f"  [RECOVERY] Spawned GameAgent for completed game {game['matchup']} "
                                f"(unpublished post-game bulletin)"
                            )

                if not agents and not any(is_game_active(g["status"]) for g in games):
                    print(
                        f"Fetched {len(games)} scheduled/completed games, none currently active "
                        "or awaiting post-game bulletins. Exiting."
                    )
                    break

                tracked_games = [g for g in games if g["game_id"] in agents]
                tasks = [
                    agents[g["game_id"]].process_snapshot(g, semaphore)
                    for g in tracked_games
                ]
                results = await asyncio.gather(*tasks, return_exceptions=True)

                for game, result in zip(tracked_games, results):
                    if isinstance(result, Exception):
                        print(f"  [ERROR] GameAgent {game['matchup']} failed: {result}")

                currently_active = [g for g in games if is_game_active(g["status"])]
                if not currently_active:
                    if pending_bulletin_tasks:
                        print(
                            f"  [COORDINATOR] Waiting for {len(pending_bulletin_tasks)} scheduled "
                            f"{POSTGAME_SETTLE_DELAY_SEC}s post-game Sportscaster sub-agent task(s)..."
                        )
                        await asyncio.gather(*list(pending_bulletin_tasks), return_exceptions=True)
                    print("All tracked live games and post-game bulletins have concluded. Exiting.")
                    break

                snooze_ttls = [
                    await state_store.get_halftime_snooze_ttl(g["game_id"])
                    for g in currently_active
                ]
                if snooze_ttls and min(snooze_ttls) > poll_interval_sec:
                    sleep_sec = min(min(snooze_ttls), HALFTIME_SNOOZE_SEC)
                    print(
                        f"  [GLOBAL HALFTIME SLEEP] All {len(currently_active)} active game(s) "
                        f"at Halftime -> sleeping poller for {sleep_sec}s"
                    )
                    await asyncio.sleep(sleep_sec)
                else:
                    await asyncio.sleep(poll_interval_sec)

                games = await asyncio.to_thread(fetch_nfl_games)
    finally:
        event_bus.close()


if __name__ == "__main__":
    try:
        asyncio.run(run_monitor())
    except KeyboardInterrupt:
        print("\nMonitor stopped by user.")
