"""
================================================================================
Module:       nfl_sunday_agent.py
Role:         Primary Async Orchestrator & Real-Time Play Alerter (GameAgent)
Spec / ADRs:  NFL/SPEC.md (v3.0 | ADR-001..ADR-010)
Model:        claude-haiku-4-5 (via AsyncAnthropic)
Integrations: ESPN Scoreboard REST API, vault_config.py, quarter_summary_agent.py
Description:  Polls ESPN's live NFL scoreboard every 30s, loads ANTHROPIC_API_KEY
              into memory from HashiCorp Vault KV v2, pre-filters routine plays
              and +1 PAT kicks locally in Python at 0 tokens, dispatches live
              high-urgency play alerts (with Turn-1 short-circuiting & bounded
              3-alert deduplication), and delegates END_Q1 / HALFTIME / END_Q3 /
              FINAL milestones concurrently to QuarterSummaryAgent.
Usage:        python3 -u NFL/nfl_sunday_agent.py
================================================================================
"""

import asyncio
import json
import re
import time
import urllib.request
from collections import deque
from anthropic import AsyncAnthropic

from quarter_summary_agent import QuarterSummaryAgent, SUMMARY_MODEL_ID, detect_new_milestone
from vault_config import fetch_anthropic_api_key

# Public ESPN NFL Scoreboard endpoint (no API key required)
ESPN_SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard"

# Economical model policy (ADR-006, ADR-010: Haiku 4.5 for live alerts; sub-agent shares Haiku 4.5)
LIVE_ALERT_MODEL_ID = "claude-haiku-4-5"

# Active non-terminal ESPN game statuses (stays alive across quarter breaks & halftime)
ACTIVE_GAME_STATUSES = {"In Progress", "End of Period", "Halftime", "Delayed"}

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


def is_game_active(status: str) -> bool:
    return status in ACTIVE_GAME_STATUSES


# 2. Fetch Live ESPN Scoreboard Snapshot (Deterministic Ingestion - ADR-001)
def fetch_nfl_games() -> list[dict]:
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


def _clock_to_seconds(clock_str: str) -> float:
    try:
        if ":" in clock_str:
            mins, secs = clock_str.split(":", 1)
            return int(mins) * 60 + float(secs)
        return float(clock_str)
    except (ValueError, TypeError):
        return 999.0


# 3. Deterministic Regex + State-Diff Pre-Filter (ADR-007: Avoid LLM calls on routine plays)
def _check_material_change(prev: dict | None, curr: dict) -> tuple[bool, str]:
    curr_play = curr.get("last_play", "")

    # Initial sighting on monitor startup: only wake Claude if already in a high-leverage moment
    if prev is None:
        if curr["is_red_zone"]:
            return True, "startup_in_red_zone"
        if curr["quarter"] >= 4 and _clock_to_seconds(curr["clock"]) <= 120:
            return True, "startup_two_minute_drill"
        if not PAT_PLAY_RE.search(curr_play) and HIGH_IMPACT_PLAY_RE.search(curr_play):
            return True, "startup_high_impact_play"
        return False, "initial_baseline"

    # 1. Active game just reached Final
    if is_game_active(prev["status"]) and curr["status"].startswith("Final"):
        return True, "game_final"

    away_delta = curr["away_score"] - prev["away_score"]
    home_delta = curr["home_score"] - prev["home_score"]
    total_delta = abs(away_delta) + abs(home_delta)

    # 2. Material score change (+2 safety/2pt, +3 FG, +6/+7/+8 TD); +1 PAT kicks fall through
    if away_delta >= 2 or home_delta >= 2:
        return True, f"score_change(+{max(away_delta, home_delta)})"

    # 3. Newly entered opponent's red zone (False -> True)
    if not prev["is_red_zone"] and curr["is_red_zone"]:
        return True, "red_zone_entry"

    # 4. Crossed into 4th-quarter / OT two-minute drill (>2:00 -> <=2:00)
    prev_sec = _clock_to_seconds(prev["clock"])
    curr_sec = _clock_to_seconds(curr["clock"])
    if curr["quarter"] >= 4 and (prev["quarter"] < 4 or prev_sec > 120) and curr_sec <= 120:
        return True, "two_minute_drill"

    # 5. Regex scan on newly updated play-by-play text (turnovers, blocks, TDs, safeties)
    if curr_play != prev.get("last_play", "") and not PAT_PLAY_RE.search(curr_play):
        match = HIGH_IMPACT_PLAY_RE.search(curr_play)
        if match:
            return True, f"regex_match({match.group(1).lower()})"

    if total_delta == 1 or PAT_PLAY_RE.search(curr_play):
        return False, "routine_pat_kick"

    if curr["status"] in {"End of Period", "Halftime"}:
        return False, "period_break"

    return False, "routine_play"


# 4. Isolated Per-Game Agent + Sub-Agent Delegation (ADR-004..011)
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
    ):
        self.game_id = game_id
        self.matchup = matchup
        self.client = client
        self.summary_agent = summary_agent
        self.prev_snapshot: dict | None = None
        self.recent_alerts: deque[dict] = deque(maxlen=3)
        self.completed_milestones: set[str] = set()

    def _execute_tool(self, name: str, tool_input: dict, snapshot: dict) -> str:
        if name == "classify_game_event":
            print(
                f"  [CLASSIFIER | {LIVE_ALERT_MODEL_ID}] {tool_input['matchup']} -> "
                f"{tool_input['event_type']} ({tool_input['urgency']})"
            )
            return json.dumps({"status": "classified", "recorded": tool_input})

        if name == "dispatch_alert":
            alert_record = {
                "quarter": snapshot["quarter"],
                "clock": snapshot["clock"],
                "score": f"{snapshot['away_score']}-{snapshot['home_score']}",
                "headline": tool_input["headline"],
            }
            self.recent_alerts.append(alert_record)
            print(f"\n🚨 [ALERT DISPATCHED via {tool_input['channel']} | {self.matchup}]")
            print(f"   HEADLINE: {tool_input['headline']}")
            print(f"   SUMMARY:  {tool_input['summary']}\n")
            return json.dumps({"status": "sent", "timestamp": time.time()})

        return json.dumps({"error": f"Unknown tool: {name}", "retryable": False})

    async def _guarded_play_eval(
        self, snapshot: dict, prev: dict | None, semaphore: asyncio.Semaphore
    ) -> None:
        async with semaphore:
            await self._evaluate_update(snapshot, prev)

    async def _guarded_milestone_summary(
        self, snapshot: dict, milestone: str, semaphore: asyncio.Semaphore
    ) -> None:
        async with semaphore:
            await self.summary_agent.generate_summary(snapshot, milestone)

    async def process_snapshot(self, snapshot: dict, semaphore: asyncio.Semaphore) -> None:
        active = is_game_active(snapshot["status"])
        just_finished = (
            self.prev_snapshot is not None
            and is_game_active(self.prev_snapshot["status"])
            and snapshot["status"].startswith("Final")
        )

        if not (active or just_finished) or snapshot == self.prev_snapshot:
            return

        coros = []

        # Path B (ADR-010): Check if a new quarter/halftime/final milestone was reached
        milestone = detect_new_milestone(
            self.prev_snapshot, snapshot, self.completed_milestones
        )
        if milestone is not None:
            coros.append(self._guarded_milestone_summary(snapshot, milestone, semaphore))

        # Path A (ADR-007): Deterministic Python pre-filter for real-time play alerts
        is_material, reason = _check_material_change(self.prev_snapshot, snapshot)
        if is_material:
            print(f"  [TRIGGER] {self.matchup}: {reason} -> invoking {LIVE_ALERT_MODEL_ID}")
            coros.append(self._guarded_play_eval(snapshot, self.prev_snapshot, semaphore))
        elif milestone is None:
            print(f"  [PRE-FILTER] {self.matchup}: Skipped ({reason}) — 0 tokens")

        if coros:
            # At FINAL, both GameAgent upset evaluation and QuarterSummaryAgent box-score card run concurrently
            await asyncio.gather(*coros)

        # Update baseline only after evaluations succeed so transient errors retry next poll
        self.prev_snapshot = snapshot

    async def _evaluate_update(self, game_snapshot: dict, previous_snapshot: dict | None) -> None:
        messages = [
            {
                "role": "user",
                "content": (
                    f"Recent alerts already dispatched for {self.matchup}: "
                    f"{json.dumps(list(self.recent_alerts))}\n"
                    f"Previous state: {json.dumps(previous_snapshot)}\n"
                    f"Current state: {json.dumps(game_snapshot)}"
                ),
            }
        ]

        # Force classify_game_event on Turn 1 (CCA-F Domain 3: tool_choice)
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

            # Relax tool_choice to 'auto' after the forced first classification
            next_tool_choice = {"type": "auto"}

            # Append assistant's complete content blocks (preserves tool_use blocks & IDs)
            messages.append({"role": "assistant", "content": response.content})

            if response.stop_reason == "end_turn":
                break
            elif response.stop_reason == "tool_use":
                tool_results = []
                should_short_circuit = False
                for block in response.content:
                    if block.type == "tool_use":
                        result_str = self._execute_tool(block.name, block.input, game_snapshot)
                        tool_results.append({
                            "type": "tool_result",
                            "tool_use_id": block.id,  # Exact ID correlation required by API
                            "content": result_str,
                        })
                        # ADR-008: Break after Turn 1 if classification does not warrant an alert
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
                # Defensive guard for max_tokens, refusal, stop_sequence, or pause_turn (ADR-002)
                print(
                    f"  [WARN] {self.matchup}: Stopping loop on unhandled "
                    f"stop_reason='{response.stop_reason}'"
                )
                break


# 5. Async Fan-Out Orchestrator (CCA-F Domain 1 & 4: Parallelism + Sub-Agent Routing - ADR-004..011)
async def run_monitor(poll_interval_sec: int = 30, max_concurrency: int = 8) -> None:
    print(
        f"Starting NFL Scoreboard Monitor "
        f"(v3.0 | alerts={LIVE_ALERT_MODEL_ID}, summaries={SUMMARY_MODEL_ID}, secrets=Vault KV v2)..."
    )

    api_key = await asyncio.to_thread(fetch_anthropic_api_key)

    games = await asyncio.to_thread(fetch_nfl_games)
    active_games = [g for g in games if is_game_active(g["status"])]

    if not active_games:
        print(
            f"Fetched {len(games)} scheduled/completed games, none currently active. Exiting."
        )
        return

    agents: dict[str, GameAgent] = {}
    semaphore = asyncio.Semaphore(max_concurrency)

    async with AsyncAnthropic(api_key=api_key) as client:
        summary_subagent = QuarterSummaryAgent(client)

        while True:
            # Lazily spawn a dedicated GameAgent for any newly active game_id
            for game in games:
                gid = game["game_id"]
                if is_game_active(game["status"]) and gid not in agents:
                    agents[gid] = GameAgent(gid, game["matchup"], client, summary_subagent)
                    print(f"  [SPAWNED] GameAgent for {game['matchup']} (game_id={gid})")

            # Fan out concurrently across all tracked games with per-agent fault isolation
            tracked_games = [g for g in games if g["game_id"] in agents]
            tasks = [
                agents[g["game_id"]].process_snapshot(g, semaphore)
                for g in tracked_games
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            for game, result in zip(tracked_games, results):
                if isinstance(result, Exception):
                    print(f"  [ERROR] GameAgent {game['matchup']} failed: {result}")

            if not any(is_game_active(g["status"]) for g in games):
                print("All tracked live games have concluded. Exiting.")
                break

            await asyncio.sleep(poll_interval_sec)
            games = await asyncio.to_thread(fetch_nfl_games)


if __name__ == "__main__":
    try:
        asyncio.run(run_monitor())
    except KeyboardInterrupt:
        print("\nMonitor stopped by user.")
