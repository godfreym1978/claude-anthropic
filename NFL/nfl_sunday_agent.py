import os
import json
import time
import urllib.request
from anthropic import Anthropic

# Initialize Anthropic client (requires ANTHROPIC_API_KEY in env)
client = Anthropic()

# Public ESPN NFL Scoreboard endpoint (no API key required)
ESPN_SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard"

# 1. Define Tools (CCA-F Domain 3 & 4: Strict JSON Schemas + Clear Boundaries)
TOOLS = [
    {
        "name": "classify_game_event",
        "description": (
            "REQUIRED FIRST STEP. Classify the detected NFL game state change into a structured "
            "event category before deciding whether to send an alert."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "game_id": {"type": "string"},
                "matchup": {"type": "string", "description": "e.g., 'KC @ BUF'"},
                "event_type": {
                    "type": "string",
                    "enum": ["TOUCHDOWN", "LEAD_CHANGE", "RED_ZONE_THREAT", "TWO_MINUTE_DRILL", "FINAL_UPSET", "ROUTINE_UPDATE"]
                },
                "urgency": {"type": "string", "enum": ["HIGH", "MEDIUM", "LOW"]},
                "key_player": {
                    "type": ["string", "null"],
                    "description": "Name of player involved if mentioned in last play, otherwise null."
                }
            },
            "required": ["game_id", "matchup", "event_type", "urgency", "key_player"],
            "additionalProperties": False
        }
    },
    {
        "name": "dispatch_alert",
        "description": (
            "Send a push notification or webhook alert ONLY for HIGH urgency events "
            "(lead changes, 4th-quarter red zone drives, or final upsets). Never call for ROUTINE_UPDATE."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "headline": {"type": "string", "description": "Punchy <80 char alert headline"},
                "summary": {"type": "string", "description": "2-sentence context including down, distance, and clock"},
                "channel": {"type": "string", "enum": ["mobile_push", "console_log"]}
            },
            "required": ["headline", "summary", "channel"],
            "additionalProperties": False
        }
    }
]


# 2. Local Tool Execution Handlers
def execute_tool(name: str, tool_input: dict) -> str:
    if name == "classify_game_event":
        print(f"  [CLASSIFIER] {tool_input['matchup']} -> {tool_input['event_type']} ({tool_input['urgency']})")
        return json.dumps({"status": "classified", "recorded": tool_input})

    if name == "dispatch_alert":
        print(f"\n🚨 [ALERT DISPATCHED via {tool_input['channel']}]")
        print(f"   HEADLINE: {tool_input['headline']}")
        print(f"   SUMMARY:  {tool_input['summary']}\n")
        return json.dumps({"status": "sent", "timestamp": time.time()})

    return json.dumps({"error": f"Unknown tool: {name}", "retryable": False})


# 3. Fetch Live ESPN Scoreboard Snapshot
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
            "last_play": situation.get("lastPlay", {}).get("text", "No recent play text")
        })
    return games


# 4. Raw Agentic Loop (CCA-F Domain 1: Manual stop_reason & tool_use_id correlation)
def evaluate_game_update(game_snapshot: dict, previous_snapshot: dict | None):
    system_prompt = (
        "You are an NFL Sunday Telemetry Agent. Compare the current game snapshot against "
        "the previous snapshot. Always call `classify_game_event` first. Only call `dispatch_alert` "
        "if a major event occurred (score change, red zone entry, 4th quarter <2:00, or game final)."
    )

    messages = [
        {
            "role": "user",
            "content": (
                f"Previous state: {json.dumps(previous_snapshot)}\n"
                f"Current state: {json.dumps(game_snapshot)}"
            )
        }
    ]

    # Force classify_game_event on the first turn (Domain 3: tool_choice)
    next_tool_choice = {"type": "tool", "name": "classify_game_event"}

    while True:
        response = client.messages.create(
            model="claude-sonnet-4-6",
            max_tokens=1024,
            system=system_prompt,
            tools=TOOLS,
            tool_choice=next_tool_choice,
            messages=messages
        )

        # Relax tool_choice to 'auto' after the forced first classification
        next_tool_choice = {"type": "auto"}

        # Append assistant's complete content blocks (preserves tool_use blocks)
        messages.append({"role": "assistant", "content": response.content})

        if response.stop_reason == "end_turn":
            break

        if response.stop_reason == "tool_use":
            tool_results = []
            for block in response.content:
                if block.type == "tool_use":
                    result_str = execute_tool(block.name, block.input)
                    tool_results.append({
                        "type": "tool_result",
                        "tool_use_id": block.id,  # Exact ID correlation required by API
                        "content": result_str
                    })
            messages.append({"role": "user", "content": tool_results})


# 5. Polling Loop (with a simulated fallback if run on a non-Sunday)
def run_monitor(poll_interval_sec: int = 30):
    seen_states: dict[str, dict] = {}
    print("Starting NFL Sunday Scoreboard Monitor...")

    games = fetch_nfl_games()
    live_games = [g for g in games if g["status"] == "In Progress"]

    # If no games are currently live (e.g., Monday/Tuesday), run a realistic simulation
    if not live_games:
        print("No games currently 'In Progress'. Running simulated 4th-quarter Chiefs @ Bills drive...\n")
        prev = {
            "game_id": "401772999", "matchup": "KC @ BUF", "status": "In Progress",
            "quarter": 4, "clock": "1:54", "away_score": 24, "home_score": 27,
            "is_red_zone": False, "down_distance": "2nd & 8 at BUF 34",
            "last_play": "P. Mahomes pass short middle to T. Kelce for 11 yards."
        }
        curr = {
            "game_id": "401772999", "matchup": "KC @ BUF", "status": "In Progress",
            "quarter": 4, "clock": "1:18", "away_score": 31, "home_score": 27,
            "is_red_zone": False, "down_distance": "",
            "last_play": "P. Mahomes pass deep right to X. Worthy for 23 yards, TOUCHDOWN."
        }
        evaluate_game_update(curr, prev)
        return

    while True:
        for game in fetch_nfl_games():
            gid = game["game_id"]
            prev = seen_states.get(gid)
            if prev != game:
                evaluate_game_update(game, prev)
                seen_states[gid] = game
        time.sleep(poll_interval_sec)


if __name__ == "__main__":
    run_monitor()