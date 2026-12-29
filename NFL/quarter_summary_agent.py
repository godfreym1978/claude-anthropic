"""
================================================================================
Module:       quarter_summary_agent.py
Role:         Isolated Milestone Tabular Box-Score Sub-Agent (QuarterSummaryAgent)
Spec / ADRs:  NFL/SPEC.md (v4.1 | ADR-010, ADR-011, ADR-017, ADR-018)
Model:        claude-haiku-4-5 (via AsyncAnthropic, quarantined messages[] loop)
Integrations: ESPN Game Summary REST API (/summary?event=<game_id>),
              invoked by nfl_sunday_agent.py (publishes QUARTER_SUMMARY to Kafka)
Description:  Triggered at most once per game on END_Q1, HALFTIME, END_Q3, and
              FINAL milestones. Demonstrates CCA-F retrieval-tool chaining
              (`get_game_boxscore`), ~99.9% Python payload trimming (~650 KB raw
              ESPN JSON -> ~500 bytes of Passing, Lead Rusher, and Lead Receiver
              stats), aligned ASCII Quarter Linescore & Team Leaders tables, and
              structured tool error recovery (`"is_error": True`) so Claude never
              fabricates player statistics on upstream failures.
Usage:        python3 -u NFL/quarter_summary_agent.py --list-games
              python3 -u NFL/quarter_summary_agent.py --test-latest
              python3 -u NFL/quarter_summary_agent.py --test-error
================================================================================
"""

import argparse
import asyncio
import json
import urllib.error
import urllib.request
from anthropic import AsyncAnthropic

ESPN_SUMMARY_URL = "https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event={game_id}"
ESPN_SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard"

SUMMARY_MODEL_ID = "claude-haiku-4-5"

SUMMARY_TOOLS = [
    {
        "name": "get_game_boxscore",
        "description": (
            "REQUIRED FIRST STEP. Fetch official cumulative passing (QB), rushing, and receiving "
            "leader statistics for both teams in the specified NFL game_id."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "game_id": {
                    "type": "string",
                    "description": "ESPN event game_id (e.g., '401772999')",
                }
            },
            "required": ["game_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "dispatch_quarter_summary",
        "description": (
            "Publish the formatted quarter, halftime, or final game summary card after reviewing "
            "the box-score tool result."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "milestone": {
                    "type": "string",
                    "enum": ["END_Q1", "HALFTIME", "END_Q3", "FINAL"],
                },
                "matchup": {"type": "string", "description": "e.g., 'MIN @ NE'"},
                "score_line": {"type": "string", "description": "e.g., 'MIN 14, NE 10'"},
                "away_qb_stats": {
                    "type": "string",
                    "description": "Away QB passing line (e.g., 'J. McCarthy: 14/20, 168 YDS, 2 TD, 0 INT')",
                },
                "away_lead_rusher": {
                    "type": "string",
                    "description": "Away top rusher line (e.g., 'J. Mason: 12 CAR, 64 YDS, 1 TD')",
                },
                "away_lead_receiver": {
                    "type": "string",
                    "description": "Away top receiver line (e.g., 'J. Jefferson: 5 REC, 82 YDS, 1 TD')",
                },
                "home_qb_stats": {"type": "string"},
                "home_lead_rusher": {"type": "string"},
                "home_lead_receiver": {"type": "string"},
                "storyline": {
                    "type": "string",
                    "description": "2-sentence recap of momentum and key statistical takeaway at this break.",
                },
            },
            "required": [
                "milestone",
                "matchup",
                "score_line",
                "away_qb_stats",
                "away_lead_rusher",
                "away_lead_receiver",
                "home_qb_stats",
                "home_lead_rusher",
                "home_lead_receiver",
                "storyline",
            ],
            "additionalProperties": False,
        },
    },
]


class BoxscoreFetchError(RuntimeError):
    """Raised when ESPN's per-game summary endpoint fails or lacks box-score stats."""


# -----------------------------------------------------------------------------
# Once-Per-Game Period Milestone Detector
# Inspects scoreboard transitions to trigger END_Q1, HALFTIME, END_Q3, or FINAL
# at most once per game (even if ESPN skips "End of Period" between 30s polls).
# -----------------------------------------------------------------------------
def detect_new_milestone(
    prev: dict | None, curr: dict, completed_milestones: set[str]
) -> str | None:
    """Detect END_Q1, HALFTIME, END_Q3, or FINAL transitions at most once per game."""
    status = curr.get("status", "")
    quarter = curr.get("quarter", 0)

    # If attaching to a game already in progress, mark prior quarters as completed
    if prev is None:
        if quarter >= 2 and status != "Halftime":
            completed_milestones.add("END_Q1")
        elif quarter == 2 and status == "Halftime":
            completed_milestones.add("END_Q1")
        if quarter >= 3:
            completed_milestones.add("HALFTIME")
        if quarter >= 4:
            completed_milestones.add("END_Q3")

    candidate: str | None = None
    if status.startswith("Final"):
        candidate = "FINAL"
    elif status == "Halftime" or (prev is not None and prev["quarter"] == 2 and quarter >= 3):
        candidate = "HALFTIME"
    elif (quarter == 3 and status == "End of Period") or (
        prev is not None and prev["quarter"] == 3 and quarter >= 4
    ):
        candidate = "END_Q3"
    elif (quarter == 1 and status == "End of Period") or (
        prev is not None and prev["quarter"] == 1 and quarter >= 2
    ):
        candidate = "END_Q1"

    if candidate and candidate not in completed_milestones:
        completed_milestones.add(candidate)
        return candidate
    return None


# -----------------------------------------------------------------------------
# Numeric Stat Parser & Top-Player Stat Line Extractor
# Sorts ESPN player stat tables by yardage (YDS) and formats only the top QB,
# rusher, and receiver stat lines needed for the summary card.
# -----------------------------------------------------------------------------
def _parse_int_stat(raw_val: str) -> int:
    """Safely convert an ESPN stat string into an integer for sorting."""
    try:
        return int(float(raw_val))
    except (ValueError, TypeError):
        return 0


def _extract_category_leaders(
    stat_cat: dict, keep_labels: list[str], sort_label: str = "YDS", top_n: int = 1
) -> list[str]:
    """Rank athletes in an ESPN stat category and return concise leader strings."""
    labels: list[str] = stat_cat.get("labels", [])
    athletes: list[dict] = stat_cat.get("athletes", [])
    if not athletes:
        return []

    sort_idx = labels.index(sort_label) if sort_label in labels else -1

    def sort_key(entry: dict) -> int:
        stats = entry.get("stats", [])
        if 0 <= sort_idx < len(stats):
            return _parse_int_stat(stats[sort_idx])
        return 0

    ranked = sorted(athletes, key=sort_key, reverse=True)[:top_n]
    lines: list[str] = []
    for entry in ranked:
        name = entry.get("athlete", {}).get("shortName") or entry.get("athlete", {}).get(
            "displayName", "Unknown"
        )
        stats = entry.get("stats", [])
        stat_map = dict(zip(labels, stats))
        parts = [f"{ stat_map[lbl] } {lbl}" for lbl in keep_labels if lbl in stat_map]
        lines.append(f"{name}: {', '.join(parts)}")
    return lines


# -----------------------------------------------------------------------------
# 99.9% Payload-Trimming ESPN Box-Score Retriever (ADR-011)
# Downloads ESPN's ~650 KB game summary JSON and strips play-by-play bloat in
# Python, returning ~500 bytes of quarter linescores + QB/rush/receiving leaders.
# -----------------------------------------------------------------------------
def fetch_trimmed_boxscore(game_id: str) -> dict:
    """Fetch ESPN /summary?event=<game_id> and trim ~650 KB JSON down to ~500 bytes."""
    url = ESPN_SUMMARY_URL.format(game_id=game_id)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})

    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw_bytes = resp.read()
    except (urllib.error.URLError, TimeoutError) as exc:
        raise BoxscoreFetchError(f"HTTP request failed for game_id={game_id}: {exc}") from exc

    data = json.loads(raw_bytes.decode("utf-8"))
    players_blocks = data.get("boxscore", {}).get("players", [])
    if not players_blocks:
        raise BoxscoreFetchError(f"No player box-score entries available yet for game_id={game_id}.")

    # Extract quarter-by-quarter linescores from header if available
    linescores: dict[str, list[int]] = {}
    comps = data.get("header", {}).get("competitions", [])
    if comps:
        for comp_team in comps[0].get("competitors", []):
            abbr = comp_team.get("team", {}).get("abbreviation", "")
            q_scores = [int(float(ls.get("displayValue", 0))) for ls in comp_team.get("linescores", [])]
            if abbr:
                linescores[abbr] = q_scores

    trimmed_teams: dict[str, dict] = {}
    for team_block in players_blocks:
        abbr = team_block.get("team", {}).get("abbreviation", "UNK")
        stats_by_name = {s.get("name", ""): s for s in team_block.get("statistics", [])}

        passing = _extract_category_leaders(
            stats_by_name.get("passing", {}),
            keep_labels=["C/ATT", "YDS", "TD", "INT"],
            sort_label="YDS",
            top_n=2,
        )
        rushing = _extract_category_leaders(
            stats_by_name.get("rushing", {}),
            keep_labels=["CAR", "YDS", "AVG", "TD"],
            sort_label="YDS",
            top_n=1,
        )
        receiving = _extract_category_leaders(
            stats_by_name.get("receiving", {}),
            keep_labels=["REC", "YDS", "TD", "TGTS"],
            sort_label="YDS",
            top_n=1,
        )

        trimmed_teams[abbr] = {
            "quarter_scores": linescores.get(abbr, []),
            "passing": passing or ["No passing stats recorded"],
            "lead_rusher": rushing[0] if rushing else "No rushing stats recorded",
            "lead_receiver": receiving[0] if receiving else "No receiving stats recorded",
        }

    result = {"game_id": game_id, "teams": trimmed_teams}
    trimmed_bytes = len(json.dumps(result).encode("utf-8"))
    reduction_pct = (1 - (trimmed_bytes / max(len(raw_bytes), 1))) * 100
    print(
        f"  [BOXSCORE TOOL] Trimmed ESPN payload {len(raw_bytes):,} bytes -> "
        f"{trimmed_bytes:,} bytes ({reduction_pct:.1f}% reduction)"
    )
    return result


# -----------------------------------------------------------------------------
# Terminal ASCII Grid Table Renderer (ADR-017)
# Computes column widths dynamically and draws aligned ASCII tables for console
# quarter-break cards and post-game box-score footnotes.
# -----------------------------------------------------------------------------
def format_ascii_table(
    headers: list[str],
    rows: list[list[str]],
    right_align_cols: set[int] | None = None,
    indent: str = "   ",
) -> str:
    """Render an aligned ASCII grid table for terminal quarter cards and footnotes."""
    right_cols = right_align_cols or set()
    widths = [
        max(len(str(headers[i])), *(len(str(row[i])) for row in rows))
        for i in range(len(headers))
    ]
    border = indent + "+" + "+".join("-" * (w + 2) for w in widths) + "+"

    def _fmt_row(cells: list[str], align_numbers: bool) -> str:
        formatted = []
        for idx, val in enumerate(cells):
            text = str(val)
            if align_numbers and idx in right_cols:
                formatted.append(f" {text:>{widths[idx]}} ")
            else:
                formatted.append(f" {text:<{widths[idx]}} ")
        return indent + "|" + "|".join(formatted) + "|"

    lines = [border, _fmt_row(headers, align_numbers=False), border]
    for row in rows:
        lines.append(_fmt_row(row, align_numbers=True))
    lines.append(border)
    return "\n".join(lines)


# -----------------------------------------------------------------------------
# Quarter-by-Quarter Linescore Table Builder
# Aligns Q1–Q4 (plus OT periods when applicable) and current/final totals for
# both teams, gracefully filling unplayed quarters with "-".
# -----------------------------------------------------------------------------
def build_linescore_table_data(
    snapshot: dict, boxscore: dict | None
) -> tuple[list[str], list[list[str]]]:
    """Build (headers, rows) for Quarter-by-Quarter Linescore (`Team | Q1..Q4 | Total/Final`)."""
    away_abbr, _, home_abbr = snapshot.get("matchup", "AWAY @ HOME").partition(" @ ")
    away_label = away_abbr or "AWAY"
    home_label = home_abbr or "HOME"

    teams = (boxscore or {}).get("teams", {})
    away_q: list[int] = teams.get(away_label, {}).get("quarter_scores", [])
    home_q: list[int] = teams.get(home_label, {}).get("quarter_scores", [])

    num_periods = max(4, len(away_q), len(home_q))
    period_headers = ["Q1", "Q2", "Q3", "Q4"]
    if num_periods == 5:
        period_headers.append("OT")
    elif num_periods > 5:
        period_headers.extend(f"OT{i - 3}" for i in range(4, num_periods))

    total_header = "Final" if str(snapshot.get("status", "")).startswith("Final") else "Total"
    headers = ["Team", *period_headers, total_header]

    away_cells = [str(away_q[i]) if i < len(away_q) else "-" for i in range(num_periods)]
    home_cells = [str(home_q[i]) if i < len(home_q) else "-" for i in range(num_periods)]

    rows = [
        [away_label, *away_cells, str(snapshot.get("away_score", 0))],
        [home_label, *home_cells, str(snapshot.get("home_score", 0))],
    ]
    return headers, rows


class QuarterSummaryAgent:
    """Isolated Haiku 4.5 sub-agent for quarter, halftime, and final box-score recaps."""

    SYSTEM_PROMPT = (
        "You are an NFL Broadcast Quarter-Break Analyst Sub-Agent. "
        "When invoked at a period milestone (END_Q1, HALFTIME, END_Q3, or FINAL):\n"
        "1. Always call `get_game_boxscore` first for the given `game_id`.\n"
        "2. Use the returned passing, lead rusher, and lead receiver stats for both the away "
        "and home teams to call `dispatch_quarter_summary`.\n"
        "3. ERROR RECOVERY RULE: If `get_game_boxscore` returns an error (`is_error=True`), "
        "NEVER fabricate or guess player statistics — set the player stat fields to "
        "'Stats temporarily unavailable' and write the storyline from the scoreboard snapshot alone."
    )

    def __init__(self, client: AsyncAnthropic, simulate_boxscore_error: bool = False):
        self.client = client
        self.simulate_boxscore_error = simulate_boxscore_error

    # -------------------------------------------------------------------------
    # Sub-Agent Tool Executor & Tabular Console Card Dispatcher
    # Handles `get_game_boxscore` (returning `is_error=True` on API failure so
    # Claude never hallucinates stats) and prints the ASCII tables on Turn 2.
    # -------------------------------------------------------------------------
    async def _execute_tool(
        self, name: str, tool_input: dict, snapshot: dict, turn_context: dict
    ) -> tuple[str, bool]:
        """Execute sub-agent tool and return (content_str, is_error)."""
        if name == "get_game_boxscore":
            gid = tool_input["game_id"]
            try:
                if self.simulate_boxscore_error:
                    raise BoxscoreFetchError("Simulated ESPN summary timeout (--test-error)")
                boxscore = await asyncio.to_thread(fetch_trimmed_boxscore, gid)
                turn_context["boxscore"] = boxscore
                return json.dumps(boxscore), False
            except BoxscoreFetchError as exc:
                print(f"  [WARN | SUB-AGENT] Boxscore tool error ({exc}) -> returning is_error=True")
                err_msg = (
                    f"Boxscore retrieval failed: {exc}. Do NOT invent player statistics; "
                    "call `dispatch_quarter_summary` with 'Stats temporarily unavailable' "
                    "for player leader fields."
                )
                return err_msg, True

        if name == "dispatch_quarter_summary":
            away_abbr, _, home_abbr = tool_input["matchup"].partition(" @ ")
            away_label = away_abbr or "AWAY"
            home_label = home_abbr or "HOME"

            ls_headers, ls_rows = build_linescore_table_data(
                snapshot, turn_context.get("boxscore")
            )
            ls_right_cols = set(range(1, len(ls_headers)))

            leader_headers = ["Team", "QB Passing", "Lead Rusher", "Lead Receiver"]
            leader_rows = [
                [
                    away_label,
                    tool_input["away_qb_stats"],
                    tool_input["away_lead_rusher"],
                    tool_input["away_lead_receiver"],
                ],
                [
                    home_label,
                    tool_input["home_qb_stats"],
                    tool_input["home_lead_rusher"],
                    tool_input["home_lead_receiver"],
                ],
            ]

            print(
                f"\n📊 [{tool_input['milestone']} SUMMARY | {tool_input['matchup']} | "
                f"{tool_input['score_line']}]"
            )
            print(format_ascii_table(ls_headers, ls_rows, right_align_cols=ls_right_cols))
            print(format_ascii_table(leader_headers, leader_rows))
            print(f"   RECAP: {tool_input['storyline']}\n")

            turn_context["summary_card"] = {
                "milestone": tool_input["milestone"],
                "matchup": tool_input["matchup"],
                "score_line": tool_input["score_line"],
                "away_team": away_label,
                "home_team": home_label,
                "linescore_headers": ls_headers,
                "linescore_rows": ls_rows,
                "away_qb_stats": tool_input["away_qb_stats"],
                "away_lead_rusher": tool_input["away_lead_rusher"],
                "away_lead_receiver": tool_input["away_lead_receiver"],
                "home_qb_stats": tool_input["home_qb_stats"],
                "home_lead_rusher": tool_input["home_lead_rusher"],
                "home_lead_receiver": tool_input["home_lead_receiver"],
                "storyline": tool_input["storyline"],
            }
            return json.dumps({"status": "summary_dispatched"}), False

        return f"Unknown tool: {name}", True

    # -------------------------------------------------------------------------
    # Quarantined 2-Turn Milestone Summary Loop (`claude-haiku-4-5`)
    # Runs in an isolated `messages[]` context so box-score payloads never bloat
    # the live play-by-play agent, returning the structured card for Kafka.
    # -------------------------------------------------------------------------
    async def generate_summary(self, snapshot: dict, milestone: str) -> dict | None:
        """Run the isolated 2-turn Haiku 4.5 loop and return the summary card dict."""
        print(
            f"  [SUB-AGENT] Spawning QuarterSummaryAgent ({SUMMARY_MODEL_ID}) "
            f"for {snapshot['matchup']} -> {milestone}"
        )
        turn_context: dict = {}
        messages = [
            {
                "role": "user",
                "content": (
                    f"Milestone reached: {milestone}\n"
                    f"Scoreboard snapshot: {json.dumps(snapshot)}"
                ),
            }
        ]

        # Force lookup tool on Turn 1; force dispatch_quarter_summary on Turn 2
        next_tool_choice: dict = {"type": "tool", "name": "get_game_boxscore"}

        while True:
            response = await self.client.messages.create(
                model=SUMMARY_MODEL_ID,
                max_tokens=1024,
                system=self.SYSTEM_PROMPT,
                tools=SUMMARY_TOOLS,
                tool_choice=next_tool_choice,
                messages=messages,
            )
            messages.append({"role": "assistant", "content": response.content})

            if response.stop_reason == "end_turn":
                break
            elif response.stop_reason == "tool_use":
                tool_results = []
                summary_sent = False
                called_boxscore = False
                for block in response.content:
                    if block.type == "tool_use":
                        if block.name == "get_game_boxscore":
                            called_boxscore = True
                        content_str, is_err = await self._execute_tool(
                            block.name, block.input, snapshot, turn_context
                        )
                        result_block: dict = {
                            "type": "tool_result",
                            "tool_use_id": block.id,
                            "content": content_str,
                        }
                        if is_err:
                            result_block["is_error"] = True
                        tool_results.append(result_block)
                        if block.name == "dispatch_quarter_summary":
                            summary_sent = True

                # Once the summary card has been dispatched, short-circuit Turn 3 to save tokens
                if summary_sent:
                    break
                next_tool_choice = (
                    {"type": "tool", "name": "dispatch_quarter_summary"}
                    if called_boxscore
                    else {"type": "auto"}
                )
                messages.append({"role": "user", "content": tool_results})
            else:
                print(
                    f"  [WARN | SUB-AGENT] {snapshot['matchup']}: Stopping on "
                    f"unhandled stop_reason='{response.stop_reason}'"
                )
                break

        return turn_context.get("summary_card")


# -----------------------------------------------------------------------------
# Standalone CLI Test & Scoreboard Inspection Helpers (--list-games / --test-*)
# Allows testing QuarterSummaryAgent and `is_error=True` recovery independently.
# -----------------------------------------------------------------------------
def _fetch_sample_scoreboard_game(game_id: str | None = None) -> tuple[dict, str]:
    """Fetch a real active or completed game from ESPN's scoreboard for standalone CLI testing."""
    req = urllib.request.Request(ESPN_SCOREBOARD_URL, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    candidates: list[dict] = []
    for event in data.get("events", []):
        comp = event["competitions"][0]
        competitors = comp["competitors"]
        home = next(c for c in competitors if c["homeAway"] == "home")
        away = next(c for c in competitors if c["homeAway"] == "away")
        status_desc = event["status"]["type"]["description"]
        snap = {
            "game_id": event["id"],
            "matchup": f"{away['team']['abbreviation']} @ {home['team']['abbreviation']}",
            "status": status_desc,
            "quarter": event["status"].get("period", 0),
            "clock": event["status"].get("displayClock", "0:00"),
            "away_score": int(away.get("score", 0)),
            "home_score": int(home.get("score", 0)),
        }
        if game_id and snap["game_id"] == game_id:
            milestone = "FINAL" if status_desc.startswith("Final") else "HALFTIME"
            return snap, milestone
        if status_desc != "Scheduled":
            candidates.append(snap)

    if not candidates:
        raise RuntimeError("No active or completed NFL games found on current ESPN scoreboard.")

    # ESPN orders the weekly slate chronologically (Thursday at [0] -> Sunday Night at [-1])
    chosen = candidates[-1]
    milestone = "FINAL" if chosen["status"].startswith("Final") else "END_Q3"
    return chosen, milestone


def _list_scoreboard_games() -> None:
    """Print all current-week NFL game IDs, scores, and statuses from ESPN."""
    req = urllib.request.Request(ESPN_SCOREBOARD_URL, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    print("Current NFL Week Games on ESPN Scoreboard:")
    for event in data.get("events", []):
        comp = event["competitions"][0]
        home = next(c for c in comp["competitors"] if c["homeAway"] == "home")
        away = next(c for c in comp["competitors"] if c["homeAway"] == "away")
        status_desc = event["status"]["type"]["description"]
        print(
            f"  game_id={event['id']} | "
            f"{away['team']['abbreviation']} {away.get('score', 0)} @ "
            f"{home['team']['abbreviation']} {home.get('score', 0)} ({status_desc})"
        )


async def _run_cli_test(game_id: str | None, simulate_error: bool) -> None:
    """Load API key from Vault and run a standalone QuarterSummaryAgent test."""
    from vault_config import fetch_anthropic_api_key

    api_key = await asyncio.to_thread(fetch_anthropic_api_key)
    snap, milestone = await asyncio.to_thread(_fetch_sample_scoreboard_game, game_id)
    async with AsyncAnthropic(api_key=api_key) as client:
        subagent = QuarterSummaryAgent(client, simulate_boxscore_error=simulate_error)
        await subagent.generate_summary(snap, milestone)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Standalone QuarterSummaryAgent Sub-Agent Tester")
    parser.add_argument("--list-games", action="store_true", help="List all game_ids on this week's scoreboard")
    parser.add_argument("--test-latest", action="store_true", help="Run against the latest active/completed ESPN game")
    parser.add_argument("--game-id", type=str, default=None, help="Specific ESPN game_id to summarize")
    parser.add_argument(
        "--test-error",
        action="store_true",
        help="Simulate box-score timeout to test CCA-F is_error=True graceful degradation",
    )
    cli_args = parser.parse_args()

    if cli_args.list_games:
        _list_scoreboard_games()
    elif cli_args.test_latest or cli_args.game_id or cli_args.test_error:
        asyncio.run(_run_cli_test(cli_args.game_id, cli_args.test_error))
    else:
        parser.print_help()
