"""
================================================================================
Module:       sportscaster_agent.py
Role:         End-of-Game 3-Paragraph News Bulletin Sub-Agent (SportscasterAgent)
Spec / ADRs:  NFL/SPEC.md (v4.1 | ADR-014..ADR-018)
Model:        claude-sonnet-4-6 (Real-Time Tiered Escalation per ADR-016)
Integrations: kafka_events.py (24h per-game highlight + QUARTER_SUMMARY timeline),
              quarter_summary_agent.py (trimmed ESPN boxscore + tabular helpers),
              scheduled 30s post-FINAL by nfl_sunday_agent.py -> NFL/bulletins/*.md
Description:  Scheduled as an isolated background sub-agent task 30 seconds after
              a tracked live game hits FINAL (allowing ESPN's final-play box-score
              totals to settle). Consumes the pre-cleaned chronological play
              highlights & quarter summaries for that `game_id` from Kafka
              (~1,200 distilled tokens — zero context bloat!) alongside the
              trimmed ESPN box-score lookup tool, authors 3 pure narrative prose
              paragraphs, and deterministically appends Markdown Quarter Linescore,
              Official Team Leaders, and Quarter-Progression Footnote Tables (0
              extra LLM output tokens) to `NFL/bulletins/`.
Usage:        python3 -u NFL/sportscaster_agent.py --test-latest
              python3 -u NFL/sportscaster_agent.py --all-stream
              python3 -u NFL/sportscaster_agent.py --game-id <espn_game_id>
              python3 -u NFL/sportscaster_agent.py --from-espn [--game-id <id>]
================================================================================
"""

import argparse
import asyncio
import datetime
import json
from pathlib import Path
from anthropic import AsyncAnthropic

from kafka_events import KafkaEventBus
from quarter_summary_agent import (
    BoxscoreFetchError,
    ESPN_SCOREBOARD_URL,
    QuarterSummaryAgent,
    build_linescore_table_data,
    fetch_trimmed_boxscore,
    format_ascii_table,
)

SPORTSCASTER_MODEL_ID = "claude-sonnet-4-6"
BULLETINS_DIR = Path(__file__).resolve().parent / "bulletins"

SPORTSCASTER_TOOLS = [
    {
        "name": "get_game_boxscore",
        "description": (
            "REQUIRED FIRST STEP. Retrieve official final passing (QB), lead rushing, and "
            "lead receiving statistics plus quarter linescores for the completed NFL game."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "game_id": {"type": "string", "description": "ESPN event game_id"}
            },
            "required": ["game_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "publish_game_bulletin",
        "description": (
            "Publish the final 3-paragraph sportscaster news report after reviewing the "
            "chronological Kafka event timeline and official ESPN boxscore."
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "headline": {
                    "type": "string",
                    "description": "Punchy newspaper/ESPN-style post-game headline (<90 chars)",
                },
                "final_score_banner": {
                    "type": "string",
                    "description": "e.g., 'FINAL: SF 31, LAC 21'",
                },
                "lead_paragraph": {
                    "type": "string",
                    "description": "Paragraph 1 (The Lead): Final score, decisive outcome, and top storyline.",
                },
                "momentum_paragraph": {
                    "type": "string",
                    "description": (
                        "Paragraph 2 (How It Unfolded): Chronological momentum swings, key scoring "
                        "plays, and quarter-by-quarter flow grounded in the Kafka timeline & linescores."
                    ),
                },
                "boxscore_paragraph": {
                    "type": "string",
                    "description": (
                        "Paragraph 3 (Star Performances in Prose): Narrative recap of the standout "
                        "quarterback, rushing, and receiving performances in smooth journalistic prose "
                        "(avoid raw tables or bullet lists; tabular box-score footnotes are appended automatically)."
                    ),
                },
            },
            "required": [
                "headline",
                "final_score_banner",
                "lead_paragraph",
                "momentum_paragraph",
                "boxscore_paragraph",
            ],
            "additionalProperties": False,
        },
    },
]


class SportscasterAgent:
    """Sonnet 4.6 post-game reporter synthesizing Kafka game timelines + ESPN boxscores."""

    SYSTEM_PROMPT = (
        "You are an AP / ESPN NFL Beat Reporter writing an immediate post-game bulletin. "
        "You receive a pre-filtered chronological timeline of key game events from Apache Kafka "
        "plus access to the official final boxscore.\n"
        "1. Always call `get_game_boxscore` first.\n"
        "2. Then call `publish_game_bulletin` with three crisp, engaging journalistic prose paragraphs:\n"
        "   - Paragraph 1 (Lead): The final result, decisive margin/climax, and big-picture takeaway.\n"
        "   - Paragraph 2 (Game Flow): How the game unfolded chronologically across quarters using "
        "the Kafka highlight timeline and quarter linescores.\n"
        "   - Paragraph 3 (Star Performances): Weave the decisive QB, rushing, and receiving performances "
        "into smooth narrative prose (do NOT output Markdown tables or bullet lists—official tabular "
        "box-score and quarter-summary footnotes are appended automatically below your prose).\n"
        "3. GROUNDING RULE: Never invent plays or statistics not present in the Kafka timeline or "
        "boxscore tool output. If `get_game_boxscore` returns `is_error=True`, note in Paragraph 3 "
        "that official player box-score totals were unavailable at press time."
    )

    def __init__(self, client: AsyncAnthropic, event_bus: KafkaEventBus):
        self.client = client
        self.event_bus = event_bus

    # -------------------------------------------------------------------------
    # GitHub-Flavored Markdown Table Formatter
    # Escapes pipe/newline characters and formats aligned Markdown tables so
    # post-game numeric footnotes render cleanly with zero LLM output tokens.
    # -------------------------------------------------------------------------
    @staticmethod
    def _md_cell(value: object) -> str:
        """Escape pipe characters and collapse newlines inside a Markdown cell."""
        return str(value).replace("|", "\\|").replace("\n", " ").strip()

    @classmethod
    def _format_markdown_table(
        cls,
        headers: list[str],
        rows: list[list[str]],
        right_align_cols: set[int] | None = None,
    ) -> str:
        """Render headers and rows as a GitHub-Flavored Markdown table."""
        right_cols = right_align_cols or set()
        header_line = "| " + " | ".join(cls._md_cell(h) for h in headers) + " |"
        sep_cells = [
            "---:" if idx in right_cols else ":---" for idx in range(len(headers))
        ]
        sep_line = "| " + " | ".join(sep_cells) + " |"
        body_lines = [
            "| " + " | ".join(cls._md_cell(cell) for cell in row) + " |"
            for row in rows
        ]
        return "\n".join([header_line, sep_line, *body_lines])

    # -------------------------------------------------------------------------
    # Kafka Quarter-Summary Extractor
    # Collects END_Q1, HALFTIME, END_Q3, and FINAL summary cards recorded in
    # Kafka during the broadcast so they appear as a chronological log footnote.
    # -------------------------------------------------------------------------
    @staticmethod
    def _extract_quarter_summaries(timeline: list[dict]) -> list[dict]:
        """Extract deduplicated QUARTER_SUMMARY records captured in Kafka across Q1..FINAL."""
        by_milestone: dict[str, dict] = {}
        for event in timeline:
            if event.get("category") == "QUARTER_SUMMARY":
                milestone = event.get("milestone")
                if milestone:
                    by_milestone[milestone] = event
            elif event.get("event_type") == "QUARTER_SUMMARY":
                payload = event.get("payload")
                if isinstance(payload, dict) and payload.get("milestone"):
                    by_milestone[payload["milestone"]] = payload
        order = ["END_Q1", "HALFTIME", "END_Q3", "FINAL"]
        ordered = [by_milestone[m] for m in order if m in by_milestone]
        for key, val in by_milestone.items():
            if key not in order:
                ordered.append(val)
        return ordered

    # -------------------------------------------------------------------------
    # Team Statistical Leaders Row Builder (With Graceful Fallback)
    # Builds Away/Home QB, Rusher, and Receiver rows from the settled official
    # boxscore, falling back to Kafka quarter cards if ESPN's endpoint errors.
    # -------------------------------------------------------------------------
    @staticmethod
    def _extract_leader_rows(
        snapshot: dict, boxscore: dict | None, quarter_summaries: list[dict]
    ) -> list[list[str]]:
        """Return [Team, QB Passing, Lead Rusher, Lead Receiver] rows for both teams."""
        away_abbr, _, home_abbr = snapshot.get("matchup", "AWAY @ HOME").partition(" @ ")
        away_label = away_abbr or "AWAY"
        home_label = home_abbr or "HOME"

        teams = (boxscore or {}).get("teams", {})
        if teams:
            rows = []
            for label in (away_label, home_label):
                team_stats = teams.get(label, {})
                passing_list = team_stats.get("passing") or ["Stats temporarily unavailable"]
                rows.append([
                    label,
                    "; ".join(passing_list),
                    team_stats.get("lead_rusher", "Stats temporarily unavailable"),
                    team_stats.get("lead_receiver", "Stats temporarily unavailable"),
                ])
            return rows

        if quarter_summaries:
            latest = quarter_summaries[-1]
            return [
                [
                    away_label,
                    latest.get("away_qb_stats", "Stats temporarily unavailable"),
                    latest.get("away_lead_rusher", "Stats temporarily unavailable"),
                    latest.get("away_lead_receiver", "Stats temporarily unavailable"),
                ],
                [
                    home_label,
                    latest.get("home_qb_stats", "Stats temporarily unavailable"),
                    latest.get("home_lead_rusher", "Stats temporarily unavailable"),
                    latest.get("home_lead_receiver", "Stats temporarily unavailable"),
                ],
            ]

        unavailable = "Stats temporarily unavailable"
        return [
            [away_label, unavailable, unavailable, unavailable],
            [home_label, unavailable, unavailable, unavailable],
        ]

    # -------------------------------------------------------------------------
    # Zero-Token Tabular Footnote Generator (ADR-017)
    # Deterministically assembles the Scoring by Quarter, Official Team Leaders,
    # and Quarter-by-Quarter Summary Log tables in both Markdown and ASCII.
    # -------------------------------------------------------------------------
    def _build_tabular_footnotes(
        self, snapshot: dict, boxscore: dict | None, timeline: list[dict]
    ) -> tuple[str, str]:
        """Deterministically build Markdown and ASCII tabular footnotes (0 LLM output tokens)."""
        q_summaries = self._extract_quarter_summaries(timeline)
        if boxscore is None and q_summaries and q_summaries[-1].get("linescore_headers"):
            ls_headers = q_summaries[-1]["linescore_headers"]
            ls_rows = q_summaries[-1]["linescore_rows"]
        else:
            ls_headers, ls_rows = build_linescore_table_data(snapshot, boxscore)
        ls_right_cols = set(range(1, len(ls_headers)))

        leader_headers = ["Team", "QB Passing", "Lead Rusher", "Lead Receiver"]
        leader_rows = self._extract_leader_rows(snapshot, boxscore, q_summaries)

        md_sections = [
            "---\n\n## Box-Score & Quarter Summary Footnote",
            "### Scoring by Quarter\n\n"
            + self._format_markdown_table(ls_headers, ls_rows, right_align_cols=ls_right_cols),
            "### Official Team Leaders\n\n"
            + self._format_markdown_table(leader_headers, leader_rows),
        ]

        ascii_sections = [
            "   [BOX-SCORE & QUARTER SUMMARY FOOTNOTE]",
            format_ascii_table(ls_headers, ls_rows, right_align_cols=ls_right_cols),
            format_ascii_table(leader_headers, leader_rows),
        ]

        if q_summaries:
            recap_headers = ["Milestone", "Score", "Quarter Summary Recap"]
            recap_rows = [
                [
                    qs.get("milestone", ""),
                    qs.get("score_line", ""),
                    qs.get("storyline", ""),
                ]
                for qs in q_summaries
            ]
            md_sections.append(
                "### Quarter-by-Quarter Summary Log\n\n"
                + self._format_markdown_table(recap_headers, recap_rows)
            )
            ascii_sections.append(format_ascii_table(recap_headers, recap_rows))

        return "\n\n".join(md_sections) + "\n", "\n".join(ascii_sections)

    # -------------------------------------------------------------------------
    # Markdown Bulletin File Writer
    # Combines Sonnet's 3 narrative prose paragraphs with the deterministic
    # tabular box-score footnote and writes `NFL/bulletins/YYYY-MM-DD_*.md`.
    # -------------------------------------------------------------------------
    def _save_markdown_bulletin(
        self,
        snapshot: dict,
        bulletin: dict,
        timeline: list[dict],
        boxscore: dict | None,
    ) -> tuple[Path, str]:
        """Save the complete Markdown article + tabular footnote to `NFL/bulletins/`."""
        BULLETINS_DIR.mkdir(parents=True, exist_ok=True)
        date_str = datetime.date.today().isoformat()
        safe_matchup = snapshot["matchup"].replace(" @ ", "_at_").replace(" ", "_")
        out_path = BULLETINS_DIR / f"{date_str}_{safe_matchup}.md"

        md_footnote, ascii_footnote = self._build_tabular_footnotes(
            snapshot, boxscore, timeline
        )

        md_content = (
            f"# {bulletin['headline']}\n\n"
            f"**{bulletin['final_score_banner']}** | *Game ID: `{snapshot['game_id']}`* | "
            f"*Synthesized from {len(timeline)} Kafka event(s) + Official ESPN Boxscore*\n\n"
            f"---\n\n"
            f"{bulletin['lead_paragraph']}\n\n"
            f"{bulletin['momentum_paragraph']}\n\n"
            f"{bulletin['boxscore_paragraph']}\n\n"
            f"{md_footnote}"
        )
        out_path.write_text(md_content, encoding="utf-8")
        return out_path, ascii_footnote

    # -------------------------------------------------------------------------
    # Sub-Agent Tool Executor (`get_game_boxscore` & `publish_game_bulletin`)
    # Fetches the settled ESPN boxscore on Turn 1 and writes/prints the final
    # prose report + tabular footnote when Sonnet calls `publish_game_bulletin`.
    # -------------------------------------------------------------------------
    async def _execute_tool(
        self,
        name: str,
        tool_input: dict,
        snapshot: dict,
        timeline: list[dict],
        turn_context: dict,
    ) -> tuple[str, bool]:
        """Execute SportscasterAgent tool call and return (json_result, is_error)."""
        if name == "get_game_boxscore":
            gid = tool_input["game_id"]
            try:
                boxscore = await asyncio.to_thread(fetch_trimmed_boxscore, gid)
                turn_context["boxscore"] = boxscore
                return json.dumps(boxscore), False
            except BoxscoreFetchError as exc:
                print(f"  [WARN | SPORTSCASTER] Boxscore error ({exc}) -> returning is_error=True")
                return (
                    f"Boxscore retrieval failed: {exc}. Do NOT fabricate stats; note in "
                    "Paragraph 3 that official boxscore totals were unavailable at press time.",
                    True,
                )

        if name == "publish_game_bulletin":
            saved_path, ascii_footnote = self._save_markdown_bulletin(
                snapshot, tool_input, timeline, turn_context.get("boxscore")
            )
            print(
                f"\n📰 [SPORTSCASTER BULLETIN | {tool_input['final_score_banner']} | "
                f"model={SPORTSCASTER_MODEL_ID}]"
            )
            print(f"   HEADLINE: {tool_input['headline']}\n")
            print(f"   {tool_input['lead_paragraph']}\n")
            print(f"   {tool_input['momentum_paragraph']}\n")
            print(f"   {tool_input['boxscore_paragraph']}\n")
            print(f"{ascii_footnote}\n")
            print(f"   [SAVED] Markdown article -> {saved_path}\n")
            return json.dumps({"status": "published", "path": str(saved_path)}), False

        return f"Unknown tool: {name}", True

    # -------------------------------------------------------------------------
    # Post-Game Bulletin Synthesis Loop (`claude-sonnet-4-6`, ADR-015 & ADR-016)
    # Reads the game's 24h Kafka timeline (exiting at 0 tokens if empty), forces
    # `get_game_boxscore` on Turn 1, and forces `publish_game_bulletin` on Turn 2.
    # -------------------------------------------------------------------------
    async def generate_bulletin(
        self, snapshot: dict, timeline_override: list[dict] | None = None
    ) -> Path | None:
        """Synthesize and save the 3-paragraph post-game bulletin from Kafka + ESPN."""
        gid = snapshot["game_id"]
        if timeline_override is not None:
            timeline = timeline_override
        else:
            timeline = await asyncio.to_thread(self.event_bus.fetch_game_timeline, gid)
            if not timeline:
                print(
                    f"  [SPORTSCASTER] Skipping {snapshot.get('matchup', gid)}: "
                    "0 events in Kafka stream (0 tokens)."
                )
                return None

        timeline_bytes = len(json.dumps(timeline).encode("utf-8"))
        print(
            f"  [SPORTSCASTER] Loaded {len(timeline)} chronological Kafka event(s) "
            f"({timeline_bytes:,} bytes) for {snapshot['matchup']} -> invoking {SPORTSCASTER_MODEL_ID}"
        )

        messages = [
            {
                "role": "user",
                "content": (
                    f"Final Scoreboard Snapshot: {json.dumps(snapshot)}\n"
                    f"Chronological Kafka Highlight & Quarter Timeline ({len(timeline)} events):\n"
                    f"{json.dumps(timeline, indent=2)}"
                ),
            }
        ]

        next_tool_choice: dict = {"type": "tool", "name": "get_game_boxscore"}
        saved_file: Path | None = None
        turn_context: dict = {}

        while True:
            response = await self.client.messages.create(
                model=SPORTSCASTER_MODEL_ID,
                max_tokens=2500,
                system=self.SYSTEM_PROMPT,
                tools=SPORTSCASTER_TOOLS,
                tool_choice=next_tool_choice,
                messages=messages,
            )
            messages.append({"role": "assistant", "content": response.content})

            if response.stop_reason == "end_turn":
                print(
                    f"  [WARN | SPORTSCASTER] {snapshot['matchup']}: Model ended turn "
                    "without calling publish_game_bulletin."
                )
                break
            elif response.stop_reason == "tool_use":
                tool_results = []
                published = False
                called_boxscore = False
                for block in response.content:
                    if block.type == "tool_use":
                        if block.name == "get_game_boxscore":
                            called_boxscore = True
                        content_str, is_err = await self._execute_tool(
                            block.name, block.input, snapshot, timeline, turn_context
                        )
                        result_block: dict = {
                            "type": "tool_result",
                            "tool_use_id": block.id,
                            "content": content_str,
                        }
                        if is_err:
                            result_block["is_error"] = True
                        tool_results.append(result_block)

                        if block.name == "publish_game_bulletin" and not is_err:
                            saved_file = Path(json.loads(content_str)["path"])
                            published = True

                if published:
                    break
                # Deterministically force publish_game_bulletin on Turn 2 so Sonnet
                # never writes plain text + stop_reason='end_turn' without saving the file
                next_tool_choice = (
                    {"type": "tool", "name": "publish_game_bulletin"}
                    if called_boxscore
                    else {"type": "auto"}
                )
                messages.append({"role": "user", "content": tool_results})
            else:
                print(
                    f"  [WARN | SPORTSCASTER] {snapshot['matchup']}: Stopping on "
                    f"unhandled stop_reason='{response.stop_reason}'"
                )
                break

        return saved_file


# -----------------------------------------------------------------------------
# Standalone CLI Runners (Kafka-Gated Stream Mode & Opt-In `--from-espn` Mode)
# Supports generating bulletins strictly from tracked Kafka games or running an
# ad-hoc preview on completed ESPN games without polluting the live Kafka topic.
# -----------------------------------------------------------------------------
async def _run_cli_from_kafka(game_id: str | None, all_stream: bool = False) -> None:
    """Run SportscasterAgent strictly against games present in the 24h Kafka stream."""
    from vault_config import fetch_anthropic_api_key

    bus = KafkaEventBus.from_env()
    stream_games = await asyncio.to_thread(bus.list_stream_games)

    if not stream_games:
        print(
            f"No tracked NFL games currently in Kafka stream '{bus.topic}' (24h window). "
            "Exiting cleanly (0 tokens)."
        )
        return

    # Refresh current scoreboard statuses/scores so Final games in Kafka get accurate final scores
    try:
        import urllib.request

        req = urllib.request.Request(ESPN_SCOREBOARD_URL, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=10) as resp:
            sb_data = json.loads(resp.read().decode("utf-8"))
        live_by_id: dict[str, dict] = {}
        for ev in sb_data.get("events", []):
            comp = ev["competitions"][0]
            home = next(c for c in comp["competitors"] if c["homeAway"] == "home")
            away = next(c for c in comp["competitors"] if c["homeAway"] == "away")
            live_by_id[ev["id"]] = {
                "game_id": ev["id"],
                "matchup": f"{away['team']['abbreviation']} @ {home['team']['abbreviation']}",
                "status": ev["status"]["type"]["description"],
                "quarter": ev["status"].get("period", 4),
                "clock": ev["status"].get("displayClock", "0:00"),
                "away_score": int(away.get("score", 0)),
                "home_score": int(home.get("score", 0)),
            }
    except Exception:
        live_by_id = {}

    if all_stream:
        targets = [
            live_by_id.get(gid, snap)
            for gid, snap in stream_games.items()
            if str(live_by_id.get(gid, snap).get("status", "")).startswith("Final")
        ]
        if not targets:
            print(
                f"Found {len(stream_games)} tracked game(s) in Kafka, "
                "but none are marked Final on ESPN yet. Exiting (0 tokens)."
            )
            return
    elif game_id:
        if game_id not in stream_games:
            print(
                f"game_id={game_id} is not in Kafka stream '{bus.topic}' "
                f"(tracked games: {list(stream_games.keys())}). Exiting (0 tokens)."
            )
            return
        targets = [live_by_id.get(game_id, stream_games[game_id])]
    else:
        finals_in_stream = [
            live_by_id.get(gid, snap)
            for gid, snap in stream_games.items()
            if str(live_by_id.get(gid, snap).get("status", "")).startswith("Final")
        ]
        if finals_in_stream:
            targets = [finals_in_stream[-1]]
        else:
            last_gid, last_snap = list(stream_games.items())[-1]
            targets = [live_by_id.get(last_gid, last_snap)]

    api_key = await asyncio.to_thread(fetch_anthropic_api_key)
    async with AsyncAnthropic(api_key=api_key) as client:
        reporter = SportscasterAgent(client, bus)
        for snap in targets:
            await reporter.generate_bulletin(snap)


def _fetch_latest_final_espn_game(game_id: str | None = None) -> dict:
    """Fetch a specific game_id or the most recently completed Final game on ESPN's scoreboard."""
    import urllib.request

    req = urllib.request.Request(ESPN_SCOREBOARD_URL, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    finals: list[dict] = []
    for event in data.get("events", []):
        comp = event["competitions"][0]
        home = next(c for c in comp["competitors"] if c["homeAway"] == "home")
        away = next(c for c in comp["competitors"] if c["homeAway"] == "away")
        status_desc = event["status"]["type"]["description"]
        snap = {
            "game_id": event["id"],
            "matchup": f"{away['team']['abbreviation']} @ {home['team']['abbreviation']}",
            "status": status_desc,
            "quarter": event["status"].get("period", 4),
            "clock": event["status"].get("displayClock", "0:00"),
            "away_score": int(away.get("score", 0)),
            "home_score": int(home.get("score", 0)),
        }
        if game_id and snap["game_id"] == game_id:
            return snap
        if status_desc.startswith("Final"):
            finals.append(snap)

    if game_id:
        raise RuntimeError(f"game_id={game_id} not found on current ESPN scoreboard.")
    if not finals:
        raise RuntimeError("No completed (Final) NFL games found on current ESPN scoreboard.")
    return finals[-1]


async def _run_cli_from_espn(game_id: str | None) -> None:
    """Ad-hoc CLI mode for completed ESPN games (does NOT write to live Kafka topic)."""
    from vault_config import fetch_anthropic_api_key

    snap = await asyncio.to_thread(_fetch_latest_final_espn_game, game_id)
    print(
        f"  [CLI --from-espn] Selected completed ESPN game: {snap['matchup']} "
        f"({snap['away_score']}-{snap['home_score']}, game_id={snap['game_id']}) — "
        "leaving live Kafka topic untouched."
    )

    bus = KafkaEventBus.from_env()
    existing_timeline = await asyncio.to_thread(bus.fetch_game_timeline, snap["game_id"])

    api_key = await asyncio.to_thread(fetch_anthropic_api_key)
    async with AsyncAnthropic(api_key=api_key) as client:
        if existing_timeline:
            timeline = existing_timeline
        else:
            q_agent = QuarterSummaryAgent(client)
            final_card = await q_agent.generate_summary(snap, "FINAL")
            timeline = [
                {
                    "category": "QUARTER_MILESTONE",
                    "milestone": "FINAL",
                    "matchup": snap["matchup"],
                    "score": f"{snap['away_score']}-{snap['home_score']}",
                    "note": "Ad-hoc --from-espn run (full play-by-play stream was not recorded in Kafka; use official quarter linescores & boxscore).",
                }
            ]
            if final_card:
                timeline.append({"category": "QUARTER_SUMMARY", **final_card})

        reporter = SportscasterAgent(client, bus)
        await reporter.generate_bulletin(snap, timeline_override=timeline)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Standalone SportscasterAgent Post-Game Bulletin Runner")
    parser.add_argument(
        "--test-latest",
        action="store_true",
        help="Generate 3-paragraph bulletin for the latest Final/tracked game in the Kafka stream",
    )
    parser.add_argument(
        "--all-stream",
        action="store_true",
        help="Generate 3-paragraph bulletins for ALL Final games currently tracked in the Kafka stream",
    )
    parser.add_argument(
        "--from-espn",
        action="store_true",
        help="Ad-hoc run against the latest Final game on ESPN (or --game-id) without writing to live Kafka",
    )
    parser.add_argument(
        "--game-id",
        type=str,
        default=None,
        help="Specific ESPN game_id (checks Kafka by default, or ESPN directly when paired with --from-espn)",
    )
    cli_args = parser.parse_args()

    if cli_args.from_espn:
        asyncio.run(_run_cli_from_espn(cli_args.game_id))
    elif cli_args.all_stream or cli_args.test_latest or cli_args.game_id:
        asyncio.run(_run_cli_from_kafka(cli_args.game_id, all_stream=cli_args.all_stream))
    else:
        parser.print_help()
