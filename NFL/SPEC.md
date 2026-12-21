# Specification: NFL Sunday Telemetry Agent

* **Target File:** `NFL/nfl_sunday_agent.py`
* **Current Implemented Version:** `v2.2` (Cost-Optimized: `claude-haiku-4-5` + Regex Pre-Filter + Turn-1 Short-Circuit)
* **CCA-F Exam Domains Covered:** Domain 1 (Agentic Architecture & Orchestration), Domain 2 (Context & Cost Optimization), Domain 3 (Tool Design & `tool_choice`), Domain 4 (Reliability, Guardrails & Error Isolation)

---

## 1. Purpose & Scope

Monitor ESPN's public NFL Scoreboard endpoint during live game windows, pre-filter routine plays locally in Python using regex and scoreboard diffs (`0` tokens), classify genuinely material game events using **`claude-haiku-4-5`**, and dispatch high-urgency alerts without duplicate/PAT echo spam.

### Non-Goals (Out of Scope for v2.1)
* Hardcoded simulated game execution when no live NFL games are active.
* Unbounded multi-hour `messages[]` conversation history across polls.
* Multi-model escalation to Sonnet/Opus (`v2.1` uses `claude-haiku-4-5` exclusively to minimize token spend).

---

## 2. Data & Tool Contracts (Shared Invariants)

### 2.1 Normalized Game Snapshot Schema
Produced by `fetch_nfl_games() -> list[dict]`:

| Field | Type | Description |
| :--- | :--- | :--- |
| `game_id` | `str` | Unique ESPN event identifier (e.g., `"401772999"`) |
| `matchup` | `str` | `"AWAY @ HOME"` abbreviation format (e.g., `"MIN @ NE"`) |
| `status` | `str` | ESPN status description (`"Scheduled"`, `"In Progress"`, `"Final"`, etc.) |
| `quarter` | `int` | Current period (`0` if pre-game) |
| `clock` | `str` | Display clock (e.g., `"6:09"`) |
| `away_score` / `home_score` | `int` | Current integer team scores |
| `is_red_zone` | `bool` | Whether offense is inside opponent's 20-yard line |
| `down_distance` | `str` | Short situational string (e.g., `"1st & 10 at NE 15"`) |
| `last_play` | `str` | Text description of most recent play |

### 2.2 Deterministic Pre-Filter Contract (`_check_material_change`)
Before making any Anthropic API call, `GameAgent` evaluates `(prev_snapshot, snapshot)` in pure Python:
* **Skipped Locally (`0` tokens, updates `self.prev_snapshot = snapshot`):**
  1. Initial startup baseline (`prev_snapshot is None`) unless the game is *currently* in the red zone, Q4/OT `<= 2:00`, or `last_play` matches `HIGH_IMPACT_PLAY_RE`.
  2. Routine 1-point PAT kicks (`total_score_delta == 1` or `PAT_PLAY_RE` match `\bextra point is (?:good|no good)\b` with `total_score_delta <= 1`).
  3. Midfield / subsequent-down plays where score delta `< 2`, no new red-zone entry occurred, Q4 `2:00` boundary was not just crossed, game did not just go `"Final"`, and a newly changed `last_play` does **not** match `HIGH_IMPACT_PLAY_RE` (`\b(touchdown|intercept(?:ed|ion)|fumbles?|blocked|safety|onside)\b`).
* **Forwarded to `claude-haiku-4-5`:**
  1. Material score change (`away_delta >= 2` or `home_delta >= 2`: TD, FG, safety, or 2-pt conversion).
  2. New red-zone entry (`not prev["is_red_zone"] and curr["is_red_zone"]`).
  3. Two-minute drill entry (`quarter >= 4` and clock crosses from `> 120s` to `<= 120s`).
  4. Final transition (`prev["status"] == "In Progress"` and `curr["status"] != "In Progress"`).
  5. High-impact play text (`last_play` changed and matches `HIGH_IMPACT_PLAY_RE`).

### 2.3 Tool Contracts & Agentic Loop Invariants
1. **Model Selection:** Exclusively uses `MODEL_ID = "claude-haiku-4-5"`.
2. **Prerequisite Classification (`classify_game_event`):**
   * Turn 1 **must** enforce `tool_choice={"type": "tool", "name": "classify_game_event"}`.
   * Strict JSON schema (`additionalProperties: False`, all 5 fields `required`, nullable `key_player`).
3. **Post-Turn-1 Short-Circuit Guardrail (`ADR-008`):**
   * Immediately after executing `classify_game_event` on Turn 1, Python inspects `urgency` and `event_type`.
   * If `urgency != "HIGH"` (`"LOW"` or `"MEDIUM"`) or `event_type == "ROUTINE_UPDATE"`, Python breaks out of the agentic loop immediately — skipping Turn 2 (`0` extra tokens) and deterministically preventing non-`HIGH` alerts.
4. **Conditional Alerting (`dispatch_alert`):**
   * Reached **only** when Turn 1 classifies `urgency == "HIGH"` and `event_type != "ROUTINE_UPDATE"`.
   * Turn 2+ **must** relax `tool_choice` to `{"type": "auto"}`.
   * Only invoked by Claude for genuinely **new** `HIGH` urgency events not already covered in `recent_alerts`.
5. **Protocol Integrity & Defensive Termination:**
   * Assistant `response.content` blocks appended intact; every `tool_use` block receives a matching `tool_result` (`tool_use_id == block.id`) whenever continuing to a subsequent turn.
   * Loop breaks cleanly on `"end_turn"`, Turn-1 short-circuit, or any unexpected `stop_reason`.

---

## 3. Architecture: `v2.2` — Async Fan-Out + Pre-Filter + Haiku + Turn-1 Short-Circuit

### 3.1 Motivation
Live telemetry during `MIN @ NE` revealed two operational issues:
1. **"Extra-Point Echo" (`ADR-005`):** Stateless diffs caused a `+1` PAT kick 30 seconds after a touchdown to fire a duplicate `TOUCHDOWN` alert.
2. **Token Spend on Routine & Non-Urgent Events (`ADR-006`, `ADR-007`, `ADR-008`):** Evaluating every 30-second midfield run/huddle on `claude-sonnet-4-6` consumed ~\$0.25 in ~25 minutes for a single game (~2,000 tokens per routine play). Combining a Python regex + state-diff pre-filter (~85% fewer LLM calls), `claude-haiku-4-5` (~3x lower cost per token), and a post-Turn-1 short-circuit on `LOW`/`MEDIUM` classifications (~50% token savings on non-alert classifications) cuts total token spend by **>96%**.

### 3.2 `v2.2` Flow Diagram

```mermaid
flowchart TD
    Poll["run_monitor(): Fetch ESPN Scoreboard via asyncio.to_thread (every 30s)"] --> CheckActive{"Any games In Progress or tracked?"}
    CheckActive -- "No" --> Exit(["Clean Exit"])
    CheckActive -- "Yes" --> Spawn["Spawn GameAgent(game_id) for any newly live game"]

    Spawn --> Gather["asyncio.gather(*tasks, return_exceptions=True) bounded by Semaphore(8)"]

    subgraph ParallelAgents ["Concurrent Isolated GameAgents"]
        Gather --> Diff{"snapshot != prev_snapshot?"}
        Diff -- "No" --> NoOp["Return (0 tokens)"]
        Diff -- "Yes" --> PreFilter{"_check_material_change(): Regex + Score/Zone/Clock Gate"}
        PreFilter -- "Routine / PAT (No major signal)" --> SaveQuiet["Update prev_snapshot & skip Claude (0 tokens)"]
        PreFilter -- "Material Signal Detected" --> Turn1["Turn 1: claude-haiku-4-5 forced classify_game_event"]
        Turn1 --> UrgencyGate{"urgency == HIGH and not ROUTINE_UPDATE?"}
        UrgencyGate -- "No (LOW / MEDIUM)" --> ShortCircuit["Break after Turn 1 (Skip Turn 2 & update prev_snapshot)"]
        UrgencyGate -- "Yes (HIGH)" --> Turn2["Turn 2+: tool_choice=auto -> dispatch_alert -> end_turn"]
    end

    NoOp --> Isolation["Collect results & log per-game exceptions without crashing siblings"]
    SaveQuiet --> Isolation
    ShortCircuit --> Isolation
    Turn2 --> Isolation

    Isolation --> StillLive{"Any games still In Progress?"}
    StillLive -- "Yes" --> Sleep["await asyncio.sleep(30)"] --> Poll
    StillLive -- "No" --> Exit
```

### 3.3 Acceptance Criteria
- [x] **AC-1 (Zero Idle Cost):** Exits cleanly with `0` API calls when zero games are `"In Progress"`.
- [x] **AC-2 (Per-Game Isolation):** Dedicated `GameAgent` per live `game_id` owning `prev_snapshot` and `recent_alerts` (`maxlen=3`).
- [x] **AC-3 (Parallel Execution):** Concurrent evaluation via `AsyncAnthropic`, `asyncio.gather`, and `asyncio.Semaphore(8)`.
- [x] **AC-4 (Fault Isolation):** Per-game exceptions caught via `return_exceptions=True` without crashing sibling games.
- [x] **AC-5 (Final Transition Coverage):** Evaluates the `"In Progress"` -> `"Final"` transition once before retiring the game.
- [x] **AC-6 (PAT / Duplicate Alert Suppression):** Suppresses `+1` PAT echoes and duplicate alerts via both Python pre-filtering and `recent_alerts` context.
- [x] **AC-7 (Haiku-Only Model Policy):** All Messages API requests use `claude-haiku-4-5`.
- [x] **AC-8 (Python Regex & State Pre-Filter):** Routine midfield plays, huddles, punts, and `+1` PAT kicks update `prev_snapshot` locally and skip calling Claude (`0` tokens).
- [x] **AC-9 (Turn-1 Short-Circuit):** Whenever Turn 1 `classify_game_event` returns `urgency != "HIGH"` or `event_type == "ROUTINE_UPDATE"`, Python breaks out of the loop immediately without making a Turn 2 API call.

---

## 4. Architecture Decision Log (ADL)

| ID | Version | Status | Decision | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| **ADR-001** | `v1.0` | Implemented | Poll ESPN deterministically in Python; give Claude only classification & alert tools | Saves tokens and avoids nondeterministic LLM polling loops when scoreboard data hasn't changed. |
| **ADR-002** | `v1.1` | Implemented | Exhaustive `if / elif / else` guard on `response.stop_reason` | Prevents infinite loops and malformed consecutive `assistant` turns on `max_tokens` or `refusal`. |
| **ADR-003** | `v1.1` | Implemented | Remove non-Sunday simulated game fallback; filter strictly to `is_live` + `just_finished` | Avoids unnecessary token spend when idle and ignores `"Scheduled"` or already-`"Final"` games while preserving `"Final"` transition alerts. |
| **ADR-004** | `v2.0` | Implemented | Refactor sequential loop to `AsyncAnthropic` + per-game `GameAgent` registry with `asyncio.gather(..., return_exceptions=True)` | Eliminates 8-game sequential latency bottleneck (`~30s` -> `~4s`) and isolates per-game context and runtime failures. |
| **ADR-005** | `v2.0` | Implemented | Add bounded `recent_alerts` (`deque(maxlen=3)`) per `GameAgent` + explicit PAT/duplicate suppression rules | Fixes the live "Extra-Point Echo" bug discovered in `MIN @ NE` (`message.log`) without growing `messages[]` history across polls. |
| **ADR-006** | `v2.1` | Implemented | Switch model exclusively from `claude-sonnet-4-6` to `claude-haiku-4-5` | Reduces per-token input/output cost by ~3x while maintaining fast structured tool classification and short alert generation. |
| **ADR-007** | `v2.1` | Implemented | Add deterministic Python regex + state-diff pre-filter (`_check_material_change`) prior to invoking Claude | Eliminates ~85% of LLM calls caused by routine clock ticks, midfield runs, punts, and 1-point PAT kicks while advancing `prev_snapshot` cleanly. |
| **ADR-008** | `v2.2` | Implemented | Short-circuit the agentic loop in Python after Turn 1 (`classify_game_event`) when `urgency != "HIGH"` or `event_type == "ROUTINE_UPDATE"` | Eliminates wasted Turn 2 API calls on `LOW`/`MEDIUM` events (e.g., early FGs or garbage-time scores) and enforces a hard code guardrail preventing non-`HIGH` alerts. |
