# Specification: NFL Sunday Telemetry Agent

* **Target Files:** `NFL/nfl_sunday_agent.py`, `NFL/vault_config.py`, `NFL/quarter_summary_agent.py`
* **Current Implemented Version:** `v3.0` (Vault KV v2 Secrets + Modular `QuarterSummaryAgent` Sub-Agent)
* **CCA-F Exam Domains Covered:** Domain 1 (Multi-Agent Orchestration & Context Quarantine), Domain 2 (Context Trimming & Cost-Optimal Model Sizing), Domain 3 (Lookup vs. Action Tool Design & `tool_choice`), Domain 4 (Structured Error Recovery `is_error: True` & Secret Hygiene)

---

## 1. Purpose & Scope

Monitor ESPN's public NFL Scoreboard endpoint during live game windows, load runtime secrets from HashiCorp Vault (`vault_config.py`), pre-filter routine plays locally in Python (`0` tokens), classify live material plays using **`claude-haiku-4-5`** (`GameAgent`), and delegate period transitions (`END_Q1`, `HALFTIME`, `END_Q3`, `FINAL`) to an isolated **`claude-haiku-4-5`** sub-agent (`QuarterSummaryAgent`) equipped with an on-demand ESPN box-score lookup tool.

### Non-Goals (Deferred to Future Iterations)
* Hardcoded simulated game execution when no live NFL games are active.
* Unbounded multi-hour `messages[]` conversation history across polls.
* Redis TTL operational state & 3-node Kafka event streaming / 3-paragraph Sportscaster consumer (planned for `v3.1+` after `v3.0` sub-agent baseline is verified).

---

## 2. Data, Secret & Tool Contracts

### 2.1 HashiCorp Vault Secret Contract (`NFL/vault_config.py` — `ADR-009`)
* **Authentication & Endpoint:** Automatically loads Vault bootstrap variables (`VAULT_ADDR`, `VAULT_TOKEN`) from git-ignored `NFL/.env` (or shell environment), plus optional `VAULT_MOUNT` (default `"secret"`), `VAULT_SECRET_PATH` (default `"nfl-agent"`), `VAULT_SECRET_KEY` (default `"ANTHROPIC_API_KEY"`), `VAULT_CACERT`, and `VAULT_SKIP_VERIFY`.
* **Protocol:**
  * **One-Time Bootstrap (`python NFL/vault_config.py --setup`):** Validates `VAULT_TOKEN` via `/v1/auth/token/lookup-self`, auto-enables the KV v2 mount (`/v1/sys/mounts/{mount}`) if missing on non-dev Vault servers, prompts for `ANTHROPIC_API_KEY` via hidden `getpass`, writes it to `/v1/{mount}/data/{secret_path}`, and verifies read-back.
  * **Runtime Read (`fetch_anthropic_api_key()`):** Queries `GET {VAULT_ADDR}/v1/{VAULT_MOUNT}/data/{VAULT_SECRET_PATH}` with header `X-Vault-Token` and injects the secret into `AsyncAnthropic(api_key=...)` in memory at startup (never writing plaintext keys to disk or logs).

### 2.2 Normalized Game Snapshot Schema (`fetch_nfl_games()`)

| Field | Type | Description |
| :--- | :--- | :--- |
| `game_id` | `str` | Unique ESPN event identifier (e.g., `"401772999"`) |
| `matchup` | `str` | `"AWAY @ HOME"` abbreviation format (e.g., `"MIN @ NE"`) |
| `status` | `str` | ESPN status description (`"Scheduled"`, `"In Progress"`, `"End of Period"`, `"Halftime"`, `"Final"`) |
| `quarter` | `int` | Current period (`0` if pre-game) |
| `clock` | `str` | Display clock (e.g., `"6:09"`) |
| `away_score` / `home_score` | `int` | Current integer team scores |
| `is_red_zone` | `bool` | Whether offense is inside opponent's 20-yard line |
| `down_distance` | `str` | Short situational string (e.g., `"1st & 10 at NE 15"`) |
| `last_play` | `str` | Text description of most recent play |

### 2.3 Real-Time `GameAgent` Contracts (`claude-haiku-4-5`)
* Retains all `v2.2` invariants: deterministic Python regex + score-diff pre-filter (`_check_material_change`), forced Turn 1 `classify_game_event`, post-Turn-1 short-circuit when `urgency != "HIGH"` or `ROUTINE_UPDATE`, bounded `recent_alerts` (`deque(maxlen=3)`), and exhaustive `stop_reason` guard.

### 2.4 `QuarterSummaryAgent` Sub-Agent Contracts (`NFL/quarter_summary_agent.py` — `ADR-010`, `ADR-011`)
* **Model Policy:** Uses **`claude-haiku-4-5`** in an isolated `messages[]` context completely separate from `GameAgent` (because Python trims and normalizes the box-score leaders first, Haiku 4.5 handles the structured stat card + 2-sentence storyline at ~1/3rd the cost of Sonnet, reserving Sonnet for long-form post-game synthesis in `v3.1+`).
* **Milestone Detection (At-Most-Once per Game via `completed_milestones: set[str]`):**
  * `END_Q1`: `(quarter == 1 and status == "End of Period")` or `(prev.quarter == 1 and curr.quarter >= 2)`
  * `HALFTIME`: `status == "Halftime"` or `(prev.quarter == 2 and curr.quarter >= 3)`
  * `END_Q3`: `(quarter == 3 and status == "End of Period")` or `(prev.quarter == 3 and curr.quarter >= 4)`
  * `FINAL`: `curr.status.startswith("Final")` (at `"Final"`, **both** `GameAgent` upset evaluation and `QuarterSummaryAgent` box-score summary run concurrently).
* **Sub-Agent Tools:**
  1. `get_game_boxscore(game_id)` *(Lookup / Retrieval Tool — Forced on Turn 1)*:
     * Queries `https://site.api.espn.com/apis/site/v2/sports/football/nfl/summary?event={game_id}`.
     * **Payload Trimming:** Parses ~200 KB raw ESPN JSON down to a ~300-token structured summary containing Away & Home Passing (QB `C/ATT, YDS, TD, INT`), Lead Rusher (`CAR, YDS, TD`), and Lead Receiver (`REC, YDS, TD`).
         * **Structured Error Recovery:** On HTTP timeout or missing box-score payload, returns a `tool_result` with `"is_error": True` instructing Haiku to report the milestone score without fabricating player stats.
  2. `dispatch_quarter_summary(...)` *(Synthesis / Output Tool — Turn 2)*:
     * Emits a structured `📊` quarter/halftime/final card containing `milestone`, `score_line`, `away_leaders`, `home_leaders`, and a 2-sentence `storyline`.

---

## 3. `v3.0` Multi-Agent Flow Diagram

```mermaid
flowchart TD
    Start(["Start Monitor"]) --> Vault["vault_config.py: Fetch ANTHROPIC_API_KEY from Homelab Vault KV v2"]
    Vault --> Poll["run_monitor(): Poll ESPN Scoreboard every 30s"]
    Poll --> CheckActive{"Any games In Progress or tracked?"}
    CheckActive -- "No" --> Exit(["Clean Exit"])
    CheckActive -- "Yes" --> FanOut["Concurrent asyncio.gather across tracked games"]

    subgraph LivePath ["Path A: Real-Time Play Alerter — GameAgent (claude-haiku-4-5)"]
        FanOut --> PreFilter{"_check_material_change(): Regex + Score/Zone Gate"}
        PreFilter -- "Routine / +1 PAT" --> Skip0["Skip (0 tokens)"]
        PreFilter -- "Material Play" --> HaikuT1["Turn 1: classify_game_event"]
        HaikuT1 --> ShortCircuit{"urgency == HIGH?"}
        ShortCircuit -- "No" --> BreakT1["Short-circuit break"]
        ShortCircuit -- "Yes" --> HaikuT2["Turn 2: dispatch_alert (🚨 Push Alert)"]
    end

    subgraph SummaryPath ["Path B: Isolated Milestone Sub-Agent — QuarterSummaryAgent (claude-haiku-4-5)"]
        FanOut --> MilestoneGate{"New END_Q1, HALFTIME, END_Q3, or FINAL?"}
        MilestoneGate -- "No" --> NoMilestone["No action"]
        MilestoneGate -- "Yes (At-Most-Once)" --> SubT1["Turn 1: get_game_boxscore(game_id) -> Trim 200KB ESPN JSON to ~300 tokens (or is_error=True)"]
        SubT1 --> SubT2["Turn 2: dispatch_quarter_summary (📊 Score + QB/Rush/Rec Card)"]
    end
```

### 3.1 Acceptance Criteria
- [x] **AC-1..AC-9 (`v1.0`–`v2.2` Baseline):** Zero idle cost, per-game isolation, async fan-out, fault isolation, final transition, PAT deduplication, Haiku live alerts, regex pre-filter, and Turn-1 short-circuit preserved.
- [x] **AC-10 (Vault KV v2 Secret Injection):** `ANTHROPIC_API_KEY` is fetched from HashiCorp Vault KV v2 into memory at startup via `NFL/vault_config.py` with masked diagnostics and zero plaintext `.env` API keys.
- [x] **AC-11 (Milestone Detection & Sub-Agent Isolation):** `END_Q1`, `HALFTIME`, `END_Q3`, and `FINAL` each trigger `QuarterSummaryAgent` (`claude-haiku-4-5`) at most once per game in a separate module (`NFL/quarter_summary_agent.py`), running concurrently alongside `GameAgent` at `FINAL`.
- [x] **AC-12 (Trimmed Box-Score Lookup Tool):** `get_game_boxscore(game_id)` fetches ESPN `/summary?event=<game_id>` and trims player stats to Passing, Lead Rusher, and Lead Receiver (~300 tokens) before returning `tool_result`.
- [x] **AC-13 (`is_error: True` Graceful Degradation):** Box-score fetch failures return `"is_error": True` in `tool_result`, and `QuarterSummaryAgent` outputs a score-only summary without hallucinating player statistics.

---

## 4. Architecture Decision Log (ADL)

| ID | Version | Status | Decision | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| **ADR-001** | `v1.0` | Implemented | Poll ESPN deterministically in Python; give Claude only classification & alert tools | Saves tokens and avoids nondeterministic LLM polling loops when scoreboard data hasn't changed. |
| **ADR-002** | `v1.1` | Implemented | Exhaustive `if / elif / else` guard on `response.stop_reason` | Prevents infinite loops and malformed consecutive `assistant` turns on `max_tokens` or `refusal`. |
| **ADR-003** | `v1.1` | Implemented | Remove non-Sunday simulated game fallback; filter strictly to `is_live` + `just_finished` | Avoids unnecessary token spend when idle and ignores `"Scheduled"` or already-`"Final"` games while preserving `"Final"` transition alerts. |
| **ADR-004** | `v2.0` | Implemented | Refactor sequential loop to `AsyncAnthropic` + per-game `GameAgent` registry with `asyncio.gather(..., return_exceptions=True)` | Eliminates 8-game sequential latency bottleneck (`~30s` -> `~4s`) and isolates per-game context and runtime failures. |
| **ADR-005** | `v2.0` | Implemented | Add bounded `recent_alerts` (`deque(maxlen=3)`) per `GameAgent` + explicit PAT/duplicate suppression rules | Fixes the live "Extra-Point Echo" bug discovered in `MIN @ NE` (`message.log`) without growing `messages[]` history across polls. |
| **ADR-006** | `v2.1` | Implemented | Switch live play-alert model from `claude-sonnet-4-6` to `claude-haiku-4-5` | Reduces per-token input/output cost by ~3x while maintaining fast structured tool classification. |
| **ADR-007** | `v2.1` | Implemented | Add deterministic Python regex + state-diff pre-filter (`_check_material_change`) prior to invoking Claude | Eliminates ~85% of LLM calls caused by routine clock ticks, midfield runs, punts, and 1-point PAT kicks. |
| **ADR-008** | `v2.2` | Implemented | Short-circuit `GameAgent` loop after Turn 1 when `urgency != "HIGH"` or `event_type == "ROUTINE_UPDATE"` | Eliminates wasted Turn 2 API calls on `LOW`/`MEDIUM` events and enforces a hard code guardrail against non-`HIGH` alerts. |
| **ADR-009** | `v3.0` | Implemented | Load `ANTHROPIC_API_KEY` at startup from HashiCorp Vault KV v2 via modular `NFL/vault_config.py` | Eliminates plaintext API keys in `.env` files or shell history while using zero extra third-party dependencies. |
| **ADR-010** | `v3.0` | Implemented | Delegate `END_Q1`, `HALFTIME`, `END_Q3`, and `FINAL` summaries to an isolated `QuarterSummaryAgent` sub-agent on `claude-haiku-4-5` | Quarantines box-score payloads from the fast `GameAgent` loop while keeping milestone cards economical on Haiku (~0.2¢/summary) since Python pre-trims the leader stats. |
| **ADR-011** | `v3.0` | Implemented | Implement `get_game_boxscore(game_id)` lookup tool with Python payload trimming (~200 KB -> ~300 tokens) and `is_error: True` handling | Prevents context bloat from raw ESPN box-score JSON and practices CCA-F Domain 3/4 retrieval-tool error recovery. |
