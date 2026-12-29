# Specification: NFL Event-Driven Newsroom & Telemetry Pipeline

* **Target Modules:** `NFL/nfl_sunday_agent.py` (Coordinator), `NFL/vault_config.py`, `NFL/redis_state.py`, `NFL/kafka_events.py`, `NFL/quarter_summary_agent.py`, `NFL/sportscaster_agent.py`
* **Current Implemented Version:** `v4.1` (Redis Crash-Proof State & Halftime TTL + 3-Node Kafka 24h Stream + Tabular `QuarterSummaryAgent` & 30s Post-Final `SportscasterAgent` Footnotes)
* **Architecture Domains:** Single-Coordinator Sub-Agent Orchestration, Distributed Agent State (Redis TTLs), Chronological Context Compaction (3-Node Apache Kafka 4.0.0), Tiered Model Routing (`claude-haiku-4-5` + `claude-sonnet-4-6`), Zero-Trust Secrets (HashiCorp Vault KV v2)

---

## 1. Purpose & Scope

Evolve the `v3.0` live NFL monitor into a **single-command, crash-proof, event-backed news reporting system** running across homelab HashiCorp Vault, Redis, and a 3-node Apache Kafka `4.0.0` (KRaft) cluster:
1. **Live Play Alerter (`GameAgent` on `claude-haiku-4-5`):** Persists per-game snapshots, last-3 alerts, milestone locks, and a **10-minute Halftime TTL snooze** in Redis; fires instant play alerts; and streams distilled `PLAY_HIGHLIGHT` & `QUARTER_MILESTONE` events onto Kafka (`nfl.game.events`, 24h retention).
2. **Quarter-Break Sub-Agent (`QuarterSummaryAgent` on `claude-haiku-4-5`):** Invoked by the coordinator on `END_Q1`, `HALFTIME`, `END_Q3`, and `FINAL` with ~99.9% trimmed ESPN box-score lookups and `is_error: True` recovery; renders aligned **ASCII Quarter Linescore & Team Leaders tables** to the console and appends structured `QUARTER_SUMMARY` records onto Kafka.
3. **30-Second Post-Final Newsroom Sub-Agent (`SportscasterAgent` on `claude-sonnet-4-6`):** Scheduled automatically by the coordinator as a non-blocking background `asyncio` task **30 seconds after `FINAL`** (using real-time `messages.create` per `ADR-016` so ESPN's final-play box-score totals settle and reports deliver in ~35s). Reads the game's 24-hour chronological Kafka timeline + settled official ESPN boxscore to write **3 pure journalistic prose paragraphs**, then deterministically appends **Markdown Quarter Linescore, Team Leaders, and Quarter-Recap Footnote Tables** (`ADR-017`, `0` extra output tokens) to `NFL/bulletins/<date>_<matchup>.md`.

---

## 2. Infrastructure & Sub-Agent Contracts

### 2.1 Secrets vs. Service Endpoint Configuration (`ADR-009`, `ADR-012`)
* **HashiCorp Vault KV v2 (`secret/data/nfl-agent`):** Stores sensitive credentials (`ANTHROPIC_API_KEY`).
* **Git-Ignored `NFL/.env`:** Stores local homelab service discovery endpoints (`VAULT_ADDR`, `VAULT_TOKEN`, `REDIS_URL`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`), keeping private LAN hosts and IPs out of git history.

### 2.2 Redis Operational State & Halftime TTL Contract (`NFL/redis_state.py` — `ADR-012`, `ADR-013`)

| Redis Key Pattern | Type | TTL | Purpose |
| :--- | :--- | :--- | :--- |
| `nfl:snapshot:{game_id}` | `STRING` (JSON) | `86400s` (24h) | Last evaluated scoreboard snapshot (`prev_snapshot`); survives restarts |
| `nfl:alerts:{game_id}` | `LIST` (JSON) | `86400s` (24h) | Bounded last-3 dispatched alerts (`RPUSH` + `LTRIM -3 -1`) |
| `nfl:milestones:{game_id}` | `SET` (`str`) | `86400s` (24h) | Tracks `END_Q1`, `HALFTIME`, `END_Q3`, `FINAL`, and `BULLETIN_PUBLISHED` |
| `nfl:snooze:{game_id}` | `STRING` | **`600s` (10m)** | Auto-expiring Halftime snooze lock; cleared early if ESPN advances to `quarter >= 3` |

* **Global Halftime Sleep Optimization:** When *all* currently active games have an active `nfl:snooze:{game_id}` TTL `> poll_interval_sec`, `run_monitor()` sleeps until the shortest remaining Redis snooze TTL expires (`<= 600s`).

### 2.3 3-Node Kafka 24h Storyline Stream & 30s Post-Final `SportscasterAgent` (`ADR-014`..`ADR-017`)
* **Topic:** `nfl.game.events` (`3` partitions, `3x` replication across `kubnode1..3:9092`, `retention.ms = 86400000` / 24h, keyed by `game_id` for strict per-game chronological ordering).
* **Events Appended During Live Broadcast:** `PLAY_HIGHLIGHT` (~80 tokens per dispatched high-urgency play), `QUARTER_MILESTONE` (`END_Q1`, `HALFTIME`, `END_Q3`, `FINAL`), and structured `QUARTER_SUMMARY` payloads returned by `QuarterSummaryAgent`.
* **30-Second Post-Final Sub-Agent Trigger & Tabular Footnote Contract:**
  * On `FINAL`, the coordinator schedules `_delayed_postgame_bulletin()` via `asyncio.create_task(...)`, which sleeps **`30 seconds`** non-blockingly so ESPN's `/summary` endpoint finishes tallying final-play yardage/TDs while sibling live games continue polling unhindered.
  * After 30s, `SportscasterAgent` (`claude-sonnet-4-6`, real-time `messages.create` per `ADR-016`) fetches that `game_id`'s ordered Kafka events (`fetch_game_timeline`, strictly skipping if 0 Kafka events exist) + calls `get_game_boxscore(game_id)` -> writes **3 narrative prose paragraphs** and deterministically appends a **Tabular Box-Score & Quarter-Progression Footnote** (`Scoring by Quarter`, `Official Team Leaders`, and `Quarter-by-Quarter Summary Log` from Kafka `QUARTER_SUMMARY` events at `0` extra LLM output tokens) to `NFL/bulletins/*.md`, marking `BULLETIN_PUBLISHED` in Redis.
  * When the final live game of the slate ends, `run_monitor()` awaits any in-flight 30s `pending_bulletin_tasks` before exiting.

### 2.4 Code Readability & Self-Documentation Contract (`ADR-018`)
To ensure every module is immediately understandable to non-Python readers, Solution Architects browsing GitHub, and coding agents / IDE tooling (analogous to how tool `description` fields orient Claude):
1. **Top-of-File Flower-Box Header:** Every Python module must open with a standardized banner listing `Module`, `Role`, `Spec / ADRs`, `Model(s)`, `Integrations`, `Description`, and CLI `Usage`.
2. **Method-Level Plain-English Headers & Docstrings:** Every public/core function and class method must carry a short plain-English header banner (`# --- ... ---`) explaining **what it accomplishes architecturally and why** (avoiding low-level Python syntax narration), paired with a concise 1-line Python docstring for IDE/agent introspection.

---

## 3. `v4.1` Coordinator & Sub-Agent Flow Diagram

```mermaid
flowchart TD
    Start(["python3 -u NFL/nfl_sunday_agent.py (Single Coordinator)"]) --> Vault["vault_config.py: Load ANTHROPIC_API_KEY from Vault KV v2"]
    Vault --> Poll["Poll ESPN /scoreboard every 30s"]
    Poll <--> Redis[("Homelab Redis: snapshot, alerts(3), milestones, snooze(EX 600s)")]

    Poll --> SnoozeGate{"nfl:snooze:game_id active & still Halftime?"}
    SnoozeGate -- "Yes" --> SkipSnooze["Skip game (0 tokens; sleep poller if all games snoozed)"]
    SnoozeGate -- "No" --> FanOut["Per-game coordinator checks (Path A + Path B)"]

    subgraph PathA ["Path A: Live Play Alerter — GameAgent (claude-haiku-4-5)"]
        FanOut --> PreFilter{"_check_material_change()"}
        PreFilter -- "Material Play" --> HaikuAlert["Haiku 4.5: classify -> 🚨 Alert + push Redis"]
    end

    HaikuAlert -- "Append PLAY_HIGHLIGHT (key=game_id)" --> Kafka[["3-Node Apache Kafka 4.0.0: nfl.game.events (24h retention)"]]

    subgraph PathB ["Path B: Quarantined Milestone & Newsroom Sub-Agents"]
        FanOut --> MilestoneGate{"New END_Q1, HALFTIME, END_Q3, or FINAL?"}
        MilestoneGate -- "Yes" --> QSub["QuarterSummaryAgent (Haiku 4.5) -> 📊 ASCII Linescore & Leaders Tables"]
        QSub -- "Append QUARTER_MILESTONE + QUARTER_SUMMARY" --> Kafka
        MilestoneGate -- "If FINAL (asyncio.create_task)" --> Settle["Non-blocking 30s settle delay (ESPN final stats)"]
        Kafka --> Sportscaster["SportscasterAgent (claude-sonnet-4-6): 24h Kafka timeline + Boxscore Tool"]
        Settle --> Sportscaster --> Bulletin["📰 3-Paragraph Prose + Deterministic Tabular Footnote -> NFL/bulletins/"]
    end
```

### 3.1 Acceptance Criteria
- [x] **AC-1..AC-13 (`v1.0`–`v3.0` Baseline):** Preserved intact.
- [x] **AC-14 (Redis Crash-Proof State):** `prev_snapshot`, bounded last-3 `recent_alerts`, and `completed_milestones` (`END_Q1..FINAL`, `BULLETIN_PUBLISHED`) persist in Redis (`24h` TTL).
- [x] **AC-15 (10-Minute Halftime Redis TTL Snooze):** Reaching `HALFTIME` sets `nfl:snooze:{game_id}` (`EX 600`) with early Q3 kickoff wake-up and global poller sleep when all active games are snoozed.
- [x] **AC-16 (3-Node Kafka 24h Storyline Stream):** Live `PLAY_HIGHLIGHT` and `QUARTER_MILESTONE` events stream to `nfl.game.events` (`3` partitions, `3x` replication, `24h` retention, keyed by `game_id`).
- [x] **AC-17 (30s Post-Final `SportscasterAgent` Sub-Agent):** Controlled by the single `nfl_sunday_agent.py` coordinator — waits 30 seconds non-blockingly after `FINAL`, consumes the game's Kafka timeline + settled ESPN boxscore on real-time `claude-sonnet-4-6`, writes a 3-paragraph Markdown report to `NFL/bulletins/`, and exits at `0` tokens if a game has no Kafka stream events.
- [x] **AC-18 (Tabular `QuarterSummaryAgent` & Bulletin Footnote Tables):** `QuarterSummaryAgent` renders aligned ASCII tables (`Quarter Linescore` + `Team Leaders`) and publishes `QUARTER_SUMMARY` records to Kafka; `SportscasterAgent` keeps its 3 paragraphs pure narrative prose and deterministically appends Markdown `Scoring by Quarter`, `Official Team Leaders`, and `Quarter-by-Quarter Summary Log` footnote tables (`0` extra output tokens).
- [x] **AC-19 (Two-Level Self-Documenting Code Standard):** All 6 Python modules include both a standardized top-of-file flower-box header and plain-English method-level header blocks + 1-line docstrings summarizing architectural intent.

---

## 4. Architecture Decision Log (ADL)

| ID | Version | Status | Decision | Rationale |
| :--- | :--- | :--- | :--- | :--- |
| **ADR-001..008** | `v1.0–v2.2` | Implemented | Deterministic ESPN polling, `stop_reason` guard, async `GameAgent` fan-out, 3-alert memory, Haiku sizing, regex pre-filter, Turn-1 short-circuit | Reduced 8-game Sunday token spend by >96% (~5¢ per Sunday slate) with ~3–4s parallel latency. |
| **ADR-009..011** | `v3.0` | Implemented | Vault KV v2 secret loader, isolated `QuarterSummaryAgent` (`Haiku 4.5`), ~99.9% trimmed `get_game_boxscore` lookup tool + `is_error: True` | Eliminated plaintext API keys and quarantined ~650 KB ESPN box-score lookups into ~500-byte tool results. |
| **ADR-012** | `v4.0` | Implemented | Persist per-game `prev_snapshot`, `recent_alerts` (`LTRIM -3 -1`), and `completed_milestones` (`SET`) in homelab Redis (`24h` TTL) via `REDIS_URL` in `NFL/.env` | Makes the monitor crash-proof across mid-game restarts while keeping LAN URLs separated from Vault secrets. |
| **ADR-013** | `v4.0` | Implemented | Enforce a 10-minute Halftime cooldown via native Redis TTL key `nfl:snooze:{game_id}` (`EX 600`) with early Q3 kickoff override | Saves compute/network polls during the 15-minute NFL halftime break without blinding concurrent Sunday games. |
| **ADR-014** | `v4.0` | Implemented | Stream distilled `PLAY_HIGHLIGHT` and `QUARTER_MILESTONE` events keyed by `game_id` into 3-node Apache Kafka `4.0.0` topic `nfl.game.events` (`24h` retention) | Preserves a clean ~1,200-token chronological game storyline across Q1–Q4 without bloating LLM `messages[]` arrays. |
| **ADR-015** | `v4.0` | Implemented | Schedule `SportscasterAgent` (`claude-sonnet-4-6`) as a non-blocking sub-agent task **30 seconds after `FINAL`** inside `nfl_sunday_agent.py` | Eliminates running a second terminal process while giving ESPN's `/summary` endpoint 30s to settle final-play box-score totals before generating the 3-paragraph bulletin. |
| **ADR-016** | `v4.1` | Implemented | Use real-time `messages.create` (rather than the `50%`-off Message Batches API) for `FINAL + 30s` per-game bulletins; reserve Message Batches for multi-game weekly roundups | Message Batches executes 1 turn per batch (incompatible with multi-turn tool calls without pre-fetching) and carries an up-to-24h SLA that complicates process exit and road-fan UX, whereas Kafka + box-score trimming already reduce real-time Sonnet 4.6 cost to ~1.3¢/game (~0.65¢ delta). |
| **ADR-017** | `v4.1` | Implemented | Format `QuarterSummaryAgent` output as aligned ASCII tables, persist `QUARTER_SUMMARY` cards in Kafka, and deterministically append Markdown Linescore, Team Leaders, and Quarter-Recap Footnote Tables to `SportscasterAgent` prose bulletins | Numbers scan best in tables while articles read best in prose; rendering the Markdown footnote tables deterministically in Python guarantees exact stat formatting at `0` extra Sonnet output tokens. |
| **ADR-018** | `v4.1` | Implemented | Enforce a two-level self-documentation standard across all modules: top-of-file flower-box headers + plain-English method-level header banners and 1-line docstrings | Just as tool descriptions guide Claude at runtime, plain-English method headers let non-Python readers and coding agents grasp each function's architectural role without reading implementation syntax line-by-line. |
