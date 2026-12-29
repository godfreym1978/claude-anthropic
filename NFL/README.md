# NFL Event-Driven Newsroom & Telemetry Agent (`v4.1`)

A spec-driven, single-command multi-agent sports newsroom built for **Claude Certified Architect – Foundations (CCA-F)** mastery. See [SPEC.md](./SPEC.md) for full contracts, acceptance criteria (`AC-1`..`AC-19`), and the Architecture Decision Log (`ADR-001`..`ADR-018`).

## Modular Architecture (`NFL/`)

* **Primary Coordinator (`nfl_sunday_agent.py`):**
  * Single process/terminal entry point controlling per-game `GameAgent` alerts (`claude-haiku-4-5`), `QuarterSummaryAgent` sub-agents (`claude-haiku-4-5`), and 30-second delayed post-`FINAL` `SportscasterAgent` sub-agents (`claude-sonnet-4-6`).
* **Modular Sub-Agents:**
  * `quarter_summary_agent.py` (`claude-haiku-4-5`) — `END_Q1`, `HALFTIME`, `END_Q3`, and `FINAL` **tabular ASCII box-score cards** (Quarter Linescore + Team Leaders tables, ~99.9% payload trim, `is_error: True` recovery, and structured `QUARTER_SUMMARY` streaming to Kafka).
  * `sportscaster_agent.py` (`claude-sonnet-4-6`) — Scheduled as a non-blocking background task **30 seconds after `FINAL`** (real-time `messages.create` per `ADR-016`); reads the game's 24-hour chronological Kafka timeline + settled ESPN boxscore to write **3 pure prose paragraphs** and deterministically appends **Markdown Quarter Linescore, Team Leaders, and Quarter-Progression Footnote Tables** (`ADR-017`, `0` extra output tokens) in `NFL/bulletins/*.md`.
* **Homelab Infrastructure Modules:**
  * `vault_config.py` — Zero-dependency HashiCorp Vault KV v2 loader (`ANTHROPIC_API_KEY`).
  * `redis_state.py` — Async Redis state store (`24h` snapshots, bounded 3-alert `LTRIM`, milestone `SET`s, and `600s` auto-expiring Halftime snooze TTL).
  * `kafka_events.py` — 3-node Apache Kafka `4.0.0` (KRaft) event stream (`nfl.game.events`, 3 partitions, `3x` replication, `24h` retention, keyed by `game_id`).

---

## `v4.1` Coordinator & Sub-Agent Flowchart

```mermaid
flowchart TD
    Start(["python3 -u NFL/nfl_sunday_agent.py"]) --> Vault["vault_config.py: Load ANTHROPIC_API_KEY from Vault KV v2"]
    Vault --> Poll["Poll ESPN /scoreboard every 30s"]
    Poll <--> Redis[("Redis: snapshot, alerts(3), milestones, snooze(EX 600s)")]

    Poll --> Snooze{"Halftime snooze TTL > 0?"}
    Snooze -- "Yes (Q2 Halftime)" --> SkipSnooze["Skip game (0 tokens; sleep poller if all snoozed)"]
    Snooze -- "No" --> FanOut["Concurrent per-game checks"]

    subgraph Alerts ["Live Play Alerter — GameAgent (claude-haiku-4-5)"]
        FanOut --> PreFilter{"_check_material_change()"}
        PreFilter -- "Material Play" --> Haiku["Haiku 4.5: classify -> 🚨 Alert"]
    end

    Haiku -- "PLAY_HIGHLIGHT (key=game_id)" --> Kafka[["3-Node Kafka 4.0.0: nfl.game.events (24h retention)"]]

    subgraph SubAgents ["Quarantined Milestone & Post-Game Sub-Agents"]
        FanOut --> Milestone{"END_Q1 / HALFTIME / END_Q3 / FINAL?"}
        Milestone -- "Yes" --> QCard["QuarterSummaryAgent (Haiku 4.5) -> 📊 ASCII Linescore & Leaders Tables"]
        QCard -- "QUARTER_MILESTONE + QUARTER_SUMMARY" --> Kafka
        Milestone -- "If FINAL (asyncio.create_task)" --> Wait30["Non-blocking 30s settle delay"]
        Kafka --> Bulletin["SportscasterAgent (claude-sonnet-4-6) -> 📰 3-Paragraph Prose + Tabular Footnote"]
        Wait30 --> Bulletin --> Markdown["Save NFL/bulletins/YYYY-MM-DD_AWAY_at_HOME.md"]
    end
```

---

## Verification & Run Commands

```bash
# 1. Verify Homelab Vault, Redis TTLs, and 3-Node Kafka 4.0.0 Cluster (24h retention)
python3 NFL/vault_config.py
python3 -u NFL/redis_state.py --test
python3 -u NFL/kafka_events.py --test

# 2. Run the Complete Live Coordinator & Automated Newsroom (Single Terminal!)
python3 -u NFL/nfl_sunday_agent.py
```
