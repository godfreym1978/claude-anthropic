# NFL Sunday Telemetry Agent (`v3.0`)

A spec-driven, modular multi-agent system for **Claude Certified Architect – Foundations (CCA-F)** preparation. See [SPEC.md](./SPEC.md) for full architecture requirements, acceptance criteria (`AC-1`..`AC-13`), and the Architecture Decision Log (`ADR-001`..`ADR-011`).

## Modules

* **`nfl_sunday_agent.py`:** Async fan-out orchestrator + real-time per-game play alerter (`GameAgent` on `claude-haiku-4-5`) with 0-token regex pre-filtering and Turn-1 short-circuiting.
* **`vault_config.py`:** Zero-dependency HashiCorp Vault KV v2 secret loader (`--setup` bootstrap + runtime `fetch_anthropic_api_key()`).
* **`quarter_summary_agent.py`:** Isolated `claude-haiku-4-5` sub-agent (`QuarterSummaryAgent`) triggered at `END_Q1`, `HALFTIME`, `END_Q3`, and `FINAL` using an on-demand `get_game_boxscore` lookup tool (~200 KB trimmed to ~300 tokens) and `is_error: True` graceful recovery.

---

## `v3.0` Multi-Agent Process Flowchart

```mermaid
flowchart TD
    Start(["Run python -u NFL/nfl_sunday_agent.py"]) --> Vault["vault_config.py: Fetch ANTHROPIC_API_KEY from Vault KV v2 into memory"]
    Vault --> Fetch1["run_monitor(): asyncio.to_thread(fetch_nfl_games)"]
    Fetch1 --> CheckLive{"Any active games (In Progress / Break / Halftime)?"}

    CheckLive -- "No" --> ExitIdle(["Print status & exit (0 LLM calls)"])
    CheckLive -- "Yes" --> Spawn["Ensure GameAgent(game_id) exists & fan out via asyncio.gather + Semaphore(8)"]

    subgraph PathA ["Path A: Real-Time Play Alerter — GameAgent (claude-haiku-4-5)"]
        Spawn --> PreFilter{"_check_material_change(): Regex + Score/Zone/Clock Gate"}
        PreFilter -- "Routine play or +1 PAT" --> SaveQuiet["Skip Claude (0 tokens)"]
        PreFilter -- "Material play" --> HaikuT1["Turn 1: Forced classify_game_event"]
        HaikuT1 --> UrgencyGate{"urgency == HIGH and not ROUTINE_UPDATE?"}
        UrgencyGate -- "No (LOW / MEDIUM)" --> ShortCircuit["Short-circuit break (Skip Turn 2)"]
        UrgencyGate -- "Yes (HIGH)" --> HaikuT2["Turn 2: dispatch_alert (🚨 Push Alert + save to recent_alerts)"]
    end

    subgraph PathB ["Path B: Quarantined Sub-Agent — QuarterSummaryAgent (claude-haiku-4-5)"]
        Spawn --> MilestoneGate{"detect_new_milestone(): END_Q1, HALFTIME, END_Q3, or FINAL?"}
        MilestoneGate -- "No / Already Completed" --> NoSub["No sub-agent call"]
        MilestoneGate -- "Yes (At-Most-Once)" --> SubT1["Turn 1: Forced get_game_boxscore(game_id)"]
        SubT1 --> BoxFetch{"Fetch ESPN /summary?event=game_id"}
        BoxFetch -- "Success" --> Trim["Trim ~200 KB JSON -> ~300 tokens (QB, Lead Rusher, Lead Receiver)"]
        BoxFetch -- "Timeout / Missing" --> ErrBlock["Return tool_result with is_error=True"]
        Trim --> SubT2["Turn 2: dispatch_quarter_summary (📊 Quarter / Final Summary Card)"]
        ErrBlock --> SubT2
    end

    SaveQuiet --> UpdatePrev["Update self.prev_snapshot = snapshot"]
    ShortCircuit --> UpdatePrev
    HaikuT2 --> UpdatePrev
    NoSub --> UpdatePrev
    SubT2 --> UpdatePrev

    UpdatePrev --> AnyStillLive{"Any games still active?"}
    AnyStillLive -- "No" --> ExitDone(["All tracked games concluded — Exit"])
    AnyStillLive -- "Yes" --> Sleep["await asyncio.sleep(30) & fetch_nfl_games()"] --> Spawn
```

---

## Quick Verification Commands

```bash
# 1. One-time Vault KV v2 setup & read-back verification
python3 NFL/vault_config.py --setup

# 2. Test QuarterSummaryAgent sub-agent standalone against a real ESPN NFL game
python3 -u NFL/quarter_summary_agent.py --test-latest

# 3. Test CCA-F is_error=True graceful fallback when box-score API fails
python3 -u NFL/quarter_summary_agent.py --test-error

# 4. Run full live multi-game monitor
python3 -u NFL/nfl_sunday_agent.py
```
