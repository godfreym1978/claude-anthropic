# NFL Sunday Telemetry Agent (`nfl_sunday_agent.py`)

A spec-driven reference agent (`v2.2`) for **Claude Certified Architect – Foundations (CCA-F)** preparation. See [SPEC.md](./SPEC.md) for full architecture requirements, acceptance criteria (`AC-1`..`AC-9`), and the Architecture Decision Log (`ADR-001`..`ADR-008`).

---

## `v2.2` Process Flowchart

The architecture separates **deterministic ESPN polling**, **concurrent per-game fan-out**, and a **0-token Python regex + scoreboard pre-filter** from **isolated `claude-haiku-4-5` agentic loops**.

```mermaid
flowchart TD
    Start(["Run python -u NFL/nfl_sunday_agent.py"]) --> Fetch1["run_monitor(): asyncio.to_thread(fetch_nfl_games)"]
    Fetch1 --> CheckLive{"Any games currently 'In Progress'?"}

    CheckLive -- "No" --> ExitIdle(["Print status & exit (0 LLM calls)"])
    CheckLive -- "Yes" --> Spawn["Spawn dedicated GameAgent(game_id) for any newly live game"]

    subgraph Orchestrator ["1. Async Fan-Out Orchestrator (run_monitor)"]
        Spawn --> FanOut["asyncio.gather(*tasks, return_exceptions=True) bounded by Semaphore(8)"]
    end

    subgraph GameAgentBox ["2. Isolated Per-Game Agent — GameAgent.process_snapshot()"]
        FanOut --> Filter{"(is_live OR just_finished) AND snapshot != prev_snapshot?"}
        Filter -- "No (Unchanged / commercial break)" --> Skip["Return immediately (0 tokens)"]
        Filter -- "Yes (Snapshot changed)" --> PreFilter{"_check_material_change(): Regex + Score/Zone/Clock Gate"}

        PreFilter -- "Routine play or +1 PAT kick" --> SaveQuiet["Log [PRE-FILTER] Skipped (0 tokens) & update self.prev_snapshot"]
        PreFilter -- "Material signal (score +2.., red zone entry, Q4 <=2:00, Final, or regex match)" --> SeedMsg["Build fresh messages[] with recent_alerts(maxlen=3) + prev + curr | Force Turn 1 classify_game_event"]

        SeedMsg --> ClaudeCall["await client.messages.create(model='claude-haiku-4-5', tool_choice=next_tool_choice)"]
        ClaudeCall --> RelaxChoice["Reset next_tool_choice to auto & append assistant response.content"]
        RelaxChoice --> CheckStop{"Check response.stop_reason"}

        CheckStop -- "tool_use" --> ExecTools["Run _execute_tool() locally & build tool_result with tool_use_id = block.id"]
        ExecTools --> WhichTool{"Which tool ran?"}
        WhichTool -- "Turn 1: classify_game_event" --> UrgencyGate{"urgency == HIGH and not ROUTINE_UPDATE?"}
        UrgencyGate -- "No (LOW / MEDIUM)" --> ShortCircuit["Log [SHORT-CIRCUIT] & break after Turn 1 (Skip Turn 2)"] --> SavePrev
        UrgencyGate -- "Yes (HIGH)" --> AppendResult["Append single user message with tool_results"]
        WhichTool -- "Turn 2: dispatch_alert" --> RecordAlert["Print 🚨 Alert & push to self.recent_alerts(maxlen=3)"] --> AppendResult
        AppendResult --> ClaudeCall

        CheckStop -- "end_turn" --> SavePrev["Update self.prev_snapshot = snapshot"]
        CheckStop -- "Other (max_tokens, refusal, etc.)" --> WarnBreak["Log warning & break"] --> SavePrev
    end

    Skip --> Collect["Inspect gather() results: log per-game exceptions without crashing siblings"]
    SaveQuiet --> Collect
    SavePrev --> Collect

    Collect --> AnyStillLive{"Any games still 'In Progress'?"}
    AnyStillLive -- "No" --> ExitDone(["All live games concluded — Exit"])
    AnyStillLive -- "Yes" --> Sleep["await asyncio.sleep(30) & fetch_nfl_games()"] --> Spawn
```

---

## How `messages` Evolves Inside One `GameAgent._evaluate_update()` Call

Routine plays never reach this table (`0` tokens via `_check_material_change()`). Only material game events enter the **`claude-haiku-4-5`** loop:

| Step | Role | Content Added to `messages` | `tool_choice` Sent | Claude's `stop_reason` |
| :--- | :--- | :--- | :--- | :--- |
| **Init** | `user` | `"Recent alerts already dispatched: [...]\nPrevious state: {...}\nCurrent state: {...}"` | `{"type": "tool", "name": "classify_game_event"}` | — |
| **Turn 1** | `assistant` | `[ToolUseBlock(id="toolu_01", name="classify_game_event", input={...})]` | *(forced above)* | `"tool_use"` |
| **Short-Circuit** *(Low/Medium)* | *(Python)* | *(`urgency != "HIGH"` or `ROUTINE_UPDATE` -> Python `break`s immediately; Turn 2 skipped!)* | — | — |
| **Local** *(High Urgency)* | `user` | `[{"type": "tool_result", "tool_use_id": "toolu_01", "content": "{\"status\": \"classified\"...}"}]` | `{"type": "auto"}` | — |
| **Turn 2** *(High Urgency)* | `assistant` | `[ToolUseBlock(id="toolu_02", name="dispatch_alert", input={...})]` | `{"type": "auto"}` | `"tool_use"` |
| **Local** | `user` | `[{"type": "tool_result", "tool_use_id": "toolu_02", "content": "{\"status\": \"sent\"...}"}]` *(+ saved to `self.recent_alerts`)* | `{"type": "auto"}` | — |
| **Turn 3** | `assistant` | `[TextBlock(text="Alert dispatched.")]` | `{"type": "auto"}` | `"end_turn"` *(Loop breaks)* |

---

## CCA-F Concepts Demonstrated

* **Deterministic Pre-Filtering (`ADR-001`, `ADR-007`):** Combines Python scoreboard diffs and regex (`PAT_PLAY_RE`, `HIGH_IMPACT_PLAY_RE`) to drop ~85% of routine plays and `+1` PAT kicks at `0` tokens before invoking the LLM.
* **Cost-Appropriate Model Sizing (`ADR-006`):** Uses `claude-haiku-4-5` exclusively for fast, structured event classification and short alert summaries (~3x lower per-token cost than Sonnet).
* **Parallel Per-Game Agents & Fault Isolation (`ADR-004`):** Dedicated `GameAgent` per live `game_id` running concurrently under `AsyncAnthropic`, `asyncio.Semaphore(8)`, and `asyncio.gather(..., return_exceptions=True)`.
* **Bounded Structured Memory (`ADR-005`):** `recent_alerts = deque(maxlen=3)` prevents duplicate alerts at constant token cost without unbounded `messages[]` growth.
* **Post-Turn-1 Short-Circuit Guardrail (`ADR-008`):** Inspects `classify_game_event` output in Python and breaks out of the loop immediately when `urgency != "HIGH"` or `event_type == "ROUTINE_UPDATE"`, saving Turn 2 tokens and enforcing a hard code guardrail against low-urgency alerts.
* **Forced Prerequisite Tool & Defensive Loop Guard (`ADR-002`):** Turn 1 forces `classify_game_event`, Turn 2+ relaxes to `"auto"`, and all `stop_reason` branches terminate safely.
