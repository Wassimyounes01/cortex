<!-- CORTEX — white-label. No personal/company identifiers in this file by design. -->

<h1 align="center">🧠 CORTEX</h1>

Check whether a scheduled job actually produced the output you expected. Each job can have its own success rule, so an empty run is easier to spot even when the program exits normally.

## Did the scheduled job actually produce anything?

The `recursive-learn` example should append one entry to a local history file. Starting with zero entries, a successful run leaves one. If the program exits cleanly but the count stays at zero, that check fails.

- **Watch a nightly report** — Adapt the history check to require a new report entry each night. An unchanged file gives you a concrete reason to investigate.
- **Preview a scheduled run** — Inspect the planned commands and their starting counts before launching work. This lets you catch a missing or unexpected module early.

> [!TIP]
> Run `node scripts/cortex.cjs run --dry` to list the two bundled jobs and inspect their starting records without launching either one.

The bundled jobs write illustrative records. Choose a meaningful check for each real job, since a growing file alone cannot tell you whether a result is useful.

## Tell a fresh training result from an old success

An automation dashboard may display the last successful training count long after the job stopped producing updates. A quick chat summary of that count can miss how old it is.

**Worked example** — Try the bundled `self-play` verification rule on a practice record showing 30 completed episodes with a timestamp two hours old. The freshness check should reject it. Try a current record showing zero episodes and expect another failure. A current record with a positive count satisfies those two conditions.

**What you gain** — A maintainer can distinguish outdated evidence from an empty result. Check both fields when diagnosing a missed run. A recent positive count alone cannot prove that this particular invocation added work.

**When to keep it simple** — For a one-off task, open the output directly. Define a stricter check if every scheduled run must increase the count.

[Compare related tools](../../../genesis-suite/blob/codex/initial-release/TOOLS.md) · [Test against your current workflow](../../../genesis-suite/blob/codex/initial-release/WORKFLOWS.md)

<details>
<summary><strong>Technical overview</strong></summary>

<p align="center">
  <b>A self-supervising learning layer that preflights any pipeline, then re-optimizes it — and keeps learning.</b><br>
  <sub>Drop it into an existing repo. It maps what you run, finds where it leaks, and improves it on a schedule — with health-gates so it never "succeeds" while doing nothing.</sub>
</p>

</details>

<p align="center">
  <code>preflight</code> · <code>supervised RL</code> · <code>recursive learning</code> · <code>pid-safe orchestration</code> · <code>$0 to run</code>
</p>

---

## Why CORTEX exists

Most automation stacks rot silently. A nightly job exits `0`, a dashboard stays green, and yet
nothing is actually learning or improving — a stale lock, an empty reward signal, a drifted config.
Nobody notices for days because *"exited cleanly"* was mistaken for *"did the work."*

CORTEX is the missing **supervisor**: a layer that runs your learning/optimization work as
**health-gated steps**, verifies each one produced *real* output, and refuses to report success on a
no-op. It ships with a **preflight** that inspects a pipeline it's never seen before and tells you —
before it touches anything — what it found, what's underperforming, and what it would improve.

> **One-liner:** *CORTEX is a conductor for your automation's brain. It preflights, optimizes, and
> self-audits — so "green" means "genuinely improving," not "ran without crashing."*

---

## What it does (three layers)

| Layer | Role | Guarantee |
|---|---|---|
| **Preflight** | Scans a target repo/pipeline, detects systems & entry points, ranks optimization opportunities | Read-only. Never mutates. Produces a report you approve before anything runs. |
| **Supervisor** | Runs learning/optimization steps (RL self-play, recursive learning, distillers) as gated children | Verifies real output per step; retries silent no-ops; alarms instead of exiting-0-on-nothing. |
| **Optimizer** | Applies the preflight's approved improvements to *your* existing pipelines | Every mutation is gated, reversible, and logged. Nothing lands without a health check. |

---

## Modules — the bundle

CORTEX is a **host with a module registry**. Each capability is a self-contained, white-labeled module
that exposes a common contract (`preflight()`, `run()`, `verify()`) so the supervisor can schedule it,
health-gate it, and feed its output back — without knowing its internals. You enable the ones your
pipeline needs; the rest stay dormant.

| Module | What it does | Health signal (what "produced output" means) |
|---|---|---|
| **self-play** | Multi-environment reinforcement learning (GRPO-style): propose variants → score → group-advantage → distill | new episodes + reward delta |
| **recursive-learn** | Auto-detect signals → predict → act → score → reinforce → synthesize one learning, each cycle more informed | new cycle appended + surprises logged |
| **flywheel** | Revenue/outcome flywheel: surface opportunities → trajectory → targets → re-optimize | new surfaced items + trajectory delta |
| **distill** | Compresses the cycle's raw learnings into durable, reusable rules | learnings file grew |
| **adoption** | Reads harvested learnings / knowledge-graphs / vectors and **ships them into the live pipeline** — a committed diff, routing/config/prompt change, retuned threshold | an **applied diff** landed (not just a ledger write) |
| **sentience** | The always-on feedback layer that consumes learnings and updates the self-model | belief-updates written |

> **The loop closes on an applied diff, not a ledger write.** CORTEX tracks an **adoption rate** —
> learnings *applied* ÷ learnings *harvested*. A stack that harvests but never applies looks healthy
> (green, growing ledgers) while nothing improves; a low adoption rate is itself an alarm. Each cycle,
> the system should be measurably different — and able to point at what changed.

> Modules are the point. The three layers below are the *frame* that makes any module safe to run;
> the registry is where self-play RL, the flywheels, and recursive learning actually live.

## Architecture

```mermaid
flowchart TD
    subgraph Conductor["⏱️ Scheduler / Conductor (cron, CI, or megacycle)"]
        C[invoke cortex]
    end

    C --> PF["🔎 PREFLIGHT<br/>detect systems · rank opportunities · report"]
    PF -->|approved plan| SUP

    subgraph SUP["🧠 CORTEX SUPERVISOR"]
        direction LR
        L1["step: self-play RL"]
        L2["step: recursive learning"]
        L3["step: distill / reoptimize"]
    end

    L1 --> HG{"health-gate<br/>produced real output?"}
    L2 --> HG
    L3 --> HG
    HG -->|yes| LEDGER[("📒 runs + health ledger")]
    HG -->|silent no-op| RETRY["retry once → else ALARM"]
    RETRY --> LEDGER

    LEDGER --> FB["♻️ feedback: learnings feed the next run<br/>(each cycle strictly more informed)"]
    FB -.-> SUP

    classDef gate fill:#3b1d5e,stroke:#a06bd6,color:#fff;
    class HG,RETRY gate;
```

**The invariant that makes it trustworthy:** every step is wrapped in a **pid-liveness lock** (not a
naive age-only lock). A crashed run leaves a dead-PID corpse; an age-only lock treats that corpse as a
"live run" and blocks all work until it ages out. CORTEX checks whether the holder is *actually alive*
(`process.kill(pid, 0)`), so a dead run never wedges the pipeline. This one detail is the difference
between a supervisor that self-heals and one that silently stalls.

---

## Quickstart

```bash
# 1. Preflight — read-only, tells you what CORTEX sees and would do
node scripts/cortex.js preflight --target /path/to/your/repo

# 2. Run the supervised learning cycle (health-gated, safe writes only)
node scripts/cortex.js run

# 3. Apply approved optimizations to your pipeline (gated + reversible)
node scripts/cortex.js optimize --plan .cortex/preflight-plan.json
```

Everything is **fail-open** and **$0** to run — CORTEX orchestrates whatever model/router you already
use; it does not require a paid API of its own.

---

## Health-gating: the core idea

A step is only "successful" if it produced **verifiable new output**:

```
step "self-play"    → episodes_total increased ?      → ✅ ok
step "recursive"    → new cycle appended to ledger ?  → ✅ ok
step "distill"      → learnings file grew ?            → ✅ ok
                    → exit 0 but NOTHING new           → ⚠️ silent no-op → retry → 🚨 alarm
```

The ledger (`.cortex/health.json`) records `status`, `lastRun`, `producedOutput`, and a human-readable
`detail` per step — so "is my learning loop actually learning?" is a one-line answer, not an
archaeology dig through logs.

---

## Repository layout

```
CORTEX/
├── README.md              ← you are here
├── lib/
│   └── pid-lock.js        ← pid-liveness single-flight lock (the anti-wedge primitive)
├── scripts/
│   └── cortex.js          ← preflight · run · optimize entrypoint
├── docs/
│   ├── architecture.md    ← deep dive: conductor / supervisor / optimizer
│   ├── preflight.md       ← how detection + opportunity-ranking works
│   └── health-gates.md    ← the no-op-detection contract
└── examples/
    └── sample-pipeline/   ← a toy pipeline you can preflight in 30 seconds
```

---

## Design principles

1. **Green must mean improving.** Exiting cleanly is not success; producing verified new learning is.
2. **Never wedge.** Locks check liveness, not just age. A dead run is reclaimed immediately.
3. **Read before write.** Preflight is always non-destructive; every mutation is gated and reversible.
4. **Each cycle strictly more informed.** Outputs feed back so the next run starts from what the last one learned.
5. **Portable & $0.** Bring your own router/models; CORTEX is the orchestration and the discipline, not a paywall.

---

<p align="center"><sub>CORTEX · self-supervising learning layer · MIT</sub></p>
