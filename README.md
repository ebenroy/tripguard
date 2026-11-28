# TripGuard: "Will this truck survive its trip?"
**Configure 2026 · Vehicle Health & Predictive Maintenance · Team OwlCoders · built on [Condense](https://www.condense.io)**

TripGuard streams live truck health, GPS and trip plans through a Condense pipeline. For every truck on the road it answers three questions:
1. **Will it finish this trip?** It gives a live probability, the most likely failure point (km and place), and the failure chain.
2. **What should the dispatcher do now?** It compares Continue, Derate, Divert to a workshop, Swap the truck, or Hold, ranked by expected ₹ cost.
3. **How much earlier than the truck's own fault code (DTC) did we warn?** A live "Beat-the-DTC" scoreboard tracks this.

> 🚧 Work in progress during the 48-hour build window, 28–29 Nov 2026. Layer status is tracked below.

## Pipeline on Condense
```
tg-simulator ─▶ vehicle_health ─▶ tg-signal-guard ─▶ health_clean ─┬▶ tg-dtc-baseline ─▶ alerts ─┐
   │  ▲            fleet_telemetry, reference ───────────────┐      └▶ tg-wear-estimator ─▶ component_state
   │  └──────────── commands (Adaptive Telemetry) ◀──────────┴──── tg-trip-engine ◀───────┘
   │                                                                     │ decisions
   └─ POST /inject (judge fault console)                       tg-dispatcher ─▶ dashboard_feed ─▶ Kafka→NATS ─▶ NATS→MongoDB ─▶ dashboard
```
That's 8 blocks, within the workspace limit of 10, and 9 topics, within the cap of 10. The topic and block tables are in [docs/DEPLOY.md](docs/DEPLOY.md).

## Status
| Layer | What | State |
|---|---|---|
| L0 | Simulator and Signal Guard, data flowing through Condense | ✅ code written and tested offline · ⏳ deploy |
| L1 | DTC baseline, wear estimator, Beat-the-DTC evaluation | ✅ code + offline-tested (3 runs: warnings 230–290 sim-min / ~250–290 km before the DTC, 0 false alarms) · ⏳ deploy |
| L2 | Trip-aware Monte Carlo survival, failure point, Adaptive Telemetry | ✅ code + offline-tested (5 runs: TG01 flagged ~km 360 with failure predicted at Khambatki Ghat km 763 vs actual 762–764, ~370–400 km before the DTC; 0 false alarms) · ⏳ deploy |
| L3 | ₹ decision (Continue / Derate / Divert / Swap) with cascade repair costs, dispatcher (work orders, dashboard feed) | ✅ code + offline-tested (TG01 → divert to Hubballi km 410, ₹4.6k vs ₹85k–1.5L continuing; fleet ~₹2.2L saved in one run) · ⏳ deploy |
| L4 | Closed loop: dispatcher sends DIVERT/SWAP commands, trucks stop at the workshop, get repaired and continue; work-order lifecycle; breakdowns-avoided KPI | ✅ code + offline-tested (same scenario: actions OFF = 3 breakdowns; actions ON = 0 breakdowns, 3 avoided, 0 false alarms) · ⏳ deploy · ⏳ live dashboard |

## Repository layout
| Path | Contents |
|---|---|
| `apps/tg-simulator/` | JavaScript. Custom input connector, extended from the Condense Library **Data Simulator**. |
| `apps/tg-signal-guard/` | Python transform. Data quality and sensor-fault vs component-fault checks. |
| `apps/tg-dtc-baseline/` | Python transform. The "today's system" fault-code and threshold rule. |
| `apps/tg-wear-estimator/` | Python transform. Effort-normalised wear rate per part, with uncertainty. |
| `apps/tg-trip-engine/` | Python transform. Route-ahead Monte Carlo digital twin: P(survive), failure point, chain, Beat-the-DTC scoreboard, Adaptive Telemetry commands. |
| `apps/tg-dispatcher/` | Python transform. Work orders, watchlist and critical alerts, and the single dashboard feed (replaces Split). |
| `tools/evaluate.py` | Beat-the-DTC scoring from a captured stream. |
| `tools/replay_dashboard.py` | Builds `docs/replay.html`, a playback of a captured run. |
| `shared/tg_kafka.py` | Shared Kafka helper, copied into each Python app by `tools/sync_shared.py`. |
| `docs/DEPLOY.md` | Limits, topics, blocks and step-by-step deployment. |

## Data
All data is synthetic. The simulator keeps the **official `vehicle_health` / `fleet_telemetry` schema** of the organizers' `condense-data-simulator` and adds:
- real Indian highway corridors, with synthetic grade and temperature profiles
- road stress
- chain-reaction couplings: coolant level → cooling → engine temperature → oil temperature → oil pressure
- sensor faults
- a fault-injection API

Ground-truth failures are included under `_sim` **for evaluation only**. The prediction pipeline never reads them.

## Declarations
- **Starter template:** the simulator is built on the Condense Library "Data Simulator" connector and the organizers' public `condense-io/condense-data-simulator` (formulas extended; schema kept).
- **AI tools:** Claude (Anthropic), through Claude Code, was used for research, architecture, code drafts and documentation. The team reviewed, ran, tested and tuned all of it, including offline pipeline tests and tuned fault timings.
- **Libraries:** kafkajs (MIT), dotenv (BSD-2), confluent-kafka-python (Apache-2.0).
- **License:** MIT (see `LICENSE`).
