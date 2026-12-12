# TripGuard: "Will this truck survive its trip?"
**Configure 2026 · Vehicle Health & Predictive Maintenance · Team OwlCoders · built and running on [Condense](https://www.condense.io)**

Fleet telematics today raises a fault code (DTC) when a reading crosses a fixed threshold, often minutes before the
breakdown and with no idea of the road ahead. TripGuard asks a different question for every truck on the road:

1. **Will it finish *this* trip?** A route-ahead digital twin projects each part's wear onto the hills, heat and
   distance still to come, and gives a live probability, the most likely failure point (km and place) and the failure chain.
2. **What should the dispatcher do now?** Continue, derate, divert to a workshop that stocks the part, or swap the
   cargo to an idle truck, ranked by expected ₹ cost (tow, downtime, late penalty and the cascade repair a breakdown causes).
3. **Act on it.** The decision goes back to the truck as a command: it stops at the workshop, gets repaired and finishes the trip.
   A live **Beat-the-DTC** scoreboard shows how much earlier TripGuard warned than the conventional fault-code rule.

## Try it live
| | |
|---|---|
| **Live dashboard** (served by a Condense block) | https://app.condense.io/6a8f30d1-e48f-497a-aea0-5369ed0704ee |
| **Break a truck yourself** | On the dashboard, use *Try it: break a truck live*: pick a truck, a fault and a severity, then press **Inject fault**. TripGuard only sees the sensor data, as with a real truck. |
| Simulator control API (Condense ingress) | `GET /state`, `POST /inject` at https://app.condense.io/ee07ba5c-bb7b-4f68-8a82-f5d8502046c9 |

Seven trucks run on real Indian corridors (Bengaluru→Pune over the Khambatki Ghat, Hyderabad→Nagpur, Mumbai→Ahmedabad and others),
with scripted slow faults. A new simulated day starts automatically when every truck has finished. All data is synthetic.

## Results
**Same scenario, closed loop on vs off** (offline run of the exact pipeline code, `tools/run_offline.sh` + `tools/evaluate.py`):

| | TripGuard advises only | TripGuard acts (closed loop) |
|---|---|---|
| Breakdowns | 3 | **0** |
| Breakdowns avoided by a planned repair | 0 | **3** |
| False alarms (warned, nothing wrong) | 0 | **0** |

**Beat the DTC, and predict *where*** (advise-only run, so the trucks fail naturally and the prediction can be checked):

| Truck and fault | TripGuard warned | Predicted failure point | Actual failure | Conventional DTC fired | TripGuard's lead over the DTC |
|---|---|---|---|---|---|
| TG01 coolant leak | km 365 | **km 763** Khambatki Ghat climb (range 710–773) | **km 763** | km 748 | **383 km / 6 h earlier** |
| TG03 alternator failing | km 109 | km 470 (420–515) | km 453 | km 375 | **266 km / 4 h earlier** |
| TG04 oil-pump wear | km 185 | km 438 (389–490) | km 448 | km 351 | **166 km / 2.5 h earlier** |
| TG05 stuck coolant-temperature *sensor* (engine fine) | flagged as a sensor fault, no truck alarm | – | – | – | no false alarm |

TG01 is the case today's systems can't see: the leak is harmless on the plains, and the conventional rule fires only
15 km before the truck dies on the ghat. TripGuard knows the climb is coming 383 km earlier.

**Live on Condense** (29 Nov):
- A coolant leak injected into TG06 from the dashboard was flagged, **work order WO-1041** sent the truck to Shahpura Truck Service (km 190),
  it stopped at km 190.8, was repaired (fault cleared) and drove on.
- A severe tyre leak injected into TG01 at km 42: TripGuard gave it a 10 % chance of finishing (failure predicted at km 115) and chose a **SWAP**.
  TG01 pulled over at km 80.1 with no breakdown, idle truck TG07 drove out for the cargo, and the work order went ISSUED → IN_PROGRESS → COMPLETED.
  (An earlier SWAP test had the truck stop 15 km ahead, and it broke down 0.1 km short; the stop is now 2 km ahead, fixed in `tg-transforms` 0.1.9.)
- Live testing found three real bugs, each fixed and re-verified: LZ4-compressed commands crashed the Node simulator's consumer;
  a noisy real trend could briefly read as "healthy" (reduced with hysteresis: offline flickers 2 → 0 in the acting run, 1 left in the advise-only run); SWAP orders didn't name the part to repair; a SWAP truck drove on too far before pulling over.

## Architecture on Condense
![TripGuard architecture](docs/architecture.png)

**7 blocks** (limit 10) and **9 Kafka topics** (limit 10), all in the OwlCoders workspace:

| Block on the pipeline | Condense application | Role |
|---|---|---|
| TripGuard Simulator (Input) | `tg-simulator`, made from the **Library Data Simulator** ("Edit as Application") | 7 trucks, coupled physics, official `vehicle_health`/`fleet_telemetry` schema, fault-injection API on an **HTTPS ingress**, obeys commands |
| Signal Guard | `tg-transforms` (`APP_NAME=tg-signal-guard`) | de-duplicates, flags late data, tells a broken *sensor* from a broken *part* |
| DTC Baseline | `tg-transforms` | "today's system": fault-code and threshold rules held for N samples, the yardstick we beat |
| Wear Estimator | `tg-transforms` | effort-normalised wear rate per part with uncertainty (weighted least squares, hysteresis) |
| Trip Survival Engine | `tg-transforms` | 300-sample route-ahead Monte Carlo twin, ₹ decision, Adaptive Telemetry |
| Dispatcher | `tg-transforms` | work orders and their lifecycle, commands back to the truck, the dashboard feed |
| TripGuard Live Dashboard | `tg-transforms` (`APP_NAME=tg-dashboard`, **HTTPS ingress**) | rebuilds fleet state from Kafka and serves the dashboard and `/api/state` |

One Python image serves six blocks (the app is chosen by the `APP_NAME` ENV), so every fix ships as one Condense version.

| Topic (`owlcoders_` prefix) | From → to |
|---|---|
| `vehicle_health`, `fleet_telemetry` | simulator → Signal Guard, Trip Engine |
| `reference` | simulator → Trip Engine, Wear Estimator, Dashboard (trip plans, workshops, maintenance records) |
| `health_clean` | Signal Guard → DTC Baseline, Wear Estimator |
| `alerts` | Signal Guard, DTC Baseline → Trip Engine, Dispatcher (sensor faults, conventional DTC alerts) |
| `component_state` | Wear Estimator → Trip Engine |
| `decisions` | Trip Engine → Dispatcher |
| `commands` | Trip Engine, Dispatcher → simulator (Adaptive Telemetry, DIVERT/SWAP) |
| `dashboard_feed` | Dispatcher → Dashboard |

### How we used Condense
**Full feature-by-feature map, including what we chose not to use and feedback for the Condense team: [docs/CONDENSE_USAGE.md](docs/CONDENSE_USAGE.md).**

- **Library**: the simulator is the Library *Data Simulator* turned into our own application and extended.
- **Applications and the browser IDE**: two custom applications, built, published and versioned in Condense (`tg-simulator` 0.1.1–0.1.3, `tg-transforms` 0.1.0–0.1.9).
- **Pipelines**: 7 running blocks, versions switched live as we fixed issues, with logs and observability used for debugging.
- **ENV schemas with masked secrets**: Kafka credentials never appear in code; `APP_NAME` and `SIM_URL` configure each block.
- **Expose HTTPS**: two public ingresses (the simulator's control API and the live dashboard).
- **Condense Kafka**: 9 topics in the team prefix, prefix-scoped consumer groups, SASL/SCRAM.
- **Alerts**: status alerts on the Simulator, Trip Survival Engine, Dispatcher and Live Dashboard notify the team by email if a block fails.
- **Vapr** (Condense's assistant): used to inspect our live pipeline and the `tg-transforms` deploy schema. It confirmed that the canvas
  draws no lines between our blocks because our apps choose their topics in code (from `TOPIC_PREFIX`) rather than declaring them to
  Condense; the data flow is shown in the architecture diagram above.
- **Why not the Kafka→NATS→MongoDB Library connectors**: Condense doesn't provide a NATS server for teams (confirmed on the event Discord),
  so we served the dashboard from a Condense block instead of adding outside services.

## Repository layout
| Path | Contents |
|---|---|
| `apps/tg-simulator/` | JavaScript. Input connector built on the Condense Library **Data Simulator**. |
| `apps/tg-signal-guard/` | Python transform. Data quality; sensor fault vs component fault. |
| `apps/tg-dtc-baseline/` | Python transform. The conventional fault-code/threshold rule we compare against. |
| `apps/tg-wear-estimator/` | Python transform. Effort-normalised wear rate per part, with uncertainty and hysteresis. |
| `apps/tg-trip-engine/` | Python transform. `twin.py` (route-ahead Monte Carlo), `decide.py` (₹ options), `app.py`. |
| `apps/tg-dispatcher/` | Python transform. Work orders, commands to trucks, dashboard feed. |
| `apps/tg-dashboard/` | Python. Live dashboard server (Kafka consumer + HTTP). |
| `python-runner/` | The one Dockerfile for all Python blocks, and `prepare.sh` for the Condense IDE. |
| `shared/tg_kafka.py` | Shared Kafka helper, copied into each Python app by `tools/sync_shared.py`. |
| `tools/` | `run_offline.sh` (whole closed loop on a laptop, no Kafka), `evaluate.py` (Beat-the-DTC scoring), `flicker.py`, `replay_dashboard.py`. |
| `docs/` | `WRITEUP.md`, `CONDENSE_USAGE.md`, `DEPLOY.md`, `architecture.png`, `replay.html` (recorded run, opens offline). |

## Run it on a laptop (no Kafka needed)
```bash
pip install numpy            # Python 3.11+
cd apps/tg-simulator && npm install && cd ../..
bash tools/run_offline.sh out.jsonl 700 40 1     # last arg: 1 = TripGuard acts, 0 = advise only
python tools/evaluate.py out.jsonl
python tools/replay_dashboard.py out.jsonl replay.html   # open replay.html in a browser
```
Deployment on Condense is in [docs/DEPLOY.md](docs/DEPLOY.md).

## Data
All data is synthetic. The simulator keeps the **official `vehicle_health` / `fleet_telemetry` schema** of the organisers'
`condense-data-simulator` and adds real corridors with grade and temperature profiles, coupled physics
(coolant level → engine temperature → oil temperature → oil pressure; alternator → battery; tyre pressure follows temperature),
sensor faults and a fault-injection API. Ground-truth failures are included under `_sim` **for scoring only**; the pipeline never reads them.

## Declarations
- **Starter template:** the simulator is built on the Condense Library "Data Simulator" connector and the organisers' public `condense-io/condense-data-simulator` (formulas extended; schema kept). Those materials remain subject to their own licenses and attribution requirements.
- **AI tools:** Claude (Anthropic), through Claude Code, was used for research, architecture, code, testing and documentation. The team directed the work, made the design decisions, deployed and operated it on Condense, and reviewed and tested the results.
- **Demo video:** narration generated with Microsoft neural text-to-speech (edge-tts, voice "Andrew"); footage recorded from the live dashboard, the recorded replays and the Condense console, and edited with ffmpeg by scripts the team ran.
- **Third-party licenses:** kafkajs (MIT), dotenv (BSD-2), confluent-kafka-python (Apache-2.0), NumPy (BSD-3); dashboard: Leaflet (BSD-2), Chart.js (MIT), OpenStreetMap tiles (ODbL). These components remain under their respective licenses; preserve all applicable notices, attributions, and other license obligations.
- **TripGuard license:** Proprietary / All Rights Reserved for OwlCoders' original work only (see `LICENSE`). Any previous versions and copies distributed under MIT remain governed by their original MIT terms; the proprietary license does not revoke permissions already granted for those copies.
