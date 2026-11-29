# Deploying TripGuard on Condense (OwlCoders workspace)

## As deployed (29 Nov 2026)
The step-by-step below was the original plan (one Condense application per Python app, plus the Library
Kafka→NATS and NATS→MongoDB connectors). What actually runs is simpler:

| Block | Condense application · version | Notes |
|---|---|---|
| TripGuard Simulator (Input) | `tg-simulator` 0.1.3 (from the Library Data Simulator) | Expose HTTPS, port 8080 |
| Signal Guard, DTC Baseline | `tg-transforms` 0.1.1 | `APP_NAME` picks the app |
| Wear Estimator | `tg-transforms` 0.1.7 | |
| Trip Survival Engine | `tg-transforms` 0.1.8 | CPU request 300m, limit 1000m |
| Dispatcher | `tg-transforms` 0.1.9 | |
| TripGuard Live Dashboard | `tg-transforms` 0.1.6 (HTTPS build) | `APP_NAME=tg-dashboard`, `SIM_URL` = simulator ingress, port 8080 |

- `tg-transforms` is one Python application built from `python-runner/Dockerfile` with all six Python apps inside.
  In the IDE terminal: `cd /home/condense/workspace && git clone https://github.com/ebenroy/tripguard.git .`, then Publish
  and pick `/home/condense/workspace` as the repository (the root `Dockerfile` builds the image). The older way, cloning into
  `/tmp/tg` and running `sh /tmp/tg/python-runner/prepare.sh`, still works.
- **Expose HTTPS is per application version.** Condense can't switch a block between a version with HTTPS and one without
  ("Cannot set properties of undefined (setting 'containerPort')"), so publish dashboard versions with HTTPS on and the
  other blocks' versions with it off.
- No NATS/MongoDB blocks: Condense provides no NATS server for teams, so the dashboard is a Condense block instead.
- If the IDE terminal renders white: Settings → `terminal.integrated.gpuAcceleration` = off.

## Limits we're working within
These were checked on 28 Nov.

| Limit | Value |
|---|---|
| Blocks per workspace | **10**. Library connectors, utilities and custom apps all count. |
| Kafka topics per team | **10**, enforced by the portal |
| Topic replication | 1 |
| Topic retention | **30 minutes** (user role) |
| Kafka ACLs | prefix `owlcoders_` only. No topic **create** permission, so every topic is made in the Kafka Portal. Consumer groups must also start with `owlcoders_`. |
| Kafka connection | `SASL_PLAINTEXT` + `SCRAM-SHA-512`, username `owlcoders`. The bootstrap address and password are in **Kafka Portal → Monitoring → Connection details**. |
| pip inside Condense | **PyPI is blocked.** Our Dockerfiles use `-i https://pypi.tuna.tsinghua.edu.cn/simple`. |
| Code location in the IDE | Anything outside `/home/condense/workspace` is lost. |

## Topics (9 used, 1 spare). Already created.
| Topic | Written by | Read by | Contents |
|---|---|---|---|
| `owlcoders_vehicle_health` | tg-simulator | tg-signal-guard | official `vehicle_health` v1.0 plus TripGuard extras |
| `owlcoders_fleet_telemetry` | tg-simulator | tg-trip-engine | official `fleet_telemetry` (GPS, speed) |
| `owlcoders_reference` | tg-simulator | tg-trip-engine | `trip_plan` and `workshop` events, re-sent every ~2 min because of the 30-min retention |
| `owlcoders_commands` | tg-trip-engine | tg-simulator | Adaptive Telemetry (`HIGH_RES` or `NORMAL`) and `derate_kmh` |
| `owlcoders_health_clean` | tg-signal-guard | tg-dtc-baseline, tg-wear-estimator | health event plus a `quality` block |
| `owlcoders_alerts` | tg-signal-guard, tg-dtc-baseline | tg-trip-engine | `sensor_fault` and `baseline_alert` events |
| `owlcoders_component_state` | tg-wear-estimator | tg-trip-engine | wear rate and uncertainty per part |
| `owlcoders_decisions` | tg-trip-engine | tg-dispatcher | P(survive), failure point, chain, options in ₹, the choice |
| `owlcoders_dashboard_feed` | tg-dispatcher | Kafka→NATS (Library) | everything the dashboard shows, tagged by `channel` |

## Blocks (8 used, 2 spare)
| # | Block | How it's made | Language |
|---|---|---|---|
| 1 | tg-simulator | Library **Data Simulator** → ✏️ "Edit as Application", code replaced and extended | JavaScript (locked) |
| 2 | tg-signal-guard | Applications → Create Application | Python |
| 3 | tg-dtc-baseline | Create Application | Python |
| 4 | tg-wear-estimator | Create Application | Python |
| 5 | tg-trip-engine | Create Application | Python |
| 6 | tg-dispatcher | Create Application | Python |
| 7 | Apache Kafka to NATS | Library, deployed as-is | Go |
| 8 | NATS to MongoDB | Library, deployed as-is | Go |

## Step by step (P1, the Maintainer account)

### Before you start
1. Push this repo to GitHub. A private repo is fine during the build; it must be public by submission.
2. Have the **Kafka Portal → Monitoring → Connection details** page open. You'll copy the bootstrap address and password from it into each app's ENV panel.

### Block 1: tg-simulator
1. Core → **Library** → Data Simulator card → ✏️ → name `tg-simulator` → Continue. The IDE opens.
2. In the IDE terminal:
   ```bash
   cd /home/condense/workspace
   git clone <your repo url> tripguard
   ```
   Copy the contents of `tripguard/apps/tg-simulator/` over the app's files: `index.js`, `src/`, `package.json` and `Dockerfile`.
3. Set these ENVs. Secrets go in masked fields only.

| ENV | Value |
|---|---|
| `KAFKA_BROKERS` | bootstrap address from the portal |
| `KAFKA_USERNAME` | `owlcoders` |
| `KAFKA_PASSWORD` | from the portal (masked field) |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` |
| `TOPIC_PREFIX` | `owlcoders_` |
| `TICK_MS` | `2000` |
| `SIM_SECONDS_PER_TICK` | `90` |
| `NORMAL_EVERY_TICKS` | `5` |
| `HTTP_PORT` | `8080` |

4. Switch on **Expose HTTP(s)** on port **8080**. This is the fault-injection API.
5. Build with image tag `v0.1.0`, then Publish, then deploy it as an **Input connector**.
6. **Check it:** Kafka Portal → Topics → `owlcoders_vehicle_health` → **Messages**. Events should appear about every 10 s.

### Block 2: tg-signal-guard
1. Applications → **Create Application** → name `tg-signal-guard`, language **Python**.
2. In the terminal, clone the repo into `/home/condense/workspace` as above, then copy `tripguard/apps/tg-signal-guard/*` into the app: `app.py`, `tg_kafka.py`, `requirements.txt` and `Dockerfile`.
3. ENVs: the same `KAFKA_*` values and `TOPIC_PREFIX` as block 1, plus `APP_NAME=tg-signal-guard`.
4. Build, publish, then deploy as a **Transform**:
   - input topic `owlcoders_vehicle_health`
   - output topics `owlcoders_health_clean` and `owlcoders_alerts`
   - The app reads its topic names from `TOPIC_PREFIX`. Use the deploy form's topic fields so the canvas draws the lines.
5. **Check it:** `owlcoders_health_clean` gets events, and after a few minutes `owlcoders_alerts` gets a `sensor_fault` for **TG05**, the stuck coolant-temperature sensor.

### Blocks 3 to 8
These come in the next layers (L1 to L4). Each app's folder has its own README section.

## Testing locally without Condense
```bash
# simulator → signal guard, no Kafka at all
cd apps/tg-simulator && npm install
LOCAL_DRY_RUN=1 TICK_MS=0 MAX_TICKS=700 node index.js 2>/dev/null | LOCAL_DRY_RUN=1 python ../tg-signal-guard/app.py > out.jsonl
```

To test against the real shared Kafka from a laptop:
```bash
cp .env.example .env      # then fill in values from the portal; .env is gitignored
cd apps/tg-simulator && node index.js
```
The `.env` file is read automatically.

## Fault-injection API
Requires **Expose HTTP** to be on.
```
GET  /health    GET /state
POST /inject    {"asset_id":"TG06","fault":"tyre_leak","severity":0.6}
                faults: coolant_leak | alternator | oil_pump | tyre_leak | stuck_sensor | thermostat
POST /dispatch  {"asset_id":"TG07","cargo_t":25,"reason":"Relief for TG04"}
POST /reset
```

### Blocks 3 and 4: tg-dtc-baseline and tg-wear-estimator (L1)
Set them up the same way as tg-signal-guard: Create Application (Python), copy the folder's contents in, use the same `KAFKA_*` and `TOPIC_PREFIX` ENVs, then deploy as a Transform.

| App | Reads | Writes | Extra ENV |
|---|---|---|---|
| tg-dtc-baseline | `owlcoders_health_clean` | `owlcoders_alerts` | `APP_NAME=tg-dtc-baseline`, optional `HOLD_SAMPLES=2` |
| tg-wear-estimator | `owlcoders_health_clean`, `owlcoders_reference` | `owlcoders_component_state` | `APP_NAME=tg-wear-estimator` |

Run the whole offline chain and score it:
```bash
export LOCAL_DRY_RUN=1
(cd apps/tg-simulator && TICK_MS=0 MAX_TICKS=700 node index.js 2>/dev/null) \
 | python apps/tg-signal-guard/app.py | python apps/tg-dtc-baseline/app.py \
 | python apps/tg-wear-estimator/app.py > out.jsonl
python tools/evaluate.py out.jsonl
```

### Block 5: tg-trip-engine (L2)
| Reads | Writes | Extra ENV |
|---|---|---|
| `owlcoders_component_state`, `owlcoders_fleet_telemetry`, `owlcoders_reference`, `owlcoders_alerts` | `owlcoders_decisions`, `owlcoders_commands` | `APP_NAME=tg-trip-engine`; optional `MC_SAMPLES=300`, `RUN_EVERY_SIM_S=400`, `WARN_P_SURVIVE=0.6`, `HIGHRES_BELOW_P=0.85` |

- It joins health with GPS by `asset_id` in code. This replaces the Merge utility, which our tenant doesn't have.
- **Give it a replica range of 1–1.** Its state lives in memory per process, and Discord confirmed apps run as long-lived processes.
- Offline chain, all five apps:
```bash
(cd apps/tg-simulator && TICK_MS=0 MAX_TICKS=700 node index.js 2>/dev/null) | python apps/tg-signal-guard/app.py \
 | python apps/tg-dtc-baseline/app.py | python apps/tg-wear-estimator/app.py | python apps/tg-trip-engine/app.py > out.jsonl
python tools/evaluate.py out.jsonl
```

### Block 6: tg-dispatcher (L3)
| Reads | Writes | Extra ENV |
|---|---|---|
| `owlcoders_decisions`, `owlcoders_alerts` | `owlcoders_dashboard_feed` | `APP_NAME=tg-dispatcher` |

`dashboard_feed` messages carry a `channel` field:
- `vehicle_state`
- `work_order`
- `critical`
- `watchlist`
- `alert`
- `fleet_summary`

The trip engine's ₹ assumptions can be overridden with an ENV on tg-trip-engine, `COSTS_JSON`. For example: `{"downtime_per_day_inr":20000}`.

### Blocks 7 and 8: Library connectors
1. **Apache Kafka to NATS**
   - Kafka side: bootstrap and SASL values from the portal, topic `owlcoders_dashboard_feed`, consumer group `owlcoders_nats_bridge`.
   - NATS side: Condense's embedded NATS. Its details are in Core → Broker Registry.
2. **NATS to MongoDB**
   - NATS: the same stream and subjects.
   - MongoDB: an Atlas free cluster, database `tripguard`, collection `feed`.

### Replay viewer (no Condense needed)
```bash
python tools/replay_dashboard.py out.jsonl docs/replay.html
```
Open `docs/replay.html` in any browser.

### L4: closed loop
- tg-dispatcher writes **`dispatch_command`** messages (DIVERT or SWAP) to `owlcoders_commands`. tg-simulator reads that topic and:
  - stops the truck at the workshop (`AT_WORKSHOP`) and repairs the part
  - publishes a `maintenance_record` on `owlcoders_reference`
  - lets the truck continue its trip
- The Wear Estimator resets the repaired part's trend when it sees the `maintenance_record`.
- Set **`ACT_ON_DECISIONS=0`** on tg-dispatcher for advise-only mode, which is useful for an A/B demo.
- Run the full loop offline. The simulator polls a commands file instead of Kafka:
```bash
bash tools/run_offline.sh out.jsonl 700 40 1     # actions on
bash tools/run_offline.sh off.jsonl 700 40 0     # actions off, for comparison
python tools/evaluate.py out.jsonl
python tools/replay_dashboard.py out.jsonl docs/replay.html
```
