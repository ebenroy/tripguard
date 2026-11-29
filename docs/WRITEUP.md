# TripGuard: write-up
**Configure 2026 · Vehicle Health & Predictive Maintenance · Team OwlCoders**

## 1. The problem
A heavy truck that breaks down mid-trip costs far more than the repair: a tow, a day or more off the road, a missed
delivery deadline, and often a second, bigger repair caused by the first failure (an overheated engine after a coolant
leak, a ruined bearing after oil pressure loss).

Today's telematics mostly works on **diagnostic trouble codes (DTCs)** and fixed thresholds. They fire when a reading is
already bad, so the warning usually comes minutes to a few kilometres before the failure. They also ignore the road
ahead. A slow coolant leak is harmless on the plains but kills the engine on a long ghat climb at 40 °C. A threshold
rule can't know the climb is coming. A dispatcher can.

## 2. Our idea: ask about the trip, not the reading
For every truck on the road, TripGuard answers **"Will this truck survive *this* trip?"** and then **"What's the cheapest
thing to do about it right now?"**, and it acts on the answer.

1. **Learn how fast each part is wearing.** Not just "the coolant is at 78 %", but how fast the level falls per unit of
   effort, where effort accounts for load, grade and heat. Each part gets a wear rate and its uncertainty.
2. **Project the wear onto the road still ahead.** A digital twin runs 300 Monte Carlo samples along the remaining route
   segments, with their grades, ambient temperature and speed, and with the physical couplings between parts:
   coolant level → engine temperature → oil temperature → oil pressure; alternator → battery → electronics; tyre pressure ↔ temperature.
   The result is P(finish the trip), the most likely failure point (km, place, time), and the failure chain.
3. **Turn risk into a ₹ decision.** For CONTINUE, DERATE (cap speed), DIVERT (to each workshop ahead that stocks the
   part) and SWAP (send the nearest idle truck to take the cargo), the engine computes
   *expected cost = direct cost + P(breakdown) × (tow + downtime + late penalty + cascade repair)*, using the twin again for each option.
   The cheapest option is recommended, with the saving versus continuing.
4. **Close the loop.** A stable DIVERT or SWAP becomes a work order. The dispatcher sends the command to the truck, the truck
   stops at the workshop, the part is replaced, and the work order goes ISSUED → IN_PROGRESS → COMPLETED.
5. **Adaptive Telemetry.** When a truck's risk rises, the engine commands it to send high-resolution data (every tick
   instead of every fifth), and back to normal when the risk clears, so bandwidth goes where it matters.
6. **Prove it.** A conventional DTC/threshold rule runs in the same pipeline, and a live **Beat-the-DTC** scoreboard shows how much
   earlier TripGuard warned, per truck.

**Trust in the data.** Signal Guard checks every reading for stuck, out-of-range, jumping or inconsistent values, so a
broken *sensor* is reported as a sensor fault ("inspect the coolant-temperature sensor") instead of a dying engine. In
our runs TG05's stuck sensor never raises a truck alarm.

## 3. How it runs on Condense
Everything runs in the OwlCoders workspace as **7 pipeline blocks** connected by **9 Kafka topics**.
The architecture diagram is `docs/architecture.png`, and the block and topic tables are in the README.

- The **simulator** is the Condense Library *Data Simulator*, turned into our own application ("Edit as Application") and
  extended: 7 trucks on real Indian corridors, coupled physics, the organisers' official `vehicle_health` and
  `fleet_telemetry` schema, scripted slow faults, a new simulated day every time the fleet finishes, and an HTTPS fault-injection API.
- One **Python application** (`tg-transforms`) is published once and deployed as six blocks, selected by the
  `APP_NAME` ENV: Signal Guard, DTC Baseline, Wear Estimator, Trip Survival Engine, Dispatcher and the Live Dashboard.
  Each fix ships as one new Condense version, switched block by block.
- **Secrets** live only in Condense's masked ENV fields. The repo has no keys, tokens or passwords.
- **Operations:** status alerts on the Simulator, Trip Survival Engine, Dispatcher and Live Dashboard email the team if a block fails;
  block logs and observability were how we found and fixed the bugs in section 5. We used **Vapr**, Condense's assistant, to inspect
  the live pipeline and deploy schema; it confirmed the canvas shows no lines because our apps choose their topics in code.
- The **Live Dashboard** is itself a Condense block with an HTTPS ingress. It rebuilds the fleet's state from Kafka on
  start and serves the map, per-truck survival probability, the failure chain, the projected health along the road,
  the ₹ options, the scoreboard, the event feed and a *break a truck live* panel.
- We didn't use the Library Kafka→NATS→MongoDB connectors: Condense provides no NATS server for teams (confirmed on the
  event Discord), and an outside NATS, Atlas and Vercel would have added three services and their credentials for no gain.

Every Condense capability we used, where to see it, and our feedback for the Condense team: `docs/CONDENSE_USAGE.md`.

## 4. Results
**Closed loop, same scenario** (offline run of the exact pipeline code; `tools/run_offline.sh`, `tools/evaluate.py`):

| | Advise only | TripGuard acts |
|---|---|---|
| Breakdowns | 3 | **0** |
| Avoided by a planned repair | – | **3** |
| False alarms | 0 | **0** |

**Prediction quality** (advise-only run, trucks fail naturally):

| Truck | Fault | Predicted failure | Actual | TripGuard's lead over the DTC |
|---|---|---|---|---|
| TG01 | coolant leak | km 763 (Khambatki Ghat) | km 763 | 383 km / 6 h |
| TG03 | alternator | km 470 (420–515) | km 453 | 266 km / 4 h |
| TG04 | oil pump | km 438 (389–490) | km 448 | 166 km / 2.5 h |

**Live on Condense:** a coolant leak injected from the dashboard into TG06 was caught; work order WO-1041 sent the
truck to a workshop 190 km into the trip; it stopped, was repaired and drove on. A severe tyre leak
injected into TG01 at km 42 gave a 10 % chance of finishing (failure predicted at km 115); TripGuard chose a SWAP, TG01
pulled over at km 80.1 with no breakdown, and idle truck TG07 drove out to take the cargo.

## 5. What live testing taught us
Running the pipeline live, and checking every dashboard value against the simulator's ground truth, found three bugs that
offline tests had missed. Each was fixed and re-checked:
- **Commands silently stopped arriving.** The Python producers compressed with LZ4, which the Node simulator's Kafka
  client can't read, so its command consumer crashed and stayed stuck. Fix: no compression, and a self-healing consumer.
- **A failing truck could flash "100 %".** A real but noisy wear trend dropped below the 3-sigma test for a few readings.
  Fix: hysteresis (a trend starts at 3 sigma and stops only below 1 sigma).
- **A swapped truck left the workshop unrepaired.** SWAP work orders didn't name the part. Fix: the order now carries it.
- **A swapped truck broke down 0.1 km before its stop.** The SWAP stop was 15 km ahead. Fix: it pulls over within 2 km; re-tested live, TG01 stopped at km 80.1 with no breakdown and TG07 took over.

## 6. Limits and next steps
- All data is synthetic; costs are editable assumptions (`COSTS_JSON` ENV).
- The wear models are deliberately simple and explainable (weighted least squares on effort-normalised readings).
  With real fleet history, the same twin can take learned rates and failure distributions per part and model.
- Next: workshop capacity and parts inventory as live data; driver-facing advice; learning the cost model from real outcomes.

## Declarations
- The simulator is built on the Condense Library "Data Simulator" and the organisers' public `condense-io/condense-data-simulator` (schema kept, formulas extended).
- AI tools: Claude (Anthropic), through Claude Code, was used for research, architecture, code, testing and documentation. The team directed the work, made the design decisions, deployed and operated it on Condense, and reviewed and tested the results.
- Demo video: narration by Microsoft neural text-to-speech (edge-tts); footage from the live system, recorded replays and the Condense console, edited with ffmpeg.
- Open-source libraries: kafkajs, dotenv, confluent-kafka-python, NumPy, Leaflet, Chart.js; map tiles © OpenStreetMap contributors.
