# How TripGuard uses Condense
A map for the Condense team: every Condense capability TripGuard runs on, what it does for us, and where to see it.
Everything below runs in the Condense org **Configure**, workspace **OwlCoders** (Sandbox environment).

![Built with Condense](condense_usage.png)

## At a glance
| | |
|---|---|
| Pipeline blocks | **7** (1 input connector + 6 transforms), all running |
| Condense Library connectors used | **1**: Data Simulator, turned into our own application |
| Custom Condense applications | **2**: `tg-simulator` (JavaScript, input) and `tg-transforms` (Python, transform) |
| Published versions | `tg-simulator` 0.1.1–0.1.3, `tg-transforms` 0.1.0–0.1.9 |
| Condense Kafka topics | **9** (team prefix `owlcoders_`) |
| Public HTTPS ingresses | **2** (live dashboard, simulator control API) |
| Status alerts | **4** blocks |

## Capability by capability
| Condense capability | How TripGuard uses it | Where to see it |
|---|---|---|
| **Library: Data Simulator connector** | The starting point of our simulator. We used *Edit as Application* to turn it into our own app, kept the official `vehicle_health` / `fleet_telemetry` schema, and extended it: 7 trucks on real Indian corridors, coupled physics, scripted faults, a fault-injection API, and obeying commands from the pipeline. | Pipeline block **TripGuard Simulator** (Input) · `apps/tg-simulator/` |
| **Applications + browser IDE** | Both apps were built, run and published from the Condense IDE (clone the repo into `/home/condense/workspace`, then Publish). | Applications → `tg-simulator`, `tg-transforms` |
| **Versioned publishing** | Every fix shipped as a new version and was switched live on the affected block, with no downtime for the others. 10 versions of `tg-transforms`, 3 of `tg-simulator`. | Applications → version list · each block's *Version* |
| **One application, many blocks** | One Python image (`tg-transforms`) is deployed six times; an `APP_NAME` ENV picks the role: Signal Guard, DTC Baseline, Wear Estimator, Trip Survival Engine, Dispatcher, Live Dashboard. | Pipeline → 6 transform blocks · `python-runner/Dockerfile` |
| **ENV schemas (typed, masked)** | Kafka credentials live only in Condense's **Password**-type ENV (masked, never in code); `TOPIC_PREFIX`, `APP_NAME`, `SIM_URL` configure each block. | Block → Environment Variables |
| **Pipelines: deploy, resources, replicas** | 7 deployed blocks; the Trip Survival Engine (300-sample Monte Carlo) runs with a larger CPU request/limit (300m / 1000m). | Pipelines (list view: 7 Running, 0 Error) |
| **Expose HTTPS (ingress)** | Two public endpoints, no login: the **live dashboard** (a Condense block serving the web UI from Kafka) and the **simulator's control API** (`/state`, `/inject`), which the dashboard's *break a truck live* panel calls. | Dashboard block · Simulator block (*HTTPs Server*) |
| **Condense Kafka** | 9 topics with the team prefix, SASL/SCRAM-SHA-512, prefix-scoped consumer groups. Carries the whole flow, **including a closed loop** back to the trucks (`commands`: DIVERT, SWAP, Adaptive Telemetry). | Kafka Portal → Topics `owlcoders_*` |
| **Kafka Portal** | Created all topics (teams can't create topics from apps); inspected live messages and consumer groups while debugging. | kafka-sandbox.condense.io |
| **Observability and logs** | Per-block logs and CPU/memory are how we found and fixed the bugs live testing revealed (see *Feedback* below). Every Python block logs `in / out / errors` counters. | Block → Observability, Logs |
| **Alerts** | Status alerts on the Simulator, Trip Survival Engine, Dispatcher and Live Dashboard email the team if a block fails. | Block → *Re-configure Alert* |
| **Vapr (AI assistant)** | Used to inspect our live pipeline and the `tg-transforms` deploy schema. It explained why the canvas draws no lines between our blocks (our apps choose topics in code, so none are declared to Condense). | Ask Vapr → "Custom transform t…" conversation |

## Considered, and why we didn't use them
| Condense capability | Why not |
|---|---|
| Library **Apache Kafka → NATS**, **NATS → MongoDB** | Our original plan for the dashboard sink. No NATS server is provided for teams (confirmed on the event Discord), so it would have meant an outside NATS, MongoDB Atlas and a hosting service, each with its own credentials. We served the dashboard from a Condense block instead. |
| Library **NATS → Apache Kafka**, **Scania** | No external Kafka or Scania data in our use case. |
| No-code utilities (Alerts, Merge, Split) | Not available in our workspace; the DTC Baseline and Dispatcher are custom transforms that do the same job. |
| Broker Registry | Not needed: all blocks use the one Condense Kafka cluster through ENVs. |

## Feedback for the Condense team (from building on the platform)
Things we hit, in case they help. Each had a workaround.
1. **IDE terminal sometimes fails to start** ("A native exception occurred during launch ('fd' must be a positive integer)"), especially in a freshly created version after the 29 Nov UI update. Reopening the editor sometimes helped; when it didn't, we edited files in the editor directly.
2. **IDE terminal can render as a blank white box**; setting `terminal.integrated.gpuAcceleration` to `off` fixes it.
3. **Switching a deployed block between a version with Expose HTTPS and one without fails** ("Cannot set properties of undefined (setting 'containerPort')") and can leave the block's image label changed while its version label isn't. We now publish separate versions for HTTP and non-HTTP blocks.
4. **Canvas lines need declared topics.** Apps that compute their topic names at runtime (from a prefix ENV) get no input/output labels and no lines. A documented way to declare a custom app's topics (or to add labels on a deployed block) would make custom pipelines much easier to read.
5. **Kafka compression across languages.** Python producers (librdkafka) defaulting to LZ4 silently broke a Node consumer (kafkajs can't decompress LZ4): the consumer crashed and stayed on that offset. A note in the docs or templates would save other teams the debugging.
6. **Draft workspaces reset on *Create Version*** (new UI): the files of the previous draft weren't carried over, so we re-cloned from GitHub.
