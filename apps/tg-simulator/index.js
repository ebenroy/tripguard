// TripGuard simulator — custom INPUT connector for Condense.
// Built on the Condense Library "Data Simulator" (organizers' starter template, declared in README):
// same official vehicle_health / fleet_telemetry schema, extended with routes, road stress,
// cascade failures, sensor faults, a fault-injection HTTP API and Adaptive Telemetry.
import fs from "node:fs";
import http from "node:http";
import "dotenv/config";
import { TRUCKS, WORKSHOPS, FAULT_TYPES, routeFor } from "./src/fleet.js";
import { newTruckState, step, applyFault } from "./src/physics.js";
import { vehicleHealthEvent, fleetTelemetryEvent, tripPlanEvent, workshopEvent } from "./src/events.js";
import { Publisher, startCommandConsumer } from "./src/kafka.js";

const env = process.env;
const cfg = {
  brokers: (env.KAFKA_BROKERS || env.KAFKA_BOOTSTRAP_SERVER_URL || "localhost:9092").split(",").map((s) => s.trim()),
  username: env.KAFKA_USERNAME,
  password: env.KAFKA_PASSWORD,
  securityProtocol: env.KAFKA_SECURITY_PROTOCOL || "SASL_PLAINTEXT",
  saslMechanism: (env.KAFKA_SASL_MECHANISM || "SCRAM-SHA-512").toLowerCase(),
  prefix: env.TOPIC_PREFIX || "owlcoders_",
  dryRun: env.LOCAL_DRY_RUN === "1",
};
const TICK_MS = Number(env.TICK_MS || 2000);
const SIM_DT = Number(env.SIM_SECONDS_PER_TICK || 90);
const NORMAL_EVERY = Number(env.NORMAL_EVERY_TICKS || 5);
const HTTP_PORT = Number(env.HTTP_PORT || env.PORT || env.portNumber || 8080); // Condense "Expose HTTPs" adds portNumber
const MODE = env.MODE || "tripguard";
const MAX_TICKS = Number(env.MAX_TICKS || 0); // 0 = run forever (used for local tests)
const ONLY = env.ONLY_ASSETS ? env.ONLY_ASSETS.split(",") : null;

const T = {
  health: `${cfg.prefix}vehicle_health`,
  fleet: `${cfg.prefix}fleet_telemetry`,
  trips: `${cfg.prefix}reference`, // trip_plan + workshop events share one topic (10-topic cap)
  workshops: `${cfg.prefix}reference`,
  commands: `${cfg.prefix}commands`,
};

// simulated clock starts today 06:00 IST
const d = new Date();
let simStartMs = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), 0, 30); // 06:00 IST
let simMs = simStartMs;
let fleet = [];
let runNo = 0;
// A new "day" never rewinds the clock (downstream apps would see old timestamps as late data):
// it starts at the next 06:00 IST after the current simulated time, with fresh trip ids (…-R<n>).
function resetFleet(nextDay = false) {
  if (nextDay) {
    const day = 86400000;
    simStartMs = Math.ceil((simMs - 1800000) / day) * day + 1800000; // next 00:30 UTC = 06:00 IST
  }
  simMs = simStartMs;
  runNo++;
  fleet = TRUCKS.filter((t) => !ONLY || ONLY.includes(t.asset_id)).map((t) => ({ ...newTruckState(t, routeFor(t), simStartMs), run: runNo }));
}
const AUTO_RESET_TICKS = Number(env.AUTO_RESET_TICKS || 30); // 0 = off
let idleTicks = 0;
resetFleet();
const byId = (id) => fleet.find((s) => s.truck.asset_id === id);

const pub = new Publisher(cfg);
let refsDue = true;

function publishRefs() {
  return pub.sendBatch([
    { topic: T.trips, messages: fleet.map((s) => ({ key: s.truck.asset_id, value: tripPlanEvent(s, simStartMs) })) },
    { topic: T.workshops, messages: WORKSHOPS.map((w) => ({ key: w.workshop_id, value: workshopEvent(w, simStartMs) })) },
  ]);
}

let tickNo = 0;
async function tick() {
  tickNo++;
  simMs += SIM_DT * 1000;
  pollCommandFile();
  // live demo loop: once every truck has arrived / broken down, start a new day automatically
  if (AUTO_RESET_TICKS && fleet.every((s) => ["ARRIVED", "BROKEN_DOWN", "IDLE"].includes(s.status))) {
    if (++idleTicks >= AUTO_RESET_TICKS) {
      resetFleet(true);
      idleTicks = 0;
      refsDue = true;
      console.log(`[sim] new day started: run R${runNo} at ${new Date(simMs).toISOString()}`);
    }
  } else idleTicks = 0;
  const health = [];
  const telem = [];
  const maint = [];
  for (const s of fleet) {
    const prevStatus = s.status;
    const ctx = step(s, SIM_DT, simMs);
    if (s.repaired) {
      maint.push({ key: s.truck.asset_id, value: { schema_version: "1.0", event_type: "maintenance_record", asset_id: s.truck.asset_id,
        timestamp: new Date(simMs).toISOString(), parts: s.repaired, ...(s.serviceLog || []).slice(-1)[0] } });
      console.error(`[sim] ${s.truck.asset_id} repaired ${s.repaired.join(",")} at km ${s.km.toFixed(0)}`);
      s.repaired = null;
    }
    const highRes = Date.now() < s.highResUntil;
    const due = highRes || tickNo % NORMAL_EVERY === 0 || s.status !== prevStatus;
    if (!due) continue;
    health.push({ key: s.truck.asset_id, value: vehicleHealthEvent(s, simMs, ctx, MODE) });
    telem.push({ key: s.truck.asset_id, value: fleetTelemetryEvent(s, simMs, ctx, MODE) });
    if (s.status !== prevStatus) refsDue = true;
  }
  if (refsDue || tickNo % 60 === 0) { refsDue = false; await publishRefs(); }
  await pub.sendBatch([{ topic: T.trips, messages: maint }, { topic: T.health, messages: health }, { topic: T.fleet, messages: telem }]);
  if (!cfg.dryRun && tickNo % 15 === 0) {
    const line = fleet.map((s) => `${s.truck.asset_id}:${s.status}@${s.km.toFixed(0)}km`).join(" ");
    console.log(`[sim] ${new Date(simMs).toISOString()} sent=${pub.sent} ${line}`);
  }
  if (MAX_TICKS && tickNo >= MAX_TICKS) { console.error("[sim] MAX_TICKS reached"); process.exit(0); }
}

// Commands from the cloud side (topic <prefix>commands):
//  Adaptive Telemetry  {"asset_id":"TG01","mode":"HIGH_RES","ttl_s":600}
//  L4 actions          {"event_type":"dispatch_command","asset_id":"TG01","action":"DIVERT","stop_km":410,"part":"coolant_hose","repair_hours":2.5}
//                      {"event_type":"dispatch_command","asset_id":"TG04","action":"SWAP","relief_truck":"TG07","cargo_t":24,...}
function onCommand(cmd) {
  const s = byId(cmd.asset_id);
  if (!s) return;
  if (cmd.mode === "HIGH_RES") s.highResUntil = Date.now() + 1000 * Number(cmd.ttl_s || 600);
  else if (cmd.mode === "NORMAL") s.highResUntil = 0;
  if (cmd.derate_kmh !== undefined) s.derateKmh = cmd.derate_kmh || null;
  if (cmd.event_type === "dispatch_command" && s.status === "DRIVING") {
    if (cmd.action === "DIVERT" || cmd.action === "SWAP") {
      // a stop already behind us means "pull in at the next possible place" (command latency)
      s.plannedStop = { km: Math.max(Number(cmd.stop_km), s.km), part: cmd.part, workshop: cmd.workshop, repairHours: Number(cmd.repair_hours || 2.5) };
    }
    if (cmd.action === "SWAP" && cmd.relief_truck) {
      const r = byId(cmd.relief_truck);
      if (r && r.status === "IDLE") {
        r.truck = { ...r.truck, cargo_t: Number(cmd.cargo_t || 20), story: `Relief truck for ${cmd.asset_id} (${cmd.work_order_id || "swap"})` };
        r.status = "DRIVING"; r.departMs = simMs; refsDue = true;
      }
    }
  }
  console.error(`[cmd] ${cmd.asset_id} -> ${cmd.mode || cmd.action || ""}${cmd.derate_kmh !== undefined ? " derate=" + cmd.derate_kmh : ""}`);
}

// Offline closed loop (LOCAL_DRY_RUN): read commands appended to a file by the downstream pipe.
let cmdOffset = 0;
function pollCommandFile() {
  const f = env.COMMANDS_FILE;
  if (!f || !fs.existsSync(f)) return;
  const size = fs.statSync(f).size;
  if (size <= cmdOffset) return;
  const fd = fs.openSync(f, "r");
  const buf = Buffer.alloc(size - cmdOffset);
  fs.readSync(fd, buf, 0, buf.length, cmdOffset);
  fs.closeSync(fd);
  const text = buf.toString("utf8");
  const lastNl = text.lastIndexOf("\n");
  if (lastNl < 0) return;
  cmdOffset += Buffer.byteLength(text.slice(0, lastNl + 1));
  for (const line of text.slice(0, lastNl).split("\n")) {
    try { const m = JSON.parse(line); if (m.topic === T.commands) onCommand(m.value); } catch { /* partial line */ }
  }
}

// --- Fault-injection / control API (enable "Expose HTTP" in Condense) ---------
function json(res, code, obj) {
  res.writeHead(code, { "Content-Type": "application/json", "Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "Content-Type", "Access-Control-Allow-Methods": "GET,POST,OPTIONS" });
  res.end(JSON.stringify(obj));
}
const server = http.createServer((req, res) => {
  if (req.method === "OPTIONS") return json(res, 204, {});
  let body = "";
  req.on("data", (c) => { body += c; if (body.length > 1e5) req.destroy(); });
  req.on("end", () => {
    let p = {};
    try { p = body ? JSON.parse(body) : {}; } catch { return json(res, 400, { error: "invalid JSON" }); }
    if (req.method === "GET" && (req.url === "/" || req.url === "/health")) return json(res, 200, { ok: true, sim_time: new Date(simMs).toISOString(), sent: pub.sent });
    if (req.method === "GET" && req.url === "/state") {
      return json(res, 200, fleet.map((s) => ({ asset_id: s.truck.asset_id, status: s.status, km: +s.km.toFixed(1), faults: s.faults, failure: s.failure, high_res: Date.now() < s.highResUntil, story: s.truck.story })));
    }
    if (req.method === "POST" && req.url === "/inject") {
      const s = byId(p.asset_id);
      if (!s) return json(res, 404, { error: `unknown asset_id ${p.asset_id}` });
      if (!FAULT_TYPES.includes(p.fault)) return json(res, 400, { error: `fault must be one of ${FAULT_TYPES.join(", ")}` });
      const faults = applyFault(s, { type: p.fault, severity: Number(p.severity ?? 0.5), wheel: p.wheel, field: p.field });
      console.log(`[inject] ${p.asset_id} ${p.fault} sev=${p.severity ?? 0.5}`);
      return json(res, 200, { ok: true, asset_id: p.asset_id, faults });
    }
    if (req.method === "POST" && req.url === "/dispatch") {
      // send an idle truck on a route (used by SWAP decisions)
      const s = byId(p.asset_id);
      if (!s) return json(res, 404, { error: "unknown asset_id" });
      if (s.status !== "IDLE") return json(res, 409, { error: `truck is ${s.status}` });
      s.truck = { ...s.truck, cargo_t: Number(p.cargo_t ?? 20), story: p.reason || "Relief truck dispatched" };
      s.status = "DRIVING";
      s.departMs = simMs;
      refsDue = true;
      return json(res, 200, { ok: true });
    }
    if (req.method === "POST" && req.url === "/reset") { resetFleet(true); refsDue = true; return json(res, 200, { ok: true, run: runNo }); }
    json(res, 404, { error: "routes: GET /health, GET /state, POST /inject, POST /dispatch, POST /reset" });
  });
});

async function main() {
  console.log(`[sim] mode=${MODE} dryRun=${cfg.dryRun} brokers=${cfg.dryRun ? "-" : cfg.brokers.join(",")} prefix=${cfg.prefix} trucks=${fleet.length}`);
  if (!cfg.dryRun) {
    server.listen(HTTP_PORT, () => console.log(`[sim] control API on :${HTTP_PORT}`));
    startCommandConsumer(cfg, T.commands, onCommand);
  }
  // never overlap ticks
  const loop = async () => { const t0 = Date.now(); await tick(); setTimeout(loop, Math.max(0, TICK_MS - (Date.now() - t0))); };
  loop();
}
process.on("unhandledRejection", (e) => console.error("[sim] unhandled:", e?.message || e));
process.on("SIGTERM", () => process.exit(0));
main();
