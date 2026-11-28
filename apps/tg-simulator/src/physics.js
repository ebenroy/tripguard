// Coupled truck physics for TripGuard. Extends the formulas of the official
// condense-data-simulator (vehicleHealthAndMaintenance.js) with:
//  - road stress (grade, ambient incl. day/night cycle, cargo load, speed)
//  - cascade couplings: coolant level -> cooling capacity -> engine temp -> oil temp -> oil pressure
//  - functional-failure detection (truck stops) separate from DTC thresholds
//  - sensor faults (stuck sensor) that corrupt the REPORTED value only
// All coefficients are synthetic and documented here.

import { routeLength, positionAt, zoneAt, round } from "./routes.js";

const rnd = (a, b) => Math.random() * (b - a) + a;
const clamp = (v, lo, hi) => Math.min(Math.max(v, lo), hi);

// Functional-failure thresholds (truck must stop) — later than DTCs on purpose.
export const FAILURE = { engine_temp_c: 118, oil_pressure_psi: 10, battery_voltage: 10.6, tyre_psi: 70 };

export function newTruckState(truck, route, simStartMs) {
  const departMs = truck.startDelayMin == null ? null : simStartMs + truck.startDelayMin * 60000;
  return {
    truck,
    route,
    km: 0,
    status: departMs == null ? "IDLE" : "WAITING",
    departMs,
    speed: 0,
    derateKmh: null, // speed cap set by a DERATE decision
    odometer: 180000 + Math.random() * 40000,
    engine: { engine_rpm: 700, engine_load_pct: 20, engine_temp_c: 80, coolant_temp_c: 74, oil_pressure_psi: 42, oil_temp_c: 78, oil_level_pct: 96 },
    cooling: { coolant_level_pct: 95 },
    intake: { intake_air_temp_c: 32, intake_manifold_pressure_kpa: 120 },
    electrical: { battery_voltage: 13.8, alternator_voltage: 14.2 },
    transmission: { transmission_temp_c: 70 },
    brakes: { brake_temp_front_c: 60, brake_temp_rear_c: 55, brake_pad_wear_front_pct: 25 + Math.random() * 20, brake_pad_wear_rear_pct: 20 + Math.random() * 20 },
    tyres: { front_left_psi: 100, front_right_psi: 99, rear_left_psi: 102, rear_right_psi: 101 },
    vibration: { x: 1.8, y: 2.1, z: 3.2 },
    faults: {}, // active faults: { coolant_leak: {ratePerKm}, alternator: {vPerHour}, ... }
    pending: [...truck.faults], // scheduled faults (switch on at atKm)
    oilPumpWear: 0,
    failure: null,
    highResUntil: 0, // wall-clock ms (Adaptive Telemetry)
    tick: 0,
  };
}

export function applyFault(s, f) {
  const sev = clamp(f.severity ?? 0.5, 0.05, 1);
  switch (f.type) {
    case "coolant_leak": s.faults.coolant_leak = { ratePerKm: 0.04 + 0.16 * sev }; break; // %/km at 90°C
    case "alternator": s.faults.alternator = { vPerHour: 0.2 + 0.55 * sev }; break;
    case "oil_pump": s.faults.oil_pump = { psiPerKm: 0.02 + 0.09 * sev }; break;
    case "tyre_leak": {
      const wheels = Object.keys(s.tyres);
      const wheel = f.wheel || wheels[Math.floor(Math.random() * wheels.length)];
      s.faults.tyre_leak = { wheel, psiPerKm: 0.05 + 0.35 * sev };
      break;
    }
    case "stuck_sensor": {
      const field = f.field || "coolant_temp_c";
      s.faults.stuck_sensor = { field, value: round(s.engine[field] ?? 88, 1) };
      break;
    }
    case "thermostat": s.faults.thermostat = { extraC: 8 + 14 * sev }; break;
    default: throw new Error(`unknown fault ${f.type}`);
  }
  return s.faults;
}

function ambientNow(route, zone, simMs) {
  // IST hour; peak ~15:00, trough ~04:00 (±6 °C)
  const hourIST = ((simMs / 3600000) + 5.5) % 24;
  return route.ambientBase + zone.ambientDelta + 6 * Math.sin(((hourIST - 9) / 24) * 2 * Math.PI);
}

// Workshop repair: removes the fault behind `part` and restores the component. Returns repaired parts.
export function repair(s, part) {
  const fixed = [part];
  if (part === "coolant_hose" || part === "radiator" || part === "thermostat") {
    delete s.faults.coolant_leak; delete s.faults.thermostat;
    s.cooling.coolant_level_pct = 95;
  } else if (part === "oil_pump") {
    delete s.faults.oil_pump; s.oilPumpWear = 0;
  } else if (part === "alternator" || part === "battery") {
    delete s.faults.alternator;
    s.electrical.alternator_voltage = 14.2; s.electrical.battery_voltage = Math.max(s.electrical.battery_voltage, 12.4);
    fixed.push("battery");
  } else if (part === "tyre") {
    if (s.faults.tyre_leak) { s.tyreCold[s.faults.tyre_leak.wheel] = 100; delete s.faults.tyre_leak; }
  } else if (part === "ect_sensor") {
    delete s.faults.stuck_sensor;
  }
  return fixed;
}

// Advance one tick of `dt` simulated seconds at simulated time simMs.
export function step(s, dt, simMs) {
  s.tick++;
  const route = s.route;
  const len = routeLength(route);

  if (s.status === "WAITING" && simMs >= s.departMs) s.status = "DRIVING";

  // --- L4: planned workshop stop (from a DIVERT/SWAP decision) -----------
  if (s.status === "DRIVING" && s.plannedStop && s.km >= s.plannedStop.km) {
    s.status = "AT_WORKSHOP";
    s.serviceUntilMs = simMs + s.plannedStop.repairHours * 3600000;
    s.speed = 0;
  }
  if (s.status === "AT_WORKSHOP" && simMs >= s.serviceUntilMs) {
    s.repaired = repair(s, s.plannedStop.part);
    s.serviceLog = [...(s.serviceLog || []), { part: s.plannedStop.part, workshop: s.plannedStop.workshop, km: round(s.km, 1), at: new Date(simMs).toISOString() }];
    s.plannedStop = null;
    s.derateKmh = null;
    s.status = s.km >= len ? "ARRIVED" : "DRIVING";
  }

  const zone = zoneAt(route, s.km);
  const ambient = ambientNow(route, zone, simMs);
  const driving = s.status === "DRIVING";

  // --- motion ---------------------------------------------------------
  let targetSpeed = 0;
  if (driving) {
    targetSpeed = zone.grade > 3 ? 35 : zone.grade < -3 ? 45 : 64;
    if (s.derateKmh) targetSpeed = Math.min(targetSpeed, s.derateKmh);
    targetSpeed += rnd(-4, 4);
  }
  s.speed = clamp(s.speed + (targetSpeed - s.speed) * 0.5, 0, 90);
  const distKm = (s.speed * dt) / 3600;
  s.km = Math.min(len, s.km + distKm);
  s.odometer += distKm;

  // scheduled faults
  s.pending = s.pending.filter((f) => {
    if (s.km >= f.atKm && driving) { applyFault(s, f); return false; }
    return true;
  });

  // --- engine load / rpm ---------------------------------------------
  const e = s.engine;
  const cargo = s.truck.cargo_t || 0;
  const load = driving ? 32 + 30 * (cargo / 25) + 6 * Math.max(zone.grade, -2) + (s.speed - 55) * 0.2 + rnd(-4, 4) : 12 + rnd(-2, 2);
  e.engine_load_pct = clamp(load, 8, 100);
  e.engine_rpm = clamp(driving ? 1050 + s.speed * 11 + Math.max(zone.grade, 0) * 40 + rnd(-60, 60) : 700 + rnd(-30, 30), 650, 2600);

  // --- cooling & thermal (cascade link 1 & 2) ---------------------------
  const c = s.cooling;
  let leak = 0.00002 * distKm;
  if (s.faults.coolant_leak) leak += s.faults.coolant_leak.ratePerKm * distKm * (1 + 0.04 * (e.engine_temp_c - 90)); // hotter = higher pressure = faster leak
  c.coolant_level_pct = clamp(c.coolant_level_pct - leak - rnd(0, 0.003), 0, 100);
  const coolingCap = c.coolant_level_pct >= 75 ? 1 : clamp(1 - (75 - c.coolant_level_pct) / 30, 0, 1);

  let targetTemp = driving
    ? 86 + 0.12 * (e.engine_load_pct - 40) + 1.2 * Math.max(zone.grade, 0) + 0.35 * (ambient - 30)
    : 78 + 0.2 * (ambient - 30);
  if (driving) targetTemp += (1 - coolingCap) * 45;
  if (s.faults.thermostat && e.engine_load_pct > 60) targetTemp += s.faults.thermostat.extraC;
  const tau = 1 - Math.exp(-dt / 600);
  e.engine_temp_c = clamp(e.engine_temp_c + (targetTemp - e.engine_temp_c) * tau + rnd(-0.3, 0.3), 40, 135);
  e.coolant_temp_c = clamp(e.coolant_temp_c + (e.engine_temp_c - 6 - e.coolant_temp_c) * 0.5 + rnd(-0.2, 0.2), 40, 130);
  e.oil_temp_c = clamp(e.oil_temp_c + (e.engine_temp_c - 4 - e.oil_temp_c) * 0.35 + rnd(-0.2, 0.2), 40, 150);

  // --- lubrication (cascade link 3: hot oil thins -> pressure falls) ----
  if (s.faults.oil_pump) s.oilPumpWear += s.faults.oil_pump.psiPerKm * distKm;
  e.oil_level_pct = clamp(e.oil_level_pct - distKm * 0.0004, 0, 100);
  e.oil_pressure_psi = clamp(
    42 + (e.engine_rpm - 1500) * 0.006 - 0.22 * Math.max(e.oil_temp_c - 95, 0) - s.oilPumpWear - Math.max(85 - e.oil_level_pct, 0) * 0.3 + rnd(-0.5, 0.5),
    0, 70
  );

  // --- electrical -------------------------------------------------------
  const el = s.electrical;
  if (s.faults.alternator) {
    el.alternator_voltage = clamp(el.alternator_voltage - (s.faults.alternator.vPerHour * dt) / 3600 + rnd(-0.03, 0.03), 8, 15);
  } else {
    el.alternator_voltage = clamp(el.alternator_voltage + (14.2 - el.alternator_voltage) * 0.3 + rnd(-0.03, 0.03), 8, 15);
  }
  const charging = el.alternator_voltage > 13.2;
  el.battery_voltage = charging
    ? clamp(el.battery_voltage + (Math.min(13.8, el.alternator_voltage - 0.4) - el.battery_voltage) * 0.4 + rnd(-0.03, 0.03), 8, 15)
    : clamp(el.battery_voltage - ((0.15 + (13.2 - el.alternator_voltage) * 0.5) * dt) / 3600 + rnd(-0.02, 0.02), 8, 15);

  // --- intake / transmission ------------------------------------------
  s.intake.intake_air_temp_c = clamp(ambient + 4 + rnd(-0.5, 0.5), 10, 85);
  s.intake.intake_manifold_pressure_kpa = clamp(100 + e.engine_load_pct * 0.85 + rnd(-5, 5), 80, 220);
  s.transmission.transmission_temp_c = clamp(s.transmission.transmission_temp_c + (70 + 0.35 * e.engine_load_pct + 0.2 * (ambient - 30) - s.transmission.transmission_temp_c) * 0.2 + rnd(-0.3, 0.3), 40, 140);

  // --- brakes (heavier on descents) ------------------------------------
  const b = s.brakes;
  const braking = driving && (zone.grade < -2 ? Math.random() < 0.6 : Math.random() < 0.12);
  b.brake_temp_front_c = clamp(b.brake_temp_front_c + (braking ? rnd(8, 20) : 0) - (b.brake_temp_front_c - ambient) * 0.15, 25, 400);
  b.brake_temp_rear_c = clamp(b.brake_temp_rear_c + (braking ? rnd(5, 14) : 0) - (b.brake_temp_rear_c - ambient) * 0.15, 25, 350);
  const wear = distKm * 0.00015 + (braking ? 0.002 : 0);
  b.brake_pad_wear_front_pct = clamp(b.brake_pad_wear_front_pct + wear, 0, 100);
  b.brake_pad_wear_rear_pct = clamp(b.brake_pad_wear_rear_pct + wear * 0.8, 0, 100);

  // --- tyres ------------------------------------------------------------
  // cold pressure (reference 30 °C) only changes with a leak; the reading follows gas temperature
  // (ambient + heating from rolling), like a real TPMS sensor — a classic false-leak trap.
  if (!s.tyreCold) s.tyreCold = { ...s.tyres };
  for (const w of Object.keys(s.tyres)) {
    if (s.faults.tyre_leak && s.faults.tyre_leak.wheel === w) {
      s.tyreCold[w] = Math.max(0, s.tyreCold[w] - s.faults.tyre_leak.psiPerKm * distKm * (1 + s.speed / 80));
    }
    const gasC = ambient + s.speed / 10;
    s.tyres[w] = clamp((s.tyreCold[w] * (273.15 + gasC)) / 303.15 + rnd(-0.15, 0.15), 0, 130);
  }

  // --- vibration ---------------------------------------------------------
  const v = s.vibration;
  const extra = Math.max(85 - e.oil_level_pct, 0) * 0.02 + (e.oil_pressure_psi < 18 ? 1.2 : 0);
  v.x = clamp(1.8 + extra * 0.4 + rnd(-0.15, 0.15), 0, 20);
  v.y = clamp(2.1 + extra * 0.4 + rnd(-0.15, 0.15), 0, 20);
  v.z = clamp(3.2 + extra * 0.8 + rnd(-0.2, 0.2), 0, 25);

  // --- functional failure / arrival -------------------------------------
  if (driving && !s.failure) {
    const minTyre = Math.min(...Object.values(s.tyres));
    let comp = null;
    if (e.engine_temp_c >= FAILURE.engine_temp_c) comp = "engine_overheat";
    else if (e.oil_pressure_psi <= FAILURE.oil_pressure_psi) comp = "oil_pressure_loss";
    else if (el.battery_voltage <= FAILURE.battery_voltage) comp = "electrical_brownout";
    else if (minTyre <= FAILURE.tyre_psi && s.speed > 40) comp = "tyre_blowout";
    if (comp) {
      const p = positionAt(route, s.km);
      s.failure = { component: comp, km: round(s.km, 1), place: zone.name || p.near, at: new Date(simMs).toISOString() };
      s.status = "BROKEN_DOWN";
      s.speed = 0;
    }
  }
  if (driving && s.km >= len) { s.status = "ARRIVED"; s.speed = 0; }

  return { zone, ambient };
}

// Diagnostic trouble codes — same thresholds as the official simulator (+ TPMS).
export function dtcs(s) {
  const codes = [];
  const e = s.engine;
  if (e.engine_temp_c >= 110 || e.coolant_temp_c >= 105) codes.push("P0217");
  if (e.oil_pressure_psi < 20) codes.push("P0524");
  if (s.electrical.battery_voltage < 11.8) codes.push("P0562");
  if (e.engine_load_pct > 60 && s.intake.intake_manifold_pressure_kpa < 80) codes.push("P0299");
  if (Math.min(...Object.values(s.tyres)) < 85) codes.push("C0750");
  return codes;
}
