// Message builders. vehicle_health and fleet_telemetry keep the OFFICIAL
// condense-data-simulator schema (v1.0) so any pipeline built for the organizers'
// data also works on ours; TripGuard extras live under extra keys.
import { positionAt, buildSegments, routeLength, round } from "./routes.js";
import { dtcs } from "./physics.js";

const r2 = (v) => round(v, 2);

export function vehicleHealthEvent(s, simMs, ctx, mode) {
  const e = s.engine;
  // sensor faults corrupt only the REPORTED reading
  const reported = { ...e };
  if (s.faults.stuck_sensor && reported[s.faults.stuck_sensor.field] !== undefined) {
    reported[s.faults.stuck_sensor.field] = s.faults.stuck_sensor.value;
  }
  const ev = {
    schema_version: "1.0",
    event_type: "vehicle_health",
    asset_id: s.truck.asset_id,
    asset_type: "heavy_vehicle",
    device_id: s.truck.device_id,
    timestamp: new Date(simMs).toISOString(),
    make_model: "Tata Signa 4825",
    odometer_km: round(s.odometer, 3),
    engine: {
      engine_rpm: r2(reported.engine_rpm),
      engine_load_pct: r2(reported.engine_load_pct),
      engine_temp_c: r2(reported.engine_temp_c),
      coolant_temp_c: r2(reported.coolant_temp_c),
      oil_pressure_psi: r2(reported.oil_pressure_psi),
      oil_temp_c: r2(reported.oil_temp_c),
      oil_level_pct: r2(reported.oil_level_pct),
    },
    cooling: { coolant_level_pct: r2(s.cooling.coolant_level_pct) },
    intake: { intake_air_temp_c: r2(s.intake.intake_air_temp_c), intake_manifold_pressure_kpa: r2(s.intake.intake_manifold_pressure_kpa) },
    electrical: { battery_voltage: r2(s.electrical.battery_voltage), alternator_voltage: r2(s.electrical.alternator_voltage) },
    transmission: { transmission_temp_c: r2(s.transmission.transmission_temp_c) },
    brakes: Object.fromEntries(Object.entries(s.brakes).map(([k, v]) => [k, r2(v)])),
    tyres: Object.fromEntries(Object.entries(s.tyres).map(([k, v]) => [k, r2(v)])),
    vibration: { x: r2(s.vibration.x), y: r2(s.vibration.y), z: r2(s.vibration.z) },
    diagnostic_trouble_codes: dtcs(s),
  };
  if (mode !== "official") {
    ev.trip_id = tripId(s);
    ev.status = s.status;
    ev.sample_mode = Date.now() < s.highResUntil ? "HIGH_RES" : "NORMAL";
    ev._sim = {
      route_id: s.route.id,
      km: round(s.km, 2),
      speed_kmh: r2(s.speed),
      grade_pct: r2(ctx.zone.grade),
      ambient_c: r2(ctx.ambient),
      zone: ctx.zone.name,
      failure: s.failure, // ground truth, for evaluation only — the pipeline must NOT use it for prediction
      ingest_wall_ts: new Date().toISOString(),
    };
  }
  return ev;
}

export function fleetTelemetryEvent(s, simMs, ctx, mode) {
  const p = positionAt(s.route, s.km);
  const ev = {
    schema_version: "1.0",
    event_type: "fleet_telemetry",
    asset_id: s.truck.asset_id,
    asset_type: "heavy_vehicle",
    device_id: s.truck.device_id,
    make_model: "Tata Signa 4825",
    timestamp: new Date(simMs).toISOString(),
    speed_kmh: r2(s.speed),
    heading_deg: r2(((p.headingDeg ?? 0) + 360) % 360),
    altitude_m: r2(600 + ctx.zone.grade * 40),
    engine_rpm: Math.round(s.engine.engine_rpm),
    engine_temp_c: r2(s.engine.engine_temp_c),
    coolant_temp_c: r2(s.engine.coolant_temp_c),
    throttle_position_pct: r2(Math.min(100, s.engine.engine_load_pct * 0.8)),
    fuel_level_pct: r2(Math.max(5, 90 - s.km * 0.08)),
    fuel_consumption_lph: r2(8 + s.engine.engine_load_pct * 0.15),
    odometer_km: round(s.odometer, 3),
    trip_distance_km: round(s.km, 3),
    ignition_on: s.status !== "IDLE",
    battery_voltage: r2(s.electrical.battery_voltage),
    ambient_temp_c: r2(ctx.ambient),
    tyre_pressure_front_psi: r2((s.tyres.front_left_psi + s.tyres.front_right_psi) / 2),
    tyre_pressure_rear_psi: r2((s.tyres.rear_left_psi + s.tyres.rear_right_psi) / 2),
    gps: { latitude: round(p.lat, 6), longitude: round(p.lon, 6), accuracy_m: r2(2 + Math.random() * 3) },
  };
  if (mode !== "official") {
    ev.trip_id = tripId(s);
    ev.route_id = s.route.id;
    ev.route_km = round(s.km, 2);
    ev.near_place = p.near;
    ev.next_place = p.next;
    ev.status = s.status;
  }
  return ev;
}

export function tripPlanEvent(s, simStartMs) {
  const departed = s.departMs ? new Date(s.departMs).toISOString() : null;
  const total = routeLength(s.route);
  const wp = s.route.waypoints;
  return {
    schema_version: "1.0",
    event_type: "trip_plan",
    trip_id: tripId(s),
    asset_id: s.truck.asset_id,
    route_id: s.route.id,
    route_name: s.route.name,
    origin: wp[0][0],
    destination: wp[wp.length - 1][0],
    cargo_t: s.truck.cargo_t,
    total_km: total,
    departed_at: departed,
    deadline: s.departMs ? new Date(s.departMs + (total / 50 + 4) * 3600000).toISOString() : null,
    status: s.status,
    story: s.truck.story,
    synthetic_profile: true,
    waypoints: wp.map(([name, lat, lon, km]) => ({ name, lat, lon, km })),
    segments: buildSegments(s.route),
  };
}

export function workshopEvent(w, simStartMs) {
  return {
    schema_version: "1.0",
    event_type: "workshop",
    ...w,
    bay_free_from: new Date(simStartMs + w.bay_free_in_min * 60000).toISOString(),
  };
}

export function tripId(s) {
  return `${s.truck.asset_id}-${s.route.id}-R${s.run || 1}`;
}
