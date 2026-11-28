"""TripGuard Signal Guard — custom TRANSFORM on Condense.

in : <prefix>vehicle_health
out: <prefix>health_clean   (same event + "quality" block)
     <prefix>alerts         (event_type=sensor_fault: opened once per episode and cleared later)

Separates "the SENSOR is broken" from "the COMPONENT is failing":
  OUT_OF_RANGE      physically impossible value
  IMPOSSIBLE_JUMP   change faster than physics allows between two samples
  STUCK             reading frozen while the engine's operating point keeps changing
  INCONSISTENT      two sensors that must agree (engine vs coolant temp) disagree badly
Also de-duplicates and flags late (out-of-order) events from devices that buffered offline.
"""
from __future__ import annotations

import os
from collections import defaultdict, deque
from datetime import datetime

from tg_kafka import Bus, log

APP = "tg-signal-guard"
IN_T, CLEAN_T, FAULT_T = "vehicle_health", "health_clean", "alerts"  # alerts = sensor_fault + baseline_alert events
STUCK_N = int(os.getenv("STUCK_N", "6"))

# (group, field): (min, max, max_change_per_min, part, est_cost_inr)
FIELDS = {
    ("engine", "engine_temp_c"): (40, 135, 6.0, "engine temperature sensor", 1800),
    ("engine", "coolant_temp_c"): (40, 130, 6.0, "ECT (coolant temperature) sensor", 1800),
    ("engine", "oil_pressure_psi"): (0, 80, 15.0, "oil pressure sender", 1500),
    ("engine", "oil_temp_c"): (40, 150, 6.0, "oil temperature sensor", 1500),
    ("electrical", "battery_voltage"): (8, 16, 1.5, "battery voltage sense line", 1200),
    ("cooling", "coolant_level_pct"): (0, 100, 5.0, "coolant level sensor", 1600),
    ("tyres", "front_left_psi"): (0, 130, 20.0, "TPMS sensor", 2500),
    ("tyres", "front_right_psi"): (0, 130, 20.0, "TPMS sensor", 2500),
    ("tyres", "rear_left_psi"): (0, 130, 20.0, "TPMS sensor", 2500),
    ("tyres", "rear_right_psi"): (0, 130, 20.0, "TPMS sensor", 2500),
}
# fields we check for "stuck" (they always move a little in a running engine)
STUCK_FIELDS = {("engine", "coolant_temp_c"), ("engine", "engine_temp_c"), ("engine", "oil_temp_c"), ("engine", "oil_pressure_psi")}


def ts(ev) -> float:
    return datetime.fromisoformat(ev["timestamp"].replace("Z", "+00:00")).timestamp()


class Guard:
    def __init__(self, bus: Bus):
        self.bus = bus
        self.cur_trip = {}
        self.hist = defaultdict(lambda: deque(maxlen=STUCK_N))  # (asset, field) -> [(t, value, load)]
        self.last_t = {}  # asset -> last event time
        self.seen = defaultdict(lambda: deque(maxlen=300))
        self.open = {}  # (asset, field) -> fault event currently open
        self.ok_streak = defaultdict(int)

    def handle(self, _topic, key, ev):
        if ev.get("event_type") not in (None, "vehicle_health"):
            return
        asset = ev["asset_id"]
        if ev.get("trip_id") and self.cur_trip.get(asset) != ev.get("trip_id"):  # new trip / new day: start clean
            self.cur_trip[asset] = ev.get("trip_id")
            for k in [k for k in self.hist if k[0] == asset]: del self.hist[k]
            for k in [k for k in self.open if k[0] == asset]: del self.open[k]
            self.last_t.pop(asset, None)
        t = ts(ev)
        if t in self.seen[asset]:
            return  # exact duplicate (device re-sent) — drop
        self.seen[asset].append(t)
        late = asset in self.last_t and t < self.last_t[asset]
        self.last_t[asset] = max(t, self.last_t.get(asset, t))

        load = ev.get("engine", {}).get("engine_load_pct", 0) or 0
        running = ev.get("status", "DRIVING") in ("DRIVING",) and load > 15
        suspect, findings = [], []

        for (grp, f), (lo, hi, max_rate, part, cost) in FIELDS.items():
            v = (ev.get(grp) or {}).get(f)
            if v is None:
                continue
            h = self.hist[(asset, f)]
            kind, evidence = None, {}
            if not (lo <= v <= hi):
                kind, evidence = "OUT_OF_RANGE", {"value": v, "allowed": [lo, hi]}
            elif h and not late:
                pt, pv, _ = h[-1]
                dt_min = max((t - pt) / 60.0, 0.5)
                if abs(v - pv) / dt_min > max_rate * 3 and abs(v - pv) > 8:
                    kind, evidence = "IMPOSSIBLE_JUMP", {"from": pv, "to": v, "minutes": round(dt_min, 1)}
            if not late:
                h.append((t, v, load))
            if kind is None and running and (grp, f) in STUCK_FIELDS and len(h) == STUCK_N:
                vals = [x[1] for x in h]
                loads = [x[2] for x in h]
                if max(vals) - min(vals) < 0.05 and max(loads) - min(loads) > 8:
                    kind, evidence = "STUCK", {"value": vals[-1], "samples": STUCK_N,
                                               "engine_load_range": [round(min(loads), 1), round(max(loads), 1)]}
            if kind is None and f == "coolant_temp_c" and running:
                et = ev["engine"].get("engine_temp_c")
                if et is not None and abs(v - (et - 6)) > 18:
                    kind, evidence = "INCONSISTENT", {"coolant_temp_c": v, "engine_temp_c": et}
            if kind:
                suspect.append(f)
                findings.append((f, kind, evidence, part, cost))

        for f, kind, evidence, part, cost in findings:
            self.ok_streak[(asset, f)] = 0
            if (asset, f) not in self.open:
                fe = {
                    "schema_version": "1.0", "event_type": "sensor_fault", "status": "OPEN",
                    "asset_id": asset, "trip_id": ev.get("trip_id"), "timestamp": ev["timestamp"],
                    "field": f, "kind": kind, "evidence": evidence,
                    "diagnosis": f"{part} fault suspected — reading is not physically plausible; component itself is NOT assumed failing",
                    "recommendation": f"Inspect/replace {part}; exclude {f} from prediction until fixed",
                    "part": part, "est_cost_inr": cost,
                }
                self.open[(asset, f)] = fe
                self.bus.send(FAULT_T, asset, fe)
                log(APP, f"OPEN {asset} {f} {kind}")
        for (a, f) in list(self.open):
            if a == asset and f not in suspect and running:  # only a running engine can prove the sensor healthy
                h = self.hist[(a, f)]
                if len(h) == STUCK_N and max(x[1] for x in h) - min(x[1] for x in h) < 0.05:
                    continue  # still frozen
                self.ok_streak[(a, f)] += 1
                if self.ok_streak[(a, f)] >= STUCK_N:
                    closed = dict(self.open.pop((a, f)), status="CLEARED", timestamp=ev["timestamp"])
                    self.bus.send(FAULT_T, asset, closed)
                    log(APP, f"CLEARED {asset} {f}")

        # sensors already under an open fault stay suspect until cleared
        suspect = sorted(set(suspect) | {f for (a, f) in self.open if a == asset})
        ev["quality"] = {"ok": not suspect, "suspect_fields": suspect, "late": late, "checked_by": APP}
        self.bus.send(CLEAN_T, asset, ev)


def main():
    bus = Bus(APP, [IN_T], from_beginning=os.getenv("FROM_BEGINNING") == "1")
    g = Guard(bus)
    bus.run(g.handle)


if __name__ == "__main__":
    main()
