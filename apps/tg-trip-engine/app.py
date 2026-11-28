"""TripGuard Trip Survival Engine — custom TRANSFORM on Condense (stateful, long-lived).

in : <prefix>component_state  (wear rates per part, from tg-wear-estimator)
     <prefix>fleet_telemetry  (GPS, speed — joined here by asset_id: replaces the Merge utility)
     <prefix>reference        (trip plans with route segments; workshops)
     <prefix>alerts           (baseline DTC alerts + sensor faults — for the scoreboard)
out: <prefix>decisions        (event_type=trip_risk: P(survive), failure point, chain, projection, scoreboard)
     <prefix>commands         (Adaptive Telemetry: HIGH_RES / NORMAL per truck)

L2: route-ahead Monte Carlo. L3 adds the ₹ decision; L4 the re-planner.
"""
from __future__ import annotations

import os
import time
from collections import defaultdict
from datetime import datetime, timezone

import numpy as np

from tg_kafka import Bus, log
from decide import COSTS, evaluate
from twin import TwinInput, simulate

APP = "tg-trip-engine"
IN = ["component_state", "fleet_telemetry", "reference", "alerts"]
OUT_DEC, OUT_CMD = "decisions", "commands"
N_SAMPLES = int(os.getenv("MC_SAMPLES", "300"))
RUN_EVERY_SIM_S = float(os.getenv("RUN_EVERY_SIM_S", "400"))
WARN_P = float(os.getenv("WARN_P_SURVIVE", "0.6"))
HIGHRES_P = float(os.getenv("HIGHRES_BELOW_P", "0.85"))
DECIDE_BELOW_P = float(os.getenv("DECIDE_BELOW_P", "0.8"))


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def iso(t):
    return datetime.fromtimestamp(t, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def seg_at(segments, km):
    for s in segments:
        if s["km_start"] <= km < s["km_end"]:
            return s
    return segments[-1] if segments else {"grade_pct": 0, "ambient_c": 30, "speed_kmh": 60, "name": "?"}


class Engine:
    def __init__(self, bus: Bus):
        self.bus = bus
        self.cur_trip = {}
        self.trip = {}
        self.workshops = {}
        self.gps = {}
        self.offset = defaultdict(float)
        self.last_run = {}
        self.highres = defaultdict(bool)
        self.score = defaultdict(lambda: {"first_warning": None, "baseline_alert": None, "failure": None, "sensor_faults": []})
        self.rng = np.random.default_rng(int(os.getenv("SEED", "0")) or None)

    # ---------------------------------------------------------------- inputs
    def handle(self, topic, key, ev):
        et = ev.get("event_type")
        if topic.endswith("reference"):
            if et == "trip_plan":
                self.trip[ev["asset_id"]] = ev
            elif et == "workshop":
                self.workshops[ev["workshop_id"]] = ev
        elif topic.endswith("fleet_telemetry"):
            self.gps[ev["asset_id"]] = ev
        elif topic.endswith("alerts"):
            sc = self.score[ev["asset_id"]]
            if et == "baseline_alert" and ev.get("status") == "OPEN" and not sc["baseline_alert"]:
                sc["baseline_alert"] = {"timestamp": ev["timestamp"], "route_km": ev.get("route_km"), "rule": ev.get("rule"), "dtc": ev.get("dtc")}
            elif et == "sensor_fault" and ev.get("status") == "OPEN":
                sc["sensor_faults"].append({"timestamp": ev["timestamp"], "field": ev["field"], "kind": ev["kind"], "part": ev.get("part")})
        elif topic.endswith("component_state"):
            self.on_state(ev)

    # ------------------------------------------------------ thermal offset
    def learn_offset(self, a, cs, plan):
        T, load = cs.get("engine_temp_c"), cs.get("engine_load_pct")
        if T is None or load is None or cs.get("status") != "DRIVING":
            return
        seg = seg_at(plan["segments"], cs.get("route_km") or 0)
        t = ts(cs["timestamp"])
        hour = ((t / 3600) + 5.5) % 24
        amb = seg.get("ambient_c", 30) + 6 * np.sin((hour - 9) / 24 * 2 * np.pi)
        lvl = (cs["components"].get("cooling") or {}).get("value", 95) or 95
        cap = 1.0 if lvl >= 75 else max(0.0, 1 - (75 - lvl) / 30)
        model = 86 + 0.12 * (load - 40) + 1.2 * max(seg.get("grade_pct", 0), 0) + 0.35 * (amb - 30) + (1 - cap) * 45
        self.offset[a] = 0.9 * self.offset[a] + 0.1 * float(np.clip(T - model, -8, 8))

    # ------------------------------------------------------------ main step
    def on_state(self, cs):
        a = cs["asset_id"]
        if cs.get("trip_id") and self.cur_trip.get(a) != cs.get("trip_id"):
            self.cur_trip[a] = cs.get("trip_id")
            self.score.pop(a, None); self.last_run.pop(a, None); self.offset.pop(a, None); self.highres.pop(a, None)
        plan = self.trip.get(a)
        if not plan:
            return
        self.learn_offset(a, cs, plan)
        sc = self.score[a]
        status = cs.get("status")
        if status == "BROKEN_DOWN" and not sc["failure"]:
            sc["failure"] = {"timestamp": cs["timestamp"], "route_km": cs.get("route_km")}
        t = ts(cs["timestamp"])
        if t - self.last_run.get(a, 0) < RUN_EVERY_SIM_S and status == "DRIVING":
            return
        self.last_run[a] = t
        pos = cs.get("route_km") or 0.0
        comps = cs.get("components") or {}

        def val(c, k="value_fit"):
            s = comps.get(c) or {}
            return s.get(k, s.get("value"))

        def rate(c):
            # only project wear the estimator has confirmed (statistically significant); noise is not a trend
            s = comps.get(c) or {}
            if not s.get("degrading"):
                return (0.0, 0.0)
            return (s.get("rate_per_unit") or 0.0, s.get("rate_se") or 0.0)

        g = self.gps.get(a, {})
        lat, lon = (g.get("gps") or {}).get("latitude"), (g.get("gps") or {}).get("longitude")
        options, decision = [], None
        if status == "DRIVING":
            segs = [s for s in plan["segments"] if s["km_end"] > pos]
            T0 = cs.get("engine_temp_c") or 90.0
            tin = TwinInput(
                pos_km=pos, sim_time_s=t, segments=segs, cargo_t=plan.get("cargo_t") or 20,
                coolant_level=val("cooling") or 95, engine_temp=T0, oil_index=val("lubrication"),
                alternator_v=val("charging"), battery_v=val("battery"), min_tyre=val("tyres"),
                rates={c: rate(c) for c in ("cooling", "lubrication", "charging", "tyres")},
                thermal_offset=self.offset[a], total_km=plan.get("total_km", 0), lat=lat, lon=lon)
            res = simulate(tin, n=N_SAMPLES, rng=self.rng)
            p = res.p_survive
            if p < DECIDE_BELOW_P and res.fail_component:
                idle = [{"asset_id": x, "lat": (gg.get("gps") or {}).get("latitude"), "lon": (gg.get("gps") or {}).get("longitude")}
                        for x, gg in self.gps.items() if x != a and gg.get("status") == "IDLE" and (gg.get("gps") or {}).get("latitude")]
                options, decision = evaluate(tin, res, plan, self.workshops, idle, t, self.rng)
        else:
            res = None
            p = 0.0 if status == "BROKEN_DOWN" else 1.0

        if p < WARN_P and not sc["first_warning"] and status == "DRIVING":
            sc["first_warning"] = {"timestamp": cs["timestamp"], "route_km": pos, "p_survive": round(p, 3),
                                   "predicted_fail_km": res.fail_km[1] if res and res.fail_km else None,
                                   "predicted_place": res.fail_place if res else None}
            deg = [c for c, s in comps.items() if (s or {}).get("degrading")]
            log(APP, f"WARNING {a} @ {pos:.0f} km: P(survive)={p:.2f}, likely {res.fail_component} at {res.fail_place} km {res.fail_km} degrading={deg}")
        self.adaptive_telemetry(a, p, status)

        out = {
            "schema_version": "1.0", "event_type": "trip_risk", "asset_id": a, "trip_id": plan.get("trip_id"),
            "timestamp": cs["timestamp"], "status": status, "route_id": plan.get("route_id"), "route_name": plan.get("route_name"),
            "origin": plan.get("origin"), "destination": plan.get("destination"), "cargo_t": plan.get("cargo_t"),
            "route_km": round(pos, 1), "total_km": plan.get("total_km"), "remaining_km": round(max(plan.get("total_km", 0) - pos, 0), 1),
            "lat": (g.get("gps") or {}).get("latitude"), "lon": (g.get("gps") or {}).get("longitude"),
            "near_place": g.get("near_place"), "speed_kmh": g.get("speed_kmh"),
            "p_survive": round(p, 3),
            "risk_level": "CRITICAL" if p < 0.3 else "HIGH" if p < WARN_P else "WATCH" if p < 0.9 else "OK",
            "fail_km": res.fail_km if res else [], "fail_place": res.fail_place if res else None,
            "fail_component": res.fail_component if res else None, "chain": res.chain if res else [],
            "fail_eta": iso(res.fail_eta_s) if res and res.fail_eta_s else None,
            "projection": res.projection if res else [],
            "components": {c: {k: v for k, v in (s or {}).items() if k in ("value", "threshold", "unit", "part", "rate_per_unit", "degrading", "km_to_threshold", "status")} for c, s in comps.items()},
            "thermal_offset_c": round(self.offset[a], 2), "high_res": self.highres[a],
            "scoreboard": self._score_view(sc),
            "options": options, "decision": decision,
            "model": {"type": "route-ahead Monte Carlo digital twin", "samples": N_SAMPLES},
        }
        if decision:
            sc["savings"] = decision.get("saving_vs_continue_inr", 0)
        self.bus.send(OUT_DEC, a, out)

    def _score_view(self, sc):
        v = {k: sc[k] for k in ("first_warning", "baseline_alert", "failure")}
        v["sensor_faults"] = sc["sensor_faults"][-3:]
        fw, ba = sc["first_warning"], sc["baseline_alert"]
        if fw and ba:
            v["lead_min"] = round((ts(ba["timestamp"]) - ts(fw["timestamp"])) / 60, 1)
            v["lead_km"] = round((ba.get("route_km") or 0) - (fw.get("route_km") or 0), 1)
        elif fw and not ba:
            v["lead_note"] = "warned; no DTC yet"
        return v

    def adaptive_telemetry(self, a, p, status):
        want = status == "DRIVING" and p < HIGHRES_P
        if want and not self.highres[a]:
            self.bus.send(OUT_CMD, a, {"event_type": "collection_command", "asset_id": a, "mode": "HIGH_RES", "ttl_s": 900,
                                       "signals": ["engine", "cooling", "electrical", "tyres"], "reason": f"P(survive)={p:.2f}", "issued_at": time.time()})
            self.highres[a] = True
        elif not want and self.highres[a] and (p > 0.95 or status != "DRIVING"):
            self.bus.send(OUT_CMD, a, {"event_type": "collection_command", "asset_id": a, "mode": "NORMAL", "reason": "risk cleared", "issued_at": time.time()})
            self.highres[a] = False


def main():
    bus = Bus(APP, IN)
    e = Engine(bus)
    bus.run(e.handle)


if __name__ == "__main__":
    main()
