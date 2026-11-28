"""TripGuard Dispatcher — custom TRANSFORM on Condense (replaces the Split utility).

in : <prefix>decisions (trip_risk with options/decision), <prefix>alerts (sensor faults, baseline DTC alerts)
out: <prefix>commands       — DIVERT / SWAP actions sent to the vehicle side (closed loop, L4)
     <prefix>dashboard_feed — ONE topic (10-topic cap) carrying everything the dashboard needs, routed by `channel`:
       vehicle_state  latest state per truck (risk, position, prediction, options)  — "Last Known State"
       work_order     issued once when a DIVERT/SWAP decision is stable
       critical       truck entered CRITICAL risk / broke down
       watchlist      truck entered WATCH/HIGH risk
       alert          sensor fault or conventional DTC alert (forwarded)
       fleet_summary  scoreboard + ₹ saved, every few seconds
This topic is bridged to NATS by the Library "Apache Kafka to NATS" connector, then stored by "NATS to MongoDB".
"""
from __future__ import annotations

import os
import time
from collections import defaultdict

from tg_kafka import Bus, log

APP = "tg-dispatcher"
OUT = "dashboard_feed"
STABLE_N = 2  # same recommended action N times in a row before a work order is issued
ACT = os.getenv("ACT_ON_DECISIONS", "1") == "1"  # 0 = advise only (what-if mode)
REPAIR_HOURS = float(os.getenv("REPAIR_HOURS", "2.5"))


class Dispatcher:
    def __init__(self, bus: Bus):
        self.bus = bus
        self.cur_trip = {}
        self.last = {}
        self.level = {}
        self.streak = defaultdict(int)
        self.prev_action = {}
        self.wo = {}  # asset -> issued work order
        self.wo_seq = 1040
        self.last_summary = 0.0

    def emit(self, channel, asset, payload):
        self.bus.send(OUT, asset, {"schema_version": "1.0", "channel": channel, "asset_id": asset,
                                   "timestamp": payload.get("timestamp"), "emitted_at": time.time(), **payload})

    def handle(self, topic, key, ev):
        if topic.endswith("alerts"):
            if ev.get("status") == "OPEN":
                self.emit("alert", ev["asset_id"], {k: ev.get(k) for k in ("timestamp", "event_type", "rule", "dtc", "description", "field", "kind", "part",
                                                                            "recommendation", "est_cost_inr", "route_km", "trip_id")})
            return
        if ev.get("event_type") != "trip_risk":
            return
        a = ev["asset_id"]
        if ev.get("trip_id") and self.cur_trip.get(a) != ev.get("trip_id"):
            self.cur_trip[a] = ev.get("trip_id")
            self.wo.pop(a, None); self.level.pop(a, None); self.streak.pop(a, None); self.prev_action.pop(a, None)
        self.last[a] = ev
        dec = ev.get("decision") or {}
        state = {k: ev.get(k) for k in ("timestamp", "trip_id", "status", "route_id", "route_name", "origin", "destination", "route_km", "total_km",
                                        "remaining_km", "lat", "lon", "near_place", "speed_kmh", "p_survive", "risk_level", "fail_km", "fail_place",
                                        "fail_component", "chain", "fail_eta", "projection", "options", "decision", "scoreboard", "high_res", "components")}
        self.emit("vehicle_state", a, state)

        # risk transitions -> watchlist / critical
        lvl = "BROKEN_DOWN" if ev.get("status") == "BROKEN_DOWN" else ev.get("risk_level")
        if lvl != self.level.get(a):
            if lvl in ("CRITICAL", "BROKEN_DOWN"):
                self.emit("critical", a, {"timestamp": ev["timestamp"], "level": lvl, "p_survive": ev.get("p_survive"), "fail_place": ev.get("fail_place"),
                                          "route_km": ev.get("route_km"), "recommended": dec.get("label")})
            elif lvl in ("WATCH", "HIGH"):
                self.emit("watchlist", a, {"timestamp": ev["timestamp"], "level": lvl, "p_survive": ev.get("p_survive"), "fail_place": ev.get("fail_place"),
                                           "route_km": ev.get("route_km")})
            self.level[a] = lvl

        # stable DIVERT/SWAP decision -> work order (once per trip)
        act = dec.get("action")
        self.streak[a] = self.streak[a] + 1 if act and act == self.prev_action.get(a) else (1 if act else 0)
        self.prev_action[a] = act
        if act in ("DIVERT", "SWAP") and self.streak[a] >= STABLE_N and a not in self.wo and ev.get("status") == "DRIVING":
            self.wo_seq += 1
            wo = {"timestamp": ev["timestamp"], "work_order_id": f"WO-{self.wo_seq}", "action": act, "label": dec.get("label"),
                  "workshop": dec.get("workshop"), "workshop_id": dec.get("workshop_id"), "workshop_km": dec.get("workshop_km"),
                  "part": dec.get("part"), "part_in_stock": dec.get("part_in_stock"), "relief_truck": dec.get("relief_truck"),
                  "est_repair_inr": dec.get("repair_now_inr"), "expected_cost_inr": dec.get("expected_cost_inr"),
                  "saving_vs_continue_inr": dec.get("saving_vs_continue_inr"), "issued_at_km": ev.get("route_km"),
                  "reason": f"P(finish trip) {ev.get('p_survive', 0):.0%}; likely {ev.get('fail_component')} at {ev.get('fail_place')}",
                  "status": "ISSUED"}
            self.wo[a] = wo
            self.emit("work_order", a, wo)
            log(APP, f"{wo['work_order_id']} {a} {act}: {dec.get('label')} saves ₹{dec.get('saving_vs_continue_inr')}")
            if ACT:
                self.act(a, wo, ev)

        # work-order lifecycle follows the truck: ISSUED -> IN_PROGRESS (at workshop) -> COMPLETED (back on the road)
        wo = self.wo.get(a)
        if wo:
            st = ev.get("status")
            nxt = None
            if wo["status"] == "ISSUED" and st == "AT_WORKSHOP":
                nxt = "IN_PROGRESS"
            elif wo["status"] == "IN_PROGRESS" and st in ("DRIVING", "ARRIVED"):
                nxt = "COMPLETED"
            elif wo["status"] in ("ISSUED", "IN_PROGRESS") and st == "BROKEN_DOWN":
                nxt = "FAILED_BEFORE_SERVICE"
            if nxt:
                wo.update(status=nxt, timestamp=ev["timestamp"], at_km=ev.get("route_km"),
                          breakdown_avoided=(nxt == "COMPLETED"))
                self.emit("work_order", a, dict(wo))
                log(APP, f"{wo['work_order_id']} {a} -> {nxt}")

        if time.time() - self.last_summary > 3:
            self.summary(ev["timestamp"])

    def act(self, a, wo, ev):
        """Send the decision to the vehicle side (commands topic). Never touches real vehicles:
        in this sandbox the receiver is our simulator; in production this would be a dispatcher/driver app."""
        cmd = {"event_type": "dispatch_command", "asset_id": a, "action": wo["action"], "work_order_id": wo["work_order_id"],
               "issued_at": time.time()}
        if wo["action"] == "DIVERT":
            cmd.update(stop_km=wo["workshop_km"], workshop=wo["workshop"], part=wo["part"], repair_hours=REPAIR_HOURS)
        elif wo["action"] == "SWAP":
            cmd.update(relief_truck=wo.get("relief_truck"), cargo_t=ev.get("cargo_t") or 20, part=wo["part"],
                       stop_km=min(float(ev.get("route_km") or 0) + 15, float(ev.get("total_km") or 1e9)), repair_hours=REPAIR_HOURS)
        self.bus.send("commands", a, cmd)
        log(APP, f"command -> {a}: {wo['action']}")

    def summary(self, ts):
        self.last_summary = time.time()
        trucks = list(self.last.values())
        saved = sum((w.get("saving_vs_continue_inr") or 0) for w in self.wo.values())
        leads = [(t.get("scoreboard") or {}).get("lead_km") for t in trucks]
        leads = [x for x in leads if x is not None]
        self.emit("fleet_summary", "FLEET", {
            "timestamp": ts, "trucks": len(trucks),
            "at_risk": sum(1 for t in trucks if t.get("risk_level") in ("HIGH", "CRITICAL") and t.get("status") == "DRIVING"),
            "broken_down": sum(1 for t in trucks if t.get("status") == "BROKEN_DOWN"),
            "work_orders": len(self.wo), "saved_inr": saved,
            "breakdowns_avoided": sum(1 for w in self.wo.values() if w.get("breakdown_avoided")),
            "in_service": sum(1 for t in trucks if t.get("status") == "AT_WORKSHOP"),
            "avg_lead_km": round(sum(leads) / len(leads), 1) if leads else None,
            "high_res_trucks": [t["asset_id"] for t in trucks if t.get("high_res")],
        })


def main():
    bus = Bus(APP, ["decisions", "alerts"])  # writes dashboard_feed + commands
    d = Dispatcher(bus)
    bus.run(d.handle)


if __name__ == "__main__":
    main()
