"""TripGuard live dashboard: custom OUTPUT block on Condense (deployed with "Expose HTTPs").

in : <prefix>reference      trip_plan (route, waypoints, story)
     <prefix>dashboard_feed vehicle_state / work_order / fleet_summary / alert (from the Dispatcher)
     <prefix>commands       Adaptive Telemetry + dispatch commands (shown in the event feed)
out: HTTP on $portNumber (Condense sets it when Expose HTTPs is on)
       GET /            the live dashboard (same UI as docs/replay.html, fed live)
       GET /api/state   current fleet state as JSON
       GET /health

Reads the topics from the beginning of their retention with a fresh consumer group on every start,
so a restarted dashboard rebuilds the picture at once. Stdlib HTTP server + confluent-kafka only.
"""
from __future__ import annotations

import json
import os
import threading
import time
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from tg_kafka import DRY, Bus, log

APP = "tg-dashboard"
PORT = int(os.getenv("portNumber") or os.getenv("PORT") or 8080)
SIM_URL = os.getenv("SIM_URL", "").rstrip("/")  # simulator's Condense ingress, enables the "inject a fault" panel
HERE = os.path.dirname(os.path.abspath(__file__))
FRAME_KEYS = ("timestamp", "trip_id", "status", "route_km", "total_km", "lat", "lon", "near_place", "p_survive", "risk_level",
              "fail_km", "fail_place", "fail_component", "chain", "fail_eta", "projection", "scoreboard", "high_res",
              "speed_kmh", "options", "decision")


def run_no(trip_id: str | None) -> int:
    try:
        return int(str(trip_id).rsplit("-R", 1)[1])
    except (IndexError, ValueError):
        return 1


class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.routes, self.frames, self.warned = {}, {}, set()
        self.feed = deque(maxlen=400)
        self.feed_keys = set()
        self.summary = None
        self.updated = 0.0
        self.msgs = 0

    def add_feed(self, t, a, kind, msg):
        k = (t, a, kind, msg)
        if t and k not in self.feed_keys:
            self.feed_keys.add(k)
            self.feed.append({"t": t, "a": a, "kind": kind, "msg": msg})

    def handle(self, tp, _key, v):
        with self.lock:
            self.msgs += 1
            self.updated = time.time()
            self._handle(tp, v)

    def _handle(self, tp, v):
        a, et, ch = v.get("asset_id"), v.get("event_type"), v.get("channel")
        if tp.endswith("reference") and et == "trip_plan":
            old = self.routes.get(a)
            if old and run_no(old["trip_id"]) > run_no(v.get("trip_id")):
                return  # an older day's plan read late from history
            if not old or old["trip_id"] != v.get("trip_id"):
                self.warned.discard(a)
            self.routes[a] = {"trip_id": v.get("trip_id"), "name": v["route_name"], "wp": v["waypoints"], "story": v.get("story", ""),
                              "total": v["total_km"], "zones": [s for s in v.get("segments", []) if abs(s.get("grade_pct", 0)) >= 2]}
        elif tp.endswith("dashboard_feed") and ch == "vehicle_state":
            old = self.frames.get(a)
            if old and (run_no(old.get("trip_id")), old.get("timestamp") or "") > (run_no(v.get("trip_id")), v.get("timestamp") or ""):
                return
            self.frames[a] = {"asset_id": a, **{k: v.get(k) for k in FRAME_KEYS}}
            w = (v.get("scoreboard") or {}).get("first_warning")
            if w and (a, v.get("trip_id")) not in self.warned:
                self.warned.add((a, v.get("trip_id")))
                self.add_feed(w["timestamp"], a, "warn", f"TripGuard warning: P(finish trip) {w['p_survive']:.0%}, likely failure at "
                                                         f"{w.get('predicted_place')} (km {w.get('predicted_fail_km')})")
        elif tp.endswith("dashboard_feed") and ch == "work_order":
            st = v.get("status")
            saving = v.get("saving_vs_continue_inr") or 0
            msg = {"ISSUED": f"{v['work_order_id']} issued: {v.get('label')}, saves ₹{saving:,.0f} vs continuing",
                   "IN_PROGRESS": f"{v['work_order_id']}: truck reached {v.get('workshop')}, repair in progress",
                   "COMPLETED": f"{v['work_order_id']} completed: repaired at {v.get('workshop')} and back on the road, breakdown avoided ✅",
                   "FAILED_BEFORE_SERVICE": f"{v['work_order_id']}: truck failed before reaching the workshop"}.get(st, str(st))
            self.add_feed(v.get("timestamp"), a, "wo", msg)
        elif tp.endswith("dashboard_feed") and ch == "fleet_summary":
            if not self.summary or (v.get("timestamp") or "") >= (self.summary.get("timestamp") or ""):
                self.summary = {k: v.get(k) for k in ("timestamp", "work_orders", "saved_inr", "breakdowns_avoided", "broken_down",
                                                      "in_service", "avg_lead_km", "at_risk", "trucks")}
        elif tp.endswith("dashboard_feed") and ch == "alert":
            if v.get("event_type") == "sensor_fault":
                self.add_feed(v.get("timestamp"), a, "sensor", f"{v.get('part')}: {v.get('kind')}, {v.get('recommendation')}")
            else:
                self.add_feed(v.get("timestamp"), a, "dtc", f"Fault code {v.get('dtc')}: {v.get('description')} (today's system alerts now)")
        elif tp.endswith("commands"):
            t = (self.frames.get(a) or {}).get("timestamp")
            if v.get("mode"):
                self.add_feed(t, a, "cmd", f"Adaptive Telemetry → {v['mode']} ({v.get('reason', '')})")
            elif v.get("action"):
                self.add_feed(t, a, "cmd", f"Command sent to truck: {v['action']} → {v.get('workshop') or v.get('relief_truck')}")

    def snapshot(self) -> dict:
        with self.lock:
            feed = sorted(self.feed, key=lambda e: e["t"])[-120:]
            return {"routes": self.routes, "frames": list(self.frames.values()), "feed": feed, "truths": {},
                    "summaries": [self.summary] if self.summary else [],
                    "live": {"updated": self.updated, "messages": self.msgs, "sim_url": SIM_URL}}


STATE = State()
PAGE = open(os.path.join(HERE, "index.html"), encoding="utf-8").read()


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body: bytes, ctype: str):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        path = self.path.split("?")[0]
        if path in ("/", "/index.html"):
            return self._send(200, PAGE.encode(), "text/html; charset=utf-8")
        if path == "/api/state":
            return self._send(200, json.dumps(STATE.snapshot(), separators=(",", ":")).encode(), "application/json")
        if path == "/health":
            return self._send(200, json.dumps({"ok": True, "messages": STATE.msgs}).encode(), "application/json")
        self._send(404, b'{"error":"routes: /, /api/state, /health"}', "application/json")

    def log_message(self, *_):  # keep Condense logs readable
        pass


def main():
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log(APP, f"dashboard on :{PORT} sim_url={SIM_URL or '-'}")
    # fresh group each start + earliest offset = replay the retained window (30 min) to rebuild state
    bus = Bus(APP, ["reference", "dashboard_feed", "commands"], group_suffix=f"{APP}-{uuid.uuid4().hex[:8]}", from_beginning=True)
    bus.run(STATE.handle, idle_every_s=30)
    if DRY:  # offline: keep serving the final state
        log(APP, f"stream ended, serving {STATE.msgs} messages on :{PORT}")
        threading.Event().wait()


if __name__ == "__main__":
    main()
