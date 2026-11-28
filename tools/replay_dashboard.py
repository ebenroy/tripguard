"""Build a self-contained HTML replay of a captured TripGuard run (no Kafka/Condense needed).

  python tools/replay_dashboard.py out.jsonl docs/replay.html

Shows: fleet map with live risk colours, per-truck P(survive), the failure chain and predicted
failure point, the health projection along the road ahead, the Beat-the-DTC scoreboard and an
event feed — exactly what the pipeline computes, replayed on a time slider.
This is a preview of the real dashboard, which will read the same data live from Condense.
"""
import json
import sys

src, dst = sys.argv[1], sys.argv[2]
routes, frames, feed, truths, summaries = {}, [], [], {}, []
for line in open(src, encoding="utf-8"):
    if not line.startswith("{"):
        continue
    m = json.loads(line)
    tp, v = m["topic"], m["value"]
    et = v.get("event_type")
    if tp.endswith("reference") and et == "trip_plan":
        routes[v["asset_id"]] = {"name": v["route_name"], "wp": v["waypoints"], "story": v.get("story", ""), "total": v["total_km"],
                                 "zones": [s for s in v["segments"] if abs(s["grade_pct"]) >= 2]}
    elif tp.endswith("decisions") and et == "trip_risk":
        frames.append({k: v.get(k) for k in ("asset_id", "timestamp", "status", "route_km", "total_km", "lat", "lon", "near_place",
                                             "p_survive", "risk_level", "fail_km", "fail_place", "fail_component", "chain", "fail_eta",
                                             "projection", "scoreboard", "high_res", "speed_kmh", "options", "decision")})
    elif tp.endswith("alerts") and v.get("status") == "OPEN":
        if et == "sensor_fault":
            feed.append({"t": v["timestamp"], "a": v["asset_id"], "kind": "sensor", "msg": f"{v['part']}: {v['kind']} — {v['recommendation']}"})
        else:
            feed.append({"t": v["timestamp"], "a": v["asset_id"], "kind": "dtc", "msg": f"Fault code {v['dtc']} — {v['description']} (today's system alerts now)"})
    elif tp.endswith("dashboard_feed") and v.get("channel") == "work_order":
        st = v.get("status")
        msg = {"ISSUED": f"{v['work_order_id']} issued: {v['label']} — saves ₹{v.get('saving_vs_continue_inr', 0):,} vs continuing",
               "IN_PROGRESS": f"{v['work_order_id']}: truck reached {v.get('workshop')} — repair in progress",
               "COMPLETED": f"{v['work_order_id']} completed: repaired at {v.get('workshop')}, back on the road — breakdown avoided ✅",
               "FAILED_BEFORE_SERVICE": f"{v['work_order_id']}: truck failed before reaching the workshop"}.get(st, st)
        feed.append({"t": v["timestamp"], "a": v["asset_id"], "kind": "wo", "msg": msg})
    elif tp.endswith("dashboard_feed") and v.get("channel") == "fleet_summary":
        summaries.append({k: v.get(k) for k in ("timestamp", "work_orders", "saved_inr", "breakdowns_avoided", "broken_down", "in_service", "avg_lead_km")})
    elif tp.endswith("commands"):
        if v.get("mode"):
            feed.append({"t": None, "a": v["asset_id"], "kind": "cmd", "msg": f"Adaptive Telemetry → {v['mode']} ({v.get('reason','')})"})
        elif v.get("action"):
            feed.append({"t": None, "a": v["asset_id"], "kind": "cmd", "msg": f"Command sent to truck: {v['action']} → {v.get('workshop') or v.get('relief_truck')}"})
    elif tp.endswith("vehicle_health"):
        f = (v.get("_sim") or {}).get("failure")
        if f and v["asset_id"] not in truths:
            truths[v["asset_id"]] = f

# attach times to command feed entries from the nearest decision
last_t = {}
for fr in frames:
    last_t[fr["asset_id"]] = fr["timestamp"]
for e in feed:
    if e["t"] is None:
        e["t"] = last_t.get(e["a"])
seen = set()
for fr in frames:
    w = (fr.get("scoreboard") or {}).get("first_warning")
    if w and fr["asset_id"] not in seen:
        seen.add(fr["asset_id"])
        feed.append({"t": w["timestamp"], "a": fr["asset_id"], "kind": "warn",
                     "msg": f"TripGuard warning: P(finish trip) {w['p_survive']:.0%} — likely failure at {w.get('predicted_place')} (km {w.get('predicted_fail_km')})"})
feed = [e for e in feed if e["t"]]
feed.sort(key=lambda e: e["t"])

data = json.dumps({"routes": routes, "frames": frames, "feed": feed, "truths": truths, "summaries": summaries}, separators=(",", ":"))
html = open(__file__.replace("replay_dashboard.py", "replay_template.html"), encoding="utf-8").read().replace("/*__DATA__*/null", data)
open(dst, "w", encoding="utf-8").write(html)
print(f"wrote {dst}: {len(frames)} frames, {len(feed)} feed events, {len(routes)} routes, {len(data)//1024} KB")
