"""Beat-the-DTC evaluation: reads a captured stream (JSON lines {"topic","key","value"}) and reports,
per truck: L1 trend warning, L2 trip-survival warning, first baseline DTC alert, and actual failure.

Usage:  python tools/evaluate.py out.jsonl
Ground truth comes from the simulator's _sim.failure field — used here ONLY for scoring.
"""
import json
import sys
sys.stdout.reconfigure(encoding="utf-8")
from datetime import datetime


def t(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def fmt(x, key="route_km"):
    return f"@{(x.get(key) or 0):.0f}km {x['timestamp'][11:16]}" if x else "—"


def lead(w, b):
    if not w:
        return ""
    if not b:
        return "DTC never fired"
    return f"+{(t(b['timestamp']) - t(w['timestamp'])).total_seconds() / 60:.0f}min/{(b.get('route_km') or 0) - (w.get('route_km') or 0):.0f}km"


def main(path):
    l1, l2, base, fail, trucks, pred, wo = {}, {}, {}, {}, set(), {}, {}
    for line in open(path, encoding="utf-8"):
        if not line.startswith("{"):
            continue
        m = json.loads(line)
        tp, v = m["topic"], m["value"]
        a = v.get("asset_id")
        if tp.endswith("vehicle_health"):
            trucks.add(a)
            s = v.get("_sim") or {}
            if s.get("failure") and a not in fail:
                fail[a] = s["failure"]
        elif tp.endswith("alerts") and v.get("event_type") == "baseline_alert" and v["status"] == "OPEN":
            base.setdefault(a, v)
        elif tp.endswith("component_state"):
            for comp, st in (v.get("components") or {}).items():
                fw = st.get("first_warning")
                if fw and (a not in l1 or t(fw["timestamp"]) < t(l1[a]["timestamp"])):
                    l1[a] = fw
        elif tp.endswith("dashboard_feed") and v.get("channel") == "work_order":
            wo[a] = v
        elif tp.endswith("decisions") and v.get("event_type") == "trip_risk":
            fw = (v.get("scoreboard") or {}).get("first_warning")
            if fw and a not in l2:
                l2[a] = fw
                pred[a] = (v.get("fail_place"), v.get("fail_km"))

    hdr = f"{'truck':6} {'L1 trend warn':16} {'L2 trip warn':16} {'baseline DTC':16} {'actual failure':26} {'L1 lead':16} {'L2 lead':16} L2 predicted"
    print(hdr)
    fa = 0
    for a in sorted(trucks):
        f = fail.get(a)
        fs = f"{f['component']} @{f['km']:.0f}km" if f else "— (none)"
        p = pred.get(a)
        ps = f"{p[0]} km{p[1]}" if p else ""
        print(f"{a:6} {fmt(l1.get(a)):16} {fmt(l2.get(a)):16} {fmt(base.get(a)):16} {fs:26} {lead(l1.get(a), base.get(a)):16} {lead(l2.get(a), base.get(a)):16} {ps}")
        w = wo.get(a)
        if w and w.get("status") == "COMPLETED":
            print(f"{'':6} ↳ {w['work_order_id']} {w['action']} at {w.get('workshop')} (km {w.get('at_km')}) — repaired, breakdown avoided")
        if l2.get(a) and not f and not base.get(a) and not (w and w.get("status") == "COMPLETED"):
            fa += 1
    done = sum(1 for x in wo.values() if x.get("status") == "COMPLETED")
    print(f"\nbreakdowns: {len(fail)} · avoided by repair: {done} · L2 false alarms (warned, nothing wrong): {fa}")


if __name__ == "__main__":
    main(sys.argv[1])
