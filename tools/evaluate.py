"""Beat-the-DTC evaluation: reads a captured stream (JSON lines {"topic","key","value"}) and reports,
per truck: first TripGuard early warning vs first baseline (DTC/threshold) alert vs actual failure.

Usage:
  python tools/evaluate.py out.jsonl            # from an offline pipe run
Ground truth comes from the simulator's _sim.failure field — used here ONLY for scoring.
"""
import json
import sys
from datetime import datetime


def t(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def main(path):
    warn, base, fail, last_km, story = {}, {}, {}, {}, {}
    for line in open(path, encoding="utf-8"):
        if not line.startswith("{"):
            continue
        m = json.loads(line)
        tp, v = m["topic"], m["value"]
        a = v.get("asset_id")
        if tp.endswith("vehicle_health"):
            s = v.get("_sim") or {}
            last_km[a] = s.get("km")
            if s.get("failure") and a not in fail:
                fail[a] = s["failure"]
        elif tp.endswith("reference") and v.get("event_type") == "trip_plan":
            story[a] = v.get("story", "")
        elif tp.endswith("alerts") and v.get("event_type") == "baseline_alert" and v["status"] == "OPEN":
            base.setdefault(a, v)
        elif tp.endswith("component_state"):
            for comp, st in (v.get("components") or {}).items():
                fw = st.get("first_warning")
                if fw and (a not in warn or t(fw["timestamp"]) < t(warn[a]["timestamp"])):
                    warn[a] = dict(fw, component=comp)

    print(f"{'truck':6} {'TripGuard warning':32} {'baseline DTC alert':34} {'failure':30} lead vs DTC")
    fa = 0
    for a in sorted(set(last_km) | set(warn)):
        w, b, f = warn.get(a), base.get(a), fail.get(a)
        ws = f"{w['component']} @{w['route_km']:.0f}km {w['timestamp'][11:16]}" if w else "—"
        bs = f"{b['rule']} @{(b.get('route_km') or 0):.0f}km {b['timestamp'][11:16]}" if b else "— (never)"
        fs = f"{f['component']} @{f['km']:.0f}km" if f else "— (no failure)"
        if w and b:
            lead = f"+{(t(b['timestamp']) - t(w['timestamp'])).total_seconds()/60:.0f} min / {(b.get('route_km') or 0) - (w['route_km'] or 0):.0f} km"
        elif w and not b:
            lead = "caught; DTC never fired" if f or w else ""
        else:
            lead = ""
        if w and not f and not b:
            fa += 1
        print(f"{a:6} {ws:32} {bs:34} {fs:30} {lead}")
    print(f"\npossible false alarms (warned, no DTC, no failure): {fa}")


if __name__ == "__main__":
    main(sys.argv[1])
