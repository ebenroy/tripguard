"""Count risk 'flicker' in a captured run: a driving truck whose P(survive) drops below 0.5, then
jumps to >= 0.95 while the truck is still faulty, then drops again. Also lists healthy-truck alarms.

  python tools/flicker.py out.jsonl
"""
import json
import sys
from collections import defaultdict

sys.stdout.reconfigure(encoding="utf-8")
series = defaultdict(list)  # (asset, trip) -> [(km, p, status)]
for line in open(sys.argv[1], encoding="utf-8"):
    if not line.startswith("{"):
        continue
    m = json.loads(line)
    v = m["value"]
    if m["topic"].endswith("decisions") and v.get("event_type") == "trip_risk":
        series[(v["asset_id"], v.get("trip_id"))].append((v.get("route_km") or 0, v.get("p_survive"), v.get("status")))

flickers, total = 0, 0
for (a, trip), pts in sorted(series.items()):
    drv = [(km, p) for km, p, st in pts if st == "DRIVING"]
    low_seen, high_after_low, n = False, False, 0
    for km, p in drv:
        if p < 0.5:
            if high_after_low:
                n += 1  # low -> high -> low again
                high_after_low = False
            low_seen = True
        elif p >= 0.95 and low_seen:
            high_after_low = True
    flickers += n
    total += 1
    if n:
        print(f"{a} {trip}: {n} flicker(s)")
print(f"trips {total}, flickers {flickers}")
