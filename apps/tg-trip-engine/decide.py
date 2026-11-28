"""L3: turn a trip-risk prediction into a ₹ decision.

For an at-risk truck we re-simulate the trip under each possible action and rank the actions by
EXPECTED COST = direct cost of the action + P(breakdown | action) × cost of a breakdown.
A breakdown is expensive because failures cascade: the repair bill depends on how far the chain
has progressed (a ₹2,500 hose vs a ₹65,000 head gasket vs a ₹4 lakh engine).

All ₹ figures are editable assumptions (env COSTS_JSON) and are shown on the dashboard.
"""
from __future__ import annotations

import json
import math
import os

from twin import TwinInput, simulate

COSTS = {
    "tow_inr": 20000,             # highway tow for a loaded heavy truck
    "downtime_per_day_inr": 9000, # lost revenue + driver + EMI per idle day
    "breakdown_days": 1.5,        # typical roadside breakdown downtime
    "late_penalty_inr": 15000,    # customer SLA penalty if delivery misses the deadline
    "per_km_inr": 32,             # running cost per km (deadhead / detour)
    "transfer_hours": 1.5,        # cross-loading cargo in a swap
    "repair_hours": 2.5,          # typical planned workshop job
    # repair now (early, planned) vs after the chain has run (breakdown)
    "repair_now": {"coolant_hose": 3500, "thermostat": 4500, "oil_pump": 18000, "alternator": 12000, "tyre": 1500},
    "repair_after": {
        "engine_overheat": [[0.6, 65000, "head gasket + radiator"], [0.4, 400000, "engine overhaul"]],
        "oil_pressure_loss": [[0.7, 250000, "crankshaft bearings"], [0.3, 400000, "engine overhaul"]],
        "electrical_brownout": [[1.0, 26000, "alternator + battery + ECU check"]],
        "tyre_blowout": [[1.0, 37000, "tyre + rim + body damage"]],
    },
}
COSTS.update(json.loads(os.getenv("COSTS_JSON", "{}")))
PER_HOUR = COSTS["downtime_per_day_inr"] / 24


def part_for(fail_component, chain):
    if fail_component == "engine_overheat":
        return "coolant_hose" if "coolant leak" in (chain or []) else "thermostat"
    return {"oil_pressure_loss": "oil_pump", "electrical_brownout": "alternator", "tyre_blowout": "tyre"}.get(fail_component)


def breakdown_cost(fail_component, late):
    rep = sum(p * c for p, c, _ in COSTS["repair_after"].get(fail_component, [[1.0, 50000, "major repair"]]))
    return COSTS["tow_inr"] + COSTS["downtime_per_day_inr"] * COSTS["breakdown_days"] + rep + (COSTS["late_penalty_inr"] if late else 0)


def hours_to(segments, from_km, to_km, derate=None):
    h, km = 0.0, from_km
    for s in segments:
        if s["km_end"] <= km or km >= to_km:
            continue
        d = min(s["km_end"], to_km) - max(s["km_start"], km)
        if d > 0:
            spd = s.get("speed_kmh", 60)
            h += d / (min(spd, derate) if derate else spd)
        km = min(s["km_end"], to_km)
    return h


def haversine_km(a_lat, a_lon, b_lat, b_lon):
    r = 6371
    p1, p2 = math.radians(a_lat), math.radians(b_lat)
    dp, dl = p2 - p1, math.radians(b_lon - a_lon)
    return 2 * r * math.asin(math.sqrt(math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2))


def evaluate(base: TwinInput, base_res, plan, workshops, idle_trucks, now_s, rng, n=200):
    """Return (options ranked by expected cost, chosen option)."""
    segs = base.segments
    total = plan.get("total_km", 0)
    deadline_s = _ts(plan.get("deadline")) if plan.get("deadline") else None
    eta_cont_s = now_s + hours_to(segs, base.pos_km, total) * 3600
    fc = base_res.fail_component or "engine_overheat"
    part = part_for(fc, base_res.chain)
    bd = breakdown_cost(fc, late=True)  # a breakdown always blows the deadline
    opts = []

    # 1) CONTINUE as planned
    late = deadline_s is not None and eta_cont_s > deadline_s
    p = 1 - base_res.p_survive
    opts.append(_opt("CONTINUE", "Continue as planned", p, 0.0, p * bd + (1 - p) * (COSTS["late_penalty_inr"] if late else 0),
                     {"breakdown_cost_inr": round(bd), "likely_damage": _damage(fc)}))

    # 2) DERATE: cap speed (less load/heat), arrive later
    d_in = TwinInput(**{**base.__dict__, "derate_kmh": 45})
    d_res = simulate(d_in, n=n, rng=rng)
    extra_h = hours_to(segs, base.pos_km, total, 45) - hours_to(segs, base.pos_km, total)
    late_d = deadline_s is not None and eta_cont_s + extra_h * 3600 > deadline_s
    pd = 1 - d_res.p_survive
    opts.append(_opt("DERATE", "Cap speed at 45 km/h to the destination", pd, extra_h * PER_HOUR,
                     pd * bd + (1 - pd) * (COSTS["late_penalty_inr"] if late_d else 0), {"extra_hours": round(extra_h, 1)}))

    # 3) DIVERT to a workshop ahead on this route that stocks the part
    cands = [w for w in workshops.values() if w.get("route_id") == plan.get("route_id") and w["route_km"] > base.pos_km + 3
             and part in w.get("parts", [])]
    cands.sort(key=lambda w: w["route_km"])
    for w in cands[:3]:
        to_ws = [s for s in segs if s["km_start"] < w["route_km"]]
        w_res = simulate(TwinInput(**{**base.__dict__, "segments": _clip(to_ws, w["route_km"])}), n=n, rng=rng)
        pw = 1 - w_res.p_survive
        wait_h = max(0.0, (_ts(w.get("bay_free_from")) - (now_s + hours_to(segs, base.pos_km, w["route_km"]) * 3600)) / 3600) if w.get("bay_free_from") else 0.0
        delay_h = COSTS["repair_hours"] + wait_h
        late_w = deadline_s is not None and eta_cont_s + delay_h * 3600 > deadline_s
        direct = COSTS["repair_now"].get(part, 10000) + delay_h * PER_HOUR + 6 * COSTS["per_km_inr"]
        opts.append(_opt("DIVERT", f"Stop at {w['name']} (km {w['route_km']:.0f}) — replace {part.replace('_', ' ')}", pw, direct,
                         pw * bd + (1 - pw) * (COSTS["late_penalty_inr"] if late_w else 0),
                         {"workshop_id": w["workshop_id"], "workshop": w["name"], "workshop_km": w["route_km"], "part": part,
                          "part_in_stock": True, "repair_now_inr": COSTS["repair_now"].get(part), "delay_hours": round(delay_h, 1),
                          "lat": w.get("lat"), "lon": w.get("lon")}))

    # 4) SWAP: an idle truck takes the cargo; failing truck goes to the nearest workshop ahead
    if idle_trucks and base.lat is not None:
        best = min(idle_trucks, key=lambda t: haversine_km(base.lat, base.lon, t["lat"], t["lon"]))
        dead_km = haversine_km(base.lat, base.lon, best["lat"], best["lon"]) * 1.25
        dead_h = dead_km / 55
        near = cands[0] if cands else None
        if near:
            to_ws = [s for s in segs if s["km_start"] < near["route_km"]]
            s_res = simulate(TwinInput(**{**base.__dict__, "segments": _clip(to_ws, near["route_km"])}), n=n, rng=rng)
            ps = 1 - s_res.p_survive
        else:
            ps = 0.15
        late_s = deadline_s is not None and eta_cont_s + (dead_h + COSTS["transfer_hours"]) * 3600 > deadline_s
        direct = dead_km * COSTS["per_km_inr"] + (dead_h + COSTS["transfer_hours"]) * PER_HOUR + COSTS["repair_now"].get(part, 10000)
        opts.append(_opt("SWAP", f"Send {best['asset_id']} ({dead_km:.0f} km away) to take the cargo; {plan['asset_id']} to workshop",
                         ps, direct, ps * (bd - COSTS["late_penalty_inr"]) + (COSTS["late_penalty_inr"] if late_s else 0),
                         {"relief_truck": best["asset_id"], "deadhead_km": round(dead_km), "workshop": near["name"] if near else None, "workshop_km": near["route_km"] if near else None, "part": part, "repair_now_inr": COSTS["repair_now"].get(part)}))

    for o in opts:
        o["expected_cost_inr"] = round(o["direct_cost_inr"] + o["risk_cost_inr"])
    opts.sort(key=lambda o: o["expected_cost_inr"])
    chosen = dict(opts[0])
    cont = next(o for o in opts if o["action"] == "CONTINUE")
    chosen["saving_vs_continue_inr"] = max(0, cont["expected_cost_inr"] - chosen["expected_cost_inr"])
    return opts, chosen


def _opt(action, label, p_fail, direct, risk, extra):
    return {"action": action, "label": label, "p_breakdown": round(p_fail, 3), "direct_cost_inr": round(direct), "risk_cost_inr": round(risk), **extra}


def _damage(fc):
    return " / ".join(f"{int(p*100)}% {name}" for p, _, name in COSTS["repair_after"].get(fc, []))


def _clip(segs, end_km):
    out = []
    for s in segs:
        if s["km_start"] >= end_km:
            break
        out.append({**s, "km_end": min(s["km_end"], end_km)})
    return out


def _ts(iso):
    from datetime import datetime
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
