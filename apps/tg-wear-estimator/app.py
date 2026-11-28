"""TripGuard Wear Estimator — custom TRANSFORM on Condense (stateful, one long-lived process).

in : <prefix>health_clean, <prefix>reference (trip plans: total km)
out: <prefix>component_state

For every truck and component it learns HOW FAST the component is degrading PER UNIT OF EFFORT
(not per km or per hour), with an uncertainty, using exponentially-weighted least squares over
a sliding window. Effort-normalising is what lets the Trip Engine later project the trend onto
the road ahead (a ghat climb = more effort per km = faster wear).

Sensors that Signal Guard marked as suspect are excluded, so a stuck sensor never looks like a trend.
L1 also emits a simple "at_risk" flag (trend says threshold is reached before the destination);
the Trip Engine (L2) replaces this with route-aware Monte Carlo.
"""
from __future__ import annotations

import os
from collections import defaultdict, deque
from datetime import datetime

import numpy as np

from tg_kafka import Bus, log

APP = "tg-wear-estimator"
IN_T, REF_T, OUT_T = "health_clean", "reference", "component_state"
WINDOW = int(os.getenv("WINDOW", "12"))
HALF_LIFE = float(os.getenv("HALF_LIFE_SAMPLES", "6"))
MIN_SAMPLES = int(os.getenv("MIN_SAMPLES", "6"))
SIGMA = float(os.getenv("SIGNIFICANCE_SIGMA", "3.0"))
# hysteresis: a trend must pass SIGMA to start counting as wear, and only stops once it falls below
# SIGMA_EXIT. Without it a real but noisy trend flickers off and the truck briefly shows 100%.
SIGMA_EXIT = float(os.getenv("SIGNIFICANCE_SIGMA_EXIT", "1.0"))


def _f(ev, grp, field):
    if field in (ev.get("quality") or {}).get("suspect_fields", []):
        return None
    return (ev.get(grp) or {}).get(field)


def oil_pump_index(ev):
    """Oil pressure corrected for rpm and oil temperature ≈ pump health in psi (42 = new)."""
    p, rpm, t = _f(ev, "engine", "oil_pressure_psi"), _f(ev, "engine", "engine_rpm"), _f(ev, "engine", "oil_temp_c")
    if None in (p, rpm, t):
        return None
    return p - 0.006 * (rpm - 1500) + 0.22 * max(t - 95, 0)


def min_tyre(ev):
    """Lowest tyre pressure, temperature-compensated to 30 °C (ideal gas), so a cool night or a hot
    afternoon is not mistaken for a leak. Ambient ≈ intake air − 4 °C; rolling adds ≈ speed/10 °C."""
    t = ev.get("tyres") or {}
    sus = set((ev.get("quality") or {}).get("suspect_fields", []))
    vals = [v for k, v in t.items() if k not in sus]
    if not vals:
        return None
    amb = ((ev.get("intake") or {}).get("intake_air_temp_c") or 34) - 4
    spd = (ev.get("_sim") or {}).get("speed_kmh") or 55
    return min(vals) * 303.15 / (273.15 + amb + spd / 10)


# name: indicator fn, direction(-1 = falls when wearing), functional threshold, x-axis ("km" or "h"),
#       effort fn, min meaningful rate (per effort-unit), part, est. repair now (₹)
COMPONENTS = {
    "cooling": dict(value=lambda e: _f(e, "cooling", "coolant_level_pct"), dir=-1, threshold=55.0, axis="km",
                    effort=lambda e: max(0.5, 1 + 0.04 * ((_f(e, "engine", "engine_temp_c") or 90) - 90)),
                    min_rate=0.004, part="coolant hose / radiator", unit="%"),
    "lubrication": dict(value=oil_pump_index, dir=-1, threshold=15.0, axis="km", effort=lambda e: 1.0,
                        min_rate=0.008, part="oil pump", unit="psi (rpm/temp-corrected)"),
    "charging": dict(value=lambda e: _f(e, "electrical", "alternator_voltage"), dir=-1, threshold=13.2, axis="h",
                     effort=lambda e: 1.0, min_rate=0.05, part="alternator", unit="V"),
    "battery": dict(value=lambda e: _f(e, "electrical", "battery_voltage"), dir=-1, threshold=10.6, axis="h",
                    effort=lambda e: 1.0, min_rate=0.05, part="battery", unit="V"),
    "tyres": dict(value=min_tyre, dir=-1, threshold=70.0, axis="km", effort=lambda e: 1.0,
                  min_rate=0.02, part="tyre", unit="psi"),
}


PART_TO_COMPONENTS = {"coolant_hose": ["cooling"], "radiator": ["cooling"], "thermostat": ["cooling"], "oil_pump": ["lubrication"],
                      "alternator": ["charging", "battery"], "battery": ["battery"], "tyre": ["tyres"]}


def ts(ev):
    return datetime.fromisoformat(ev["timestamp"].replace("Z", "+00:00")).timestamp()


def wls_slope(x, y):
    """Exponentially weighted least squares: returns (slope, slope_se, fitted_last)."""
    x, y = np.asarray(x, float), np.asarray(y, float)
    n = len(x)
    w = 0.5 ** (np.arange(n)[::-1] / HALF_LIFE)
    xm, ym = np.average(x, weights=w), np.average(y, weights=w)
    sxx = np.sum(w * (x - xm) ** 2)
    if sxx <= 1e-9:
        return 0.0, float("inf"), y[-1]
    b = np.sum(w * (x - xm) * (y - ym)) / sxx
    a = ym - b * xm
    resid = y - (a + b * x)
    dof = max(n - 2, 1)
    s2 = np.sum(w * resid**2) / (np.sum(w) * dof / n)
    se = float(np.sqrt(s2 / sxx)) if s2 > 0 else 1e-6
    return float(b), max(se, 1e-6), float(a + b * x[-1])


class Estimator:
    def __init__(self, bus: Bus):
        self.bus = bus
        self.cur_trip = {}
        self.trip_km = {}  # asset -> total route km
        self.prev = {}  # asset -> (t, odometer)
        self.u = defaultdict(float)  # (asset, comp) -> cumulative effort units (effort-km or hours)
        self.win = defaultdict(lambda: deque(maxlen=WINDOW))
        self.speed = defaultdict(lambda: 55.0)
        self.first_warn = {}
        self.latched = set()  # (asset, comp) currently counted as degrading (hysteresis state)

    def handle(self, topic, key, ev):
        if topic.endswith(REF_T):
            if ev.get("event_type") == "trip_plan":
                self.trip_km[ev["asset_id"]] = ev.get("total_km")
            elif ev.get("event_type") == "maintenance_record":
                # a repaired component starts a fresh trend — the old wear history no longer applies
                for part in ev.get("parts", []):
                    for comp in PART_TO_COMPONENTS.get(part, []):
                        self.win.pop((ev["asset_id"], comp), None)
                        self.first_warn.pop((ev["asset_id"], comp), None)
                        self.latched.discard((ev["asset_id"], comp))
                log(APP, f"reset trends for {ev['asset_id']} after repair of {ev.get('parts')}")
            return
        if (ev.get("quality") or {}).get("late"):
            return
        asset = ev["asset_id"]
        if ev.get("trip_id") and self.cur_trip.get(asset) != ev.get("trip_id"):
            self.cur_trip[asset] = ev.get("trip_id")
            for k in [k for k in self.win if k[0] == asset]: del self.win[k]
            for k in [k for k in self.first_warn if k[0] == asset]: del self.first_warn[k]
            self.latched = {k for k in self.latched if k[0] != asset}
            self.prev.pop(asset, None)
        t, odo = ts(ev), ev.get("odometer_km") or 0.0
        if asset in self.prev:
            pt, podo = self.prev[asset]
            dkm, dh = max(odo - podo, 0.0), max((t - pt) / 3600, 0.0)
            if dh > 0:
                self.speed[asset] = 0.7 * self.speed[asset] + 0.3 * (dkm / dh)
        else:
            dkm, dh = 0.0, 0.0
        self.prev[asset] = (t, odo)
        pos = (ev.get("_sim") or {}).get("km")  # route progress (GPS-derived); ground-truth failure is NOT used
        total = self.trip_km.get(asset)
        remaining = max(total - pos, 0.0) if (total is not None and pos is not None) else None
        moving = dkm > 0.05

        comps = {}
        for name, c in COMPONENTS.items():
            y = c["value"](ev)
            if y is None:
                comps[name] = {"status": "SENSOR_SUSPECT"}
                continue
            eff = c["effort"](ev)
            k = (asset, name)
            if c["axis"] == "km":
                self.u[k] += dkm * eff
            else:
                self.u[k] += dh * eff
            if moving or c["axis"] == "h" or not self.win[k]:
                self.win[k].append((self.u[k], y))
            pts = self.win[k]
            st = {"value": round(y, 3), "threshold": c["threshold"], "unit": c["unit"], "part": c["part"],
                  "axis": "effort_km" if c["axis"] == "km" else "hour", "effort_now": round(eff, 3), "samples": len(pts)}
            if len(pts) >= MIN_SAMPLES:
                slope, se, y_fit = wls_slope([p[0] for p in pts], [p[1] for p in pts])
                rate = slope * c["dir"]  # positive = moving towards the threshold (wearing)
                sigma = SIGMA_EXIT if k in self.latched else SIGMA
                degrading = rate > c["min_rate"] and rate - sigma * se > 0
                if degrading:
                    self.latched.add(k)
                else:
                    self.latched.discard(k)
                st.update({"rate_per_unit": round(rate, 5), "rate_se": round(se, 5), "degrading": bool(degrading),
                           "value_fit": round(y_fit, 3)})
                margin = (y_fit - c["threshold"]) * (-c["dir"])  # distance left to threshold (>0 = not reached)
                if degrading and margin > 0:
                    units = margin / rate
                    km_left = units / max(eff, 1e-3) if c["axis"] == "km" else units * self.speed[asset]
                    st["km_to_threshold"] = round(km_left, 1)
                    st["hours_to_threshold"] = round(units if c["axis"] == "h" else km_left / max(self.speed[asset], 1), 2)
                    st["at_risk"] = bool(ev.get("status", "DRIVING") == "DRIVING" and remaining is not None and remaining > 5
                                         and (km_left < remaining * 1.1 or km_left < 150))
                elif margin <= 0:
                    st["at_risk"] = True
                    st["km_to_threshold"] = 0.0
                else:
                    st["at_risk"] = False
                if st.get("at_risk") and k not in self.first_warn and ev.get("status", "DRIVING") == "DRIVING":
                    self.first_warn[k] = {"timestamp": ev["timestamp"], "route_km": pos}
                    log(APP, f"EARLY WARNING {asset} {name} @ {pos} km (km_to_threshold={st.get('km_to_threshold')}, remaining={remaining})")
            st["first_warning"] = self.first_warn.get(k)
            comps[name] = st

        self.bus.send(OUT_T, asset, {
            "schema_version": "1.0", "event_type": "component_state", "asset_id": asset, "trip_id": ev.get("trip_id"),
            "timestamp": ev["timestamp"], "odometer_km": odo, "route_km": pos, "remaining_km": remaining,
            "speed_kmh_est": round(self.speed[asset], 1), "status": ev.get("status"),
            "engine_temp_c": _f(ev, "engine", "engine_temp_c"), "engine_load_pct": _f(ev, "engine", "engine_load_pct"),
            "suspect_fields": (ev.get("quality") or {}).get("suspect_fields", []),
            "dtcs": ev.get("diagnostic_trouble_codes", []), "components": comps,
        })


def main():
    bus = Bus(APP, [IN_T, REF_T])
    e = Estimator(bus)
    bus.run(e.handle)


if __name__ == "__main__":
    main()
