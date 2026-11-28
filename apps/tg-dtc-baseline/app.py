"""TripGuard DTC baseline — custom TRANSFORM on Condense. "Today's world".

Re-creates what a conventional telematics alerting system (and Condense's own no-code Alerts
utility: condition + duration + group-by) does: alert when a fault code is present or a fixed
threshold is crossed for a sustained duration, per vehicle. TripGuard's predictions are scored
against these alerts on the Beat-the-DTC scoreboard.

in : <prefix>health_clean
out: <prefix>alerts   event_type=baseline_alert, status OPEN / CLEARED
"""
from __future__ import annotations

import os
from collections import defaultdict

from tg_kafka import Bus, log

APP = "tg-dtc-baseline"
IN_T, OUT_T = "health_clean", "alerts"
HOLD = int(os.getenv("HOLD_SAMPLES", "2"))  # "condition true for N consecutive samples" (Alerts utility Duration)

# rule_id: (description, component, predicate(ev) -> bool, related DTC)
RULES = {
    "ENGINE_OVERHEAT": ("Engine/coolant over temperature", "thermal",
                        lambda e: g(e, "engine", "engine_temp_c", 0) >= 110 or g(e, "engine", "coolant_temp_c", 0) >= 105, "P0217"),
    "LOW_OIL_PRESSURE": ("Oil pressure below 20 psi", "lubrication",
                         lambda e: g(e, "engine", "oil_pressure_psi", 99) < 20, "P0524"),
    "LOW_SYSTEM_VOLTAGE": ("System voltage below 11.8 V", "electrical",
                           lambda e: g(e, "electrical", "battery_voltage", 99) < 11.8, "P0562"),
    "LOW_TYRE_PRESSURE": ("Tyre pressure below 85 psi", "tyres",
                          lambda e: min((e.get("tyres") or {"x": 999}).values()) < 85, "C0750"),
}


def g(ev, grp, field, default):
    """Value of a field, or `default` if Signal Guard marked the sensor as suspect (don't alert on a broken sensor)."""
    if field in (ev.get("quality") or {}).get("suspect_fields", []):
        return default
    v = (ev.get(grp) or {}).get(field)
    return default if v is None else v


class Baseline:
    def __init__(self, bus: Bus):
        self.bus = bus
        self.cur_trip = {}
        self.streak = defaultdict(int)
        self.open = {}

    def handle(self, _t, key, ev):
        if (ev.get("quality") or {}).get("late"):
            return
        asset = ev["asset_id"]
        if ev.get("trip_id") and self.cur_trip.get(asset) != ev.get("trip_id"):
            self.cur_trip[asset] = ev.get("trip_id")
            for k in [k for k in self.open if k[0] == asset]: del self.open[k]
            for k in [k for k in self.streak if k[0] == asset]: del self.streak[k]
        codes = set(ev.get("diagnostic_trouble_codes") or [])
        for rule, (desc, comp, pred, dtc) in RULES.items():
            # a suspect sensor can't fire the threshold, and its DTC is ignored too
            hit = pred(ev) or (dtc in codes and not self._dtc_from_suspect(ev, dtc))
            k = (asset, rule)
            self.streak[k] = self.streak[k] + 1 if hit else 0
            if hit and self.streak[k] >= HOLD and k not in self.open:
                out = {
                    "schema_version": "1.0", "event_type": "baseline_alert", "status": "OPEN",
                    "asset_id": asset, "trip_id": ev.get("trip_id"), "timestamp": ev["timestamp"],
                    "rule": rule, "description": desc, "component": comp, "dtc": dtc,
                    "dtcs_present": sorted(codes), "odometer_km": ev.get("odometer_km"),
                    "route_km": (ev.get("_sim") or {}).get("km"),
                    "source": "conventional threshold/DTC rule (baseline)",
                }
                self.open[k] = out
                self.bus.send(OUT_T, asset, out)
                log(APP, f"OPEN {asset} {rule} @ {out['route_km']} km")
            elif not hit and k in self.open and self.streak[k] == 0:
                closed = dict(self.open.pop(k), status="CLEARED", timestamp=ev["timestamp"])
                self.bus.send(OUT_T, asset, closed)

    @staticmethod
    def _dtc_from_suspect(ev, dtc):
        sus = set((ev.get("quality") or {}).get("suspect_fields", []))
        return dtc == "P0217" and {"engine_temp_c", "coolant_temp_c"} & sus


def main():
    bus = Bus(APP, [IN_T])
    b = Baseline(bus)
    bus.run(b.handle)


if __name__ == "__main__":
    main()
