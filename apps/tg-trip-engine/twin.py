"""Route-ahead Monte Carlo "digital twin lite" for one truck.

Given the truck's current state, the per-component wear rates (with uncertainty) learned by the
Wear Estimator, and the remaining route segments (grade, ambient forecast, speed), simulate the rest
of the trip N times and return P(truck completes the trip), where/when it most likely fails, and the
failure chain.

Thermal / lubrication / electrical relations are the vehicle's physics model (what an OEM digital
twin encodes). Uncertainty comes from: wear-rate posterior (mean ± se, inflated), per-truck thermal
offset noise, and ambient forecast noise. Coefficients are synthetic and documented.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np

FAIL = {"engine_temp_c": 118.0, "oil_pressure_psi": 10.0, "battery_voltage": 10.6, "tyre_psi": 70.0}
STEP_KM = 5.0


@dataclass
class TwinInput:
    pos_km: float
    sim_time_s: float  # epoch seconds (simulated clock)
    segments: list  # remaining route segments from trip_plan
    cargo_t: float
    coolant_level: float
    engine_temp: float
    oil_index: float | None
    alternator_v: float | None
    battery_v: float | None
    min_tyre: float | None
    rates: dict  # component -> (rate, se) in estimator units
    thermal_offset: float = 0.0
    derate_kmh: float | None = None
    total_km: float = 0.0
    lat: float | None = None
    lon: float | None = None


@dataclass
class TwinResult:
    p_survive: float
    fail_km: list = field(default_factory=list)  # p10, p50, p90 (absolute route km) or []
    fail_place: str | None = None
    fail_component: str | None = None
    chain: list = field(default_factory=list)
    fail_eta_s: float | None = None
    projection: list = field(default_factory=list)  # median trajectory for the dashboard chart


def ambient(seg_ambient, t_s, noise):
    hour_ist = ((t_s / 3600.0) + 5.5) % 24
    return seg_ambient + 6 * np.sin((hour_ist - 9) / 24 * 2 * np.pi) + noise


def simulate(inp: TwinInput, n: int = 300, rng: np.random.Generator | None = None) -> TwinResult:
    rng = rng or np.random.default_rng()

    def draw(comp, floor=0.0, rel=0.15):
        r, se = inp.rates.get(comp, (0.0, 0.0))
        r = max(r, 0.0)
        return np.clip(rng.normal(r, se * 2 + rel * r + 1e-6, n), floor, None)

    k_cool, k_oil, k_alt, k_tyre = draw("cooling"), draw("lubrication"), draw("charging"), draw("tyres")

    L = np.full(n, inp.coolant_level)
    T = np.full(n, inp.engine_temp)
    oil = np.full(n, inp.oil_index if inp.oil_index is not None else 42.0)
    alt = np.full(n, inp.alternator_v if inp.alternator_v is not None else 14.2)
    bat = np.full(n, inp.battery_v if inp.battery_v is not None else 13.8)
    tyre = np.full(n, inp.min_tyre if inp.min_tyre is not None else 100.0)
    offset = inp.thermal_offset + rng.normal(0, 1.5, n)
    amb_noise = rng.normal(0, 1.5, n)

    alive = np.ones(n, bool)
    fail_km = np.full(n, np.nan)
    fail_t = np.full(n, np.nan)
    fail_comp = np.empty(n, dtype=object)
    fail_seg = np.empty(n, dtype=object)
    chain_cool = np.zeros(n, bool)  # coolant deficit involved
    chain_hot = np.zeros(n, bool)  # overheating involved
    t = np.full(n, inp.sim_time_s)
    proj = []

    km = inp.pos_km
    for seg in inp.segments:
        end = seg["km_end"]
        if end <= km:
            continue
        while km < end - 1e-6:
            d = min(STEP_KM, end - km)
            spd = seg.get("speed_kmh", 60)
            if inp.derate_kmh:
                spd = min(spd, inp.derate_kmh)
            dh = d / max(spd, 5)
            grade = seg.get("grade_pct", 0.0)
            load = np.clip(32 + 30 * (inp.cargo_t / 25) + 6 * max(grade, -2) + (spd - 55) * 0.2, 8, 100)
            amb = ambient(seg.get("ambient_c", 30), t, amb_noise)

            # cooling: leak per effort-km (effort rises with temperature = pressure)
            eff = np.maximum(0.5, 1 + 0.04 * (T - 90))
            L = L - k_cool * eff * d
            cap = np.clip(1 - (75 - L) / 30, 0, 1)
            cap = np.where(L >= 75, 1.0, cap)
            target = 86 + 0.12 * (load - 40) + 1.2 * max(grade, 0) + 0.35 * (amb - 30) + (1 - cap) * 45 + offset
            T = T + (target - T) * (1 - np.exp(-dh * 3600 / 600))
            # lubrication: pump wear + hot oil thins
            oil = oil - k_oil * d
            rpm = 1050 + spd * 11 + max(grade, 0) * 40
            oil_p = oil + 0.006 * (rpm - 1500) - 0.22 * np.maximum(T - 4 - 95, 0)
            # electrical
            alt = alt - k_alt * dh
            bat = np.where(alt > 13.2, np.minimum(13.8, alt - 0.4), bat - (0.15 + (13.2 - alt) * 0.5) * dh)
            # tyres
            tyre = tyre - k_tyre * d * (1 + spd / 80)

            km += d
            t = t + dh * 3600
            f_T = T >= FAIL["engine_temp_c"]
            f_O = oil_p <= FAIL["oil_pressure_psi"]
            f_B = bat <= FAIL["battery_voltage"]
            f_Y = tyre <= FAIL["tyre_psi"]
            newly = alive & (f_T | f_O | f_B | f_Y)
            if newly.any():
                comp = np.where(f_T, "engine_overheat", np.where(f_O, "oil_pressure_loss", np.where(f_B, "electrical_brownout", "tyre_blowout")))
                fail_comp[newly] = comp[newly]
                fail_km[newly] = km
                fail_t[newly] = t[newly]
                fail_seg[newly] = seg.get("name")
                chain_cool[newly] = (L < 75)[newly]
                chain_hot[newly] = (T > 105)[newly]
                alive &= ~newly
            proj.append({"km": round(km, 1), "coolant_level": round(float(np.median(L)), 2), "engine_temp": round(float(np.median(T)), 2),
                         "oil_pressure": round(float(np.median(oil_p)), 2), "battery_v": round(float(np.median(bat)), 2),
                         "tyre_psi": round(float(np.median(tyre)), 1), "grade": grade, "p_alive": round(float(alive.mean()), 3)})

    res = TwinResult(p_survive=float(alive.mean()))
    if (~alive).any():
        fk = fail_km[~alive]
        res.fail_km = [round(float(np.percentile(fk, q)), 1) for q in (10, 50, 90)]
        comps, counts = np.unique(fail_comp[~alive].astype(str), return_counts=True)
        res.fail_component = str(comps[counts.argmax()])
        segs, sc = np.unique(fail_seg[~alive].astype(str), return_counts=True)
        res.fail_place = str(segs[sc.argmax()])
        res.fail_eta_s = float(np.nanmedian(fail_t[~alive]))
        dead = ~alive
        c = []
        if chain_cool[dead].mean() > 0.5:
            c.append("coolant leak")
        if chain_hot[dead].mean() > 0.5 or res.fail_component == "engine_overheat":
            c.append("overheating")
        if res.fail_component == "oil_pressure_loss":
            if chain_hot[dead].mean() > 0.5:
                c.append("oil thinning")
            c.append("oil pressure loss")
        if res.fail_component == "electrical_brownout":
            c += ["alternator not charging", "battery drained", "ECU brown-out"]
        if res.fail_component == "tyre_blowout":
            c += ["slow tyre leak", "blow-out risk at speed"]
        if res.fail_component == "engine_overheat":
            c.append("engine stop")
        res.chain = c
    # thin the projection for the dashboard (~30 points)
    stride = max(1, len(proj) // 30)
    res.projection = proj[::stride]
    return res
