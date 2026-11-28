// Fleet, scenarios and workshops for the TripGuard demo. All synthetic.
import { ROUTES } from "./routes.js";

// Each truck: route, cargo, scenario (fault schedule). Faults switch on when the truck passes `atKm`.
export const TRUCKS = [
  {
    asset_id: "TG01", device_id: "TCU_TG01", route: "BLR_PUNE", cargo_t: 25, startDelayMin: 0,
    story: "Hero: slow coolant leak from km 300 — fine on the plains, fails on the Khambatki Ghat climb",
    faults: [{ type: "coolant_leak", atKm: 300, severity: 0.15 }],
  },
  {
    asset_id: "TG02", device_id: "TCU_TG02", route: "CHN_BLR", cargo_t: 18, startDelayMin: 20,
    story: "Healthy control truck — false-alarm check",
    faults: [],
  },
  {
    asset_id: "TG03", device_id: "TCU_TG03", route: "MUM_AMD", cargo_t: 22, startDelayMin: 10,
    story: "Alternator failing from km 60 — battery drains, ECU brown-out before Ahmedabad",
    faults: [{ type: "alternator", atKm: 60, severity: 0.4 }],
  },
  {
    asset_id: "TG04", device_id: "TCU_TG04", route: "HYD_NGP", cargo_t: 24, startDelayMin: 5,
    story: "Oil-pump wear from km 120 — swap candidate",
    faults: [{ type: "oil_pump", atKm: 120, severity: 0.9 }],
  },
  {
    asset_id: "TG05", device_id: "TCU_TG05", route: "KOCHI_CBE", cargo_t: 16, startDelayMin: 30,
    story: "Coolant-temperature sensor sticks at km 60 — engine is actually fine",
    faults: [{ type: "stuck_sensor", atKm: 60, severity: 1, field: "coolant_temp_c" }],
  },
  {
    asset_id: "TG06", device_id: "TCU_TG06", route: "DEL_JAI", cargo_t: 20, startDelayMin: 15,
    story: "Healthy until a judge injects a fault live (e.g. tyre_leak)",
    faults: [],
  },
  {
    asset_id: "TG07", device_id: "TCU_TG07", route: "BLR_PUNE", cargo_t: 0, startDelayMin: null, // idle at depot
    story: "Idle at Bengaluru depot — swap / relief truck",
    faults: [],
  },
];

// Workshops along the corridors. route_km lets the engine judge detour cost.
export const WORKSHOPS = [
  { workshop_id: "WS_DVG", name: "Davanagere Truck Point", route_id: "BLR_PUNE", route_km: 265, lat: 14.4644, lon: 75.9218, parts: ["coolant_hose", "tyre"], bay_free_in_min: 30 },
  { workshop_id: "WS_HBL", name: "Hubballi Truck Care", route_id: "BLR_PUNE", route_km: 410, lat: 15.3647, lon: 75.124, parts: ["coolant_hose", "radiator", "thermostat", "tyre"], bay_free_in_min: 0 },
  { workshop_id: "WS_BGM", name: "Belagavi Highway Motors", route_id: "BLR_PUNE", route_km: 510, lat: 15.8497, lon: 74.4977, parts: ["tyre", "alternator"], bay_free_in_min: 60 },
  { workshop_id: "WS_KOP", name: "Kolhapur Diesel Works", route_id: "BLR_PUNE", route_km: 620, lat: 16.705, lon: 74.2433, parts: ["coolant_hose", "radiator", "alternator", "oil_pump"], bay_free_in_min: 45 },
  { workshop_id: "WS_STR", name: "Satara Tyre House", route_id: "BLR_PUNE", route_km: 745, lat: 17.6805, lon: 74.0183, parts: ["tyre"], bay_free_in_min: 0 },
  { workshop_id: "WS_SRT", name: "Surat Auto Electricals", route_id: "MUM_AMD", route_km: 280, lat: 21.1702, lon: 72.8311, parts: ["alternator", "battery"], bay_free_in_min: 20 },
  { workshop_id: "WS_VDR", name: "Vadodara Fleet Service", route_id: "MUM_AMD", route_km: 420, lat: 22.3072, lon: 73.1812, parts: ["alternator", "battery", "coolant_hose", "tyre"], bay_free_in_min: 0 },
  { workshop_id: "WS_ADB", name: "Adilabad Truck Clinic", route_id: "HYD_NGP", route_km: 300, lat: 19.6641, lon: 78.532, parts: ["oil_pump", "tyre"], bay_free_in_min: 90 },
  { workshop_id: "WS_NGP", name: "Nagpur Heavy Vehicles", route_id: "HYD_NGP", route_km: 500, lat: 21.1458, lon: 79.0882, parts: ["oil_pump", "alternator", "coolant_hose", "radiator", "tyre"], bay_free_in_min: 0 },
  { workshop_id: "WS_PKD", name: "Palakkad Auto Sensors", route_id: "KOCHI_CBE", route_km: 140, lat: 10.7867, lon: 76.6548, parts: ["ect_sensor", "coolant_hose", "tyre"], bay_free_in_min: 0 },
  { workshop_id: "WS_BHR", name: "Behror Tyre Plaza", route_id: "DEL_JAI", route_km: 125, lat: 27.888, lon: 76.2869, parts: ["tyre"], bay_free_in_min: 10 },
  { workshop_id: "WS_SHP", name: "Shahpura Truck Service", route_id: "DEL_JAI", route_km: 190, lat: 27.3895, lon: 75.9592, parts: ["tyre", "alternator", "coolant_hose"], bay_free_in_min: 0 },
];

export const FAULT_TYPES = ["coolant_leak", "alternator", "oil_pump", "tyre_leak", "stuck_sensor", "thermostat"];

export function routeFor(truck) {
  return ROUTES[truck.route];
}
