// Route catalogue for TripGuard.
// Waypoints are real places on real Indian highways; km markers are approximate.
// Grade (%) and ambient (°C) profiles are SYNTHETIC and clearly labelled as such in the UI/write-up.

// zones: [kmStart, kmEnd, gradePct, ambientDeltaC, name]
// ambientBase: typical daytime ambient (°C); a day/night cycle is applied on top in physics.

export const ROUTES = {
  BLR_PUNE: {
    id: "BLR_PUNE",
    name: "Bengaluru → Pune (NH48)",
    ambientBase: 30,
    waypoints: [
      ["Bengaluru", 12.9716, 77.5946, 0],
      ["Tumakuru", 13.3409, 77.101, 70],
      ["Chitradurga", 14.2251, 76.398, 200],
      ["Davanagere", 14.4644, 75.9218, 265],
      ["Haveri", 14.7951, 75.3991, 335],
      ["Hubballi", 15.3647, 75.124, 410],
      ["Belagavi", 15.8497, 74.4977, 510],
      ["Kolhapur", 16.705, 74.2433, 620],
      ["Karad", 17.289, 74.1818, 690],
      ["Satara", 17.6805, 74.0183, 745],
      ["Khambatki Ghat", 17.995, 73.985, 768],
      ["Shirwal", 18.15, 73.97, 790],
      ["Pune", 18.5204, 73.8567, 840],
    ],
    zones: [
      [180, 210, 2.0, 1, "Chitradurga hills"],
      [495, 515, 2.5, -1, "Belagavi plateau"],
      [758, 776, 6.0, 4, "Khambatki Ghat climb"],
      [776, 790, -4.0, 2, "Khambatki descent"],
    ],
  },
  CHN_BLR: {
    id: "CHN_BLR",
    name: "Chennai → Bengaluru (NH48)",
    ambientBase: 32,
    waypoints: [
      ["Chennai", 13.0827, 80.2707, 0],
      ["Sriperumbudur", 12.9675, 79.9419, 40],
      ["Vellore", 12.9165, 79.1325, 140],
      ["Ambur", 12.7904, 78.7166, 190],
      ["Krishnagiri", 12.5186, 78.2137, 255],
      ["Hosur", 12.7409, 77.8253, 305],
      ["Bengaluru", 12.9716, 77.5946, 345],
    ],
    zones: [[240, 270, 2.0, 0, "Krishnagiri ghat"]],
  },
  MUM_AMD: {
    id: "MUM_AMD",
    name: "Mumbai → Ahmedabad (NH48)",
    ambientBase: 33,
    waypoints: [
      ["Mumbai", 19.076, 72.8777, 0],
      ["Vasai", 19.391, 72.8397, 50],
      ["Dahanu", 19.9712, 72.7348, 125],
      ["Vapi", 20.3893, 72.9106, 180],
      ["Surat", 21.1702, 72.8311, 280],
      ["Bharuch", 21.7051, 72.9959, 345],
      ["Vadodara", 22.3072, 73.1812, 420],
      ["Ahmedabad", 23.0225, 72.5714, 530],
    ],
    zones: [],
  },
  HYD_NGP: {
    id: "HYD_NGP",
    name: "Hyderabad → Nagpur (NH44)",
    ambientBase: 34,
    waypoints: [
      ["Hyderabad", 17.385, 78.4867, 0],
      ["Kamareddy", 18.3204, 78.3374, 110],
      ["Nirmal", 19.0961, 78.3445, 215],
      ["Adilabad", 19.6641, 78.532, 300],
      ["Pandharkawada", 20.0168, 78.5414, 345],
      ["Hinganghat", 20.5496, 78.8395, 420],
      ["Nagpur", 21.1458, 79.0882, 500],
    ],
    zones: [[230, 260, 2.5, 1, "Nirmal hills"]],
  },
  KOCHI_CBE: {
    id: "KOCHI_CBE",
    name: "Kochi → Coimbatore (NH544, via Walayar)",
    ambientBase: 31,
    waypoints: [
      ["Kochi", 9.9312, 76.2673, 0],
      ["Thrissur", 10.5276, 76.2144, 75],
      ["Vadakkanchery", 10.6597, 76.4763, 105],
      ["Palakkad", 10.7867, 76.6548, 140],
      ["Walayar", 10.8494, 76.8457, 165],
      ["Coimbatore", 11.0168, 76.9558, 195],
    ],
    zones: [[95, 115, 3.0, 0, "Kuthiran ghat"]],
  },
  DEL_JAI: {
    id: "DEL_JAI",
    name: "Delhi → Jaipur (NH48)",
    ambientBase: 29,
    waypoints: [
      ["Delhi", 28.6139, 77.209, 0],
      ["Gurugram", 28.4595, 77.0266, 30],
      ["Rewari", 28.1974, 76.6177, 85],
      ["Behror", 27.888, 76.2869, 125],
      ["Shahpura", 27.3895, 75.9592, 190],
      ["Jaipur", 26.9124, 75.7873, 270],
    ],
    zones: [],
  },
};

// Helpers ---------------------------------------------------------------

export function routeLength(route) {
  return route.waypoints[route.waypoints.length - 1][3];
}

// Interpolated lat/lon + "next place" for a km position.
export function positionAt(route, km) {
  const wp = route.waypoints;
  if (km <= 0) return { lat: wp[0][1], lon: wp[0][2], near: wp[0][0], next: wp[1][0] };
  for (let i = 1; i < wp.length; i++) {
    const [name, lat, lon, k] = wp[i];
    const [pname, plat, plon, pk] = wp[i - 1];
    if (km <= k) {
      const f = (km - pk) / (k - pk);
      return {
        lat: plat + (lat - plat) * f,
        lon: plon + (lon - plon) * f,
        near: f < 0.5 ? pname : name,
        next: name,
        headingDeg: (Math.atan2(lon - plon, lat - plat) * 180) / Math.PI,
      };
    }
  }
  const last = wp[wp.length - 1];
  return { lat: last[1], lon: last[2], near: last[0], next: last[0], headingDeg: 0 };
}

export function zoneAt(route, km) {
  for (const z of route.zones) if (km >= z[0] && km < z[1]) return { grade: z[2], ambientDelta: z[3], name: z[4] };
  return { grade: 0.3 * Math.sin(km / 37), ambientDelta: 0, name: null };
}

// Segment list (for trip_plans): split at waypoints and zone boundaries, ~25 km max.
export function buildSegments(route) {
  const len = routeLength(route);
  const cuts = new Set([0, len]);
  route.waypoints.forEach((w) => cuts.add(w[3]));
  route.zones.forEach((z) => { cuts.add(z[0]); cuts.add(z[1]); });
  const sorted = [...cuts].sort((a, b) => a - b);
  const segs = [];
  for (let i = 1; i < sorted.length; i++) {
    let a = sorted[i - 1];
    const b = sorted[i];
    while (b - a > 25.0001) {
      segs.push(mkSeg(route, a, a + 25));
      a += 25;
    }
    if (b > a) segs.push(mkSeg(route, a, b));
  }
  return segs.map((s, i) => ({ id: i, ...s }));
}

function mkSeg(route, a, b) {
  const mid = (a + b) / 2;
  const z = zoneAt(route, mid);
  const p = positionAt(route, mid);
  return {
    name: z.name || `${p.near} → ${p.next}`,
    km_start: round(a, 1),
    km_end: round(b, 1),
    grade_pct: round(z.grade, 2),
    ambient_c: round(route.ambientBase + z.ambientDelta, 1),
    speed_kmh: z.grade > 3 ? 35 : 62,
    lat: round(p.lat, 5),
    lon: round(p.lon, 5),
  };
}

export const round = (v, d = 2) => Number(v.toFixed(d));
