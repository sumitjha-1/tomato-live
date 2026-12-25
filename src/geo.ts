export interface LatLng {
  lat: number;
  lng: number;
}

const EARTH_RADIUS_KM = 6371;
const ROAD_FACTOR = 1.3;
const AVG_SPEED_KMPH = 20;

export function haversineKm(a: LatLng, b: LatLng): number {
  const toRad = (deg: number) => (deg * Math.PI) / 180;
  const dLat = toRad(b.lat - a.lat);
  const dLng = toRad(b.lng - a.lng);
  const s1 = Math.sin(dLat / 2);
  const s2 = Math.sin(dLng / 2);
  const h = s1 * s1 + Math.cos(toRad(a.lat)) * Math.cos(toRad(b.lat)) * s2 * s2;
  return 2 * EARTH_RADIUS_KM * Math.asin(Math.min(1, Math.sqrt(h)));
}

export function computeEtaMinutes(
  status: string,
  riderLoc: LatLng | null,
  restaurantLoc: LatLng,
  deliveryLoc: LatLng,
): { distance_km: number; eta_minutes: number } | null {
  if (status === 'DELIVERED' || status === 'CANCELLED') {
    return { distance_km: 0, eta_minutes: 0 };
  }
  let distKm: number;
  if (status === 'PICKED_UP' && riderLoc) {
    distKm = haversineKm(riderLoc, deliveryLoc);
  } else if (riderLoc) {
    distKm = haversineKm(riderLoc, restaurantLoc) + haversineKm(restaurantLoc, deliveryLoc);
  } else {
    distKm = haversineKm(restaurantLoc, deliveryLoc);
  }
  const etaMinutes = ((distKm * ROAD_FACTOR) / AVG_SPEED_KMPH) * 60;
  return {
    distance_km: Math.round(distKm * 100) / 100,
    eta_minutes: Math.round(etaMinutes * 10) / 10,
  };
}
