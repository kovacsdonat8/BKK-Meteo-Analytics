import os
import gzip
import json
import random
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

# --- Paths & Config ---
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_FUTAR_DIR = os.path.join(BASE_DIR, "raw_data", "futar")
RAW_WEATHER_DIR = os.path.join(BASE_DIR, "raw_data", "weather")
DISTRICTS_CSV = os.path.join(BASE_DIR, "raw_data", "budapest_keruletek.csv")
ENV_PATH = os.path.join(BASE_DIR, ".env")

os.makedirs(RAW_FUTAR_DIR, exist_ok=True)
os.makedirs(RAW_WEATHER_DIR, exist_ok=True)

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "bkk_meteo",
    "user": "bi_user",
    "password": "bi_pass",
}

# Surface vehicle types and per-run sample limits (None = collect ALL active)
SURFACE_LIMITS = {
    "BUS": 150,
    "TRAM": 100,
    "TROLLEYBUS": None,
    "SUBURBAN_RAILWAY": None,
    "FERRY": None,
}

def load_api_key():
    if not os.path.exists(ENV_PATH):
        raise FileNotFoundError(f".env file not found at {ENV_PATH}")
    with open(ENV_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line.startswith("BKK_API_KEY="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise ValueError("BKK_API_KEY not found in .env file")

def save_gzip_json(path, data):
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)

def fetch_single_trip(v, api_key, session):
    trip_id = v.get("tripId")
    route_id = v.get("routeId")
    v_type = v.get("vehicleRouteType")
    loc = v.get("location", {})
    lat = loc.get("lat")
    lon = loc.get("lon")
    current_seq = v.get("stopSequence")

    url_trip = "https://go.bkk.hu/api/query/v1/ws/otp/api/where/trip-details.json"
    try:
        t_resp = session.get(
            url_trip,
            params={"tripId": trip_id, "includeReferences": "false", "key": api_key},
            timeout=12,
        )
        if t_resp.status_code != 200:
            return None, None
        t_data = t_resp.json().get("data", {}).get("entry", {})
        if not t_data:
            return None, None

        stop_times = t_data.get("stopTimes", [])
        if not stop_times:
            return None, None

        target_st = None
        if current_seq is not None:
            for st in stop_times:
                if st.get("stopSequence") == current_seq:
                    target_st = st
                    break
        if target_st is None:
            for st in stop_times:
                if st.get("predictedArrivalTime") or st.get("predictedDepartureTime"):
                    target_st = st
                    break
        if target_st is None:
            return None, None

        if target_st.get("uncertain"):
            return None, None

        if target_st.get("arrivalTime") is not None and target_st.get("predictedArrivalTime") is not None:
            sched = target_st["arrivalTime"]
            pred = target_st["predictedArrivalTime"]
        elif target_st.get("departureTime") is not None and target_st.get("predictedDepartureTime") is not None:
            sched = target_st["departureTime"]
            pred = target_st["predictedDepartureTime"]
        else:
            sched = target_st.get("arrivalTime") or target_st.get("departureTime")
            pred = None

        stop_id = target_st.get("stopId") or v.get("stopId")
        status = str(t_data.get("status", "")).upper()
        is_cancelled = (status == "CANCELED")
        delay_sec = int(pred - sched) if (sched is not None and pred is not None) else None

        row = (
            trip_id, route_id, stop_id, v_type,
            lat, lon, sched, pred, delay_sec, is_cancelled,
        )
        return row, {"tripId": trip_id, "entry": t_data}
    except Exception:
        return None, None

def fetch_bkk_data(api_key, timestamp_str):
    print("Fetching live BKK vehicles (22 km radius covering Budapest + outer HÉV)...")
    url_vehicles = "https://go.bkk.hu/api/query/v1/ws/otp/api/where/vehicles-for-location.json"
    params = {
        "lat": 47.4979,
        "lon": 19.0402,
        "radius": 22000,
        "includeReferences": "routes,trips",
        "key": api_key,
    }
    resp = requests.get(url_vehicles, params=params, timeout=30)
    resp.raise_for_status()
    v_json = resp.json()

    save_gzip_json(os.path.join(RAW_FUTAR_DIR, f"vehicles_{timestamp_str}.json.gz"), v_json)

    vehicles = v_json.get("data", {}).get("list", [])
    print(f"  Found {len(vehicles)} total active vehicles.")

    # Group all surface vehicles
    by_type = {k: [] for k in SURFACE_LIMITS}
    for v in vehicles:
        v_type = v.get("vehicleRouteType")
        if v_type in by_type and v.get("tripId"):
            by_type[v_type].append(v)

    sampled_vehicles = []
    for v_type, v_list in by_type.items():
        if not v_list:
            continue
        limit = SURFACE_LIMITS[v_type]
        chosen = v_list if (limit is None or len(v_list) <= limit) else random.sample(v_list, limit)
        sampled_vehicles.extend(chosen)
        print(f"  Collecting {len(chosen)} / {len(v_list)} active {v_type} vehicles...")

    rows_to_insert = []
    trip_details_archive = []

    # Parallel fetch with 5 workers (fast, gentle on BKK API)
    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=5) as executor:
            futures = [executor.submit(fetch_single_trip, v, api_key, session) for v in sampled_vehicles]
            for fut in as_completed(futures):
                row, raw_entry = fut.result()
                if row:
                    rows_to_insert.append(row)
                    trip_details_archive.append(raw_entry)

    save_gzip_json(os.path.join(RAW_FUTAR_DIR, f"trip_details_{timestamp_str}.json.gz"), trip_details_archive)
    return rows_to_insert

def fetch_weather_data(timestamp_str):
    print("Fetching hourly Open-Meteo weather for all 23 Budapest districts...")
    df_dist = pd.read_csv(DISTRICTS_CSV)
    lats = ",".join(df_dist["center_lat"].astype(str).tolist())
    lons = ",".join(df_dist["center_lon"].astype(str).tolist())

    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lats,
        "longitude": lons,
        "hourly": "temperature_2m,precipitation,rain,snowfall,weather_code,wind_speed_10m,visibility",
        "timezone": "Europe/Budapest",
        "forecast_days": 1,
    }
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    w_json = resp.json()

    save_gzip_json(os.path.join(RAW_WEATHER_DIR, f"weather_{timestamp_str}.json.gz"), w_json)

    if not isinstance(w_json, list):
        w_json = [w_json]

    current_hour_str = datetime.now().strftime("%Y-%m-%dT%H:00")
    weather_rows = []

    for idx, district_resp in enumerate(w_json):
        district_name = df_dist.iloc[idx]["kerulet"]
        hourly = district_resp.get("hourly", {})
        times = hourly.get("time", [])
        h_idx = times.index(current_hour_str) if current_hour_str in times else min(datetime.now().hour, len(times) - 1)

        weather_rows.append((
            times[h_idx].replace("T", " "),
            district_name,
            hourly["temperature_2m"][h_idx],
            hourly["precipitation"][h_idx],
            hourly.get("rain", [0] * len(times))[h_idx],
            hourly.get("snowfall", [0] * len(times))[h_idx],
            hourly.get("weather_code", [0] * len(times))[h_idx],
            hourly["wind_speed_10m"][h_idx],
            hourly["visibility"][h_idx],
        ))

    return weather_rows

def main():
    timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    api_key = load_api_key()

    futar_rows = fetch_bkk_data(api_key, timestamp_str)
    weather_rows = fetch_weather_data(timestamp_str)

    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                ALTER TABLE staging.raw_weather
                ADD COLUMN IF NOT EXISTS rain_mm DOUBLE PRECISION DEFAULT 0,
                ADD COLUMN IF NOT EXISTS snowfall_cm DOUBLE PRECISION DEFAULT 0,
                ADD COLUMN IF NOT EXISTS weather_code INTEGER DEFAULT 0;
            """)
            if futar_rows:
                execute_values(
                    cur,
                    """
                    INSERT INTO staging.raw_futar (
                        trip_id, route_id, stop_id, vehicle_type,
                        lat, lon, scheduled_arrival, predicted_arrival,
                        delay_sec, is_cancelled
                    ) VALUES %s
                    """,
                    futar_rows,
                )
            if weather_rows:
                execute_values(
                    cur,
                    """
                    INSERT INTO staging.raw_weather (
                        weather_hour, district, temperature_c,
                        precipitation_mm, rain_mm, snowfall_cm, weather_code,
                        wind_speed_kmh, visibility_m
                    ) VALUES %s
                    """,
                    weather_rows,
                )
        conn.commit()
        print(f"SUCCESS: Inserted {len(futar_rows)} BKK delay rows and {len(weather_rows)} weather rows into staging!")
    finally:
        conn.close()

if __name__ == "__main__":
    main()