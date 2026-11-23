import os
import json
import time
import random
from datetime import datetime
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

def load_api_key():
    if not os.path.exists(ENV_PATH):
        raise FileNotFoundError(f".env file not found at {ENV_PATH}")
    with open(ENV_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line.startswith("BKK_API_KEY="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    raise ValueError("BKK_API_KEY not found in .env file")

def fetch_bkk_data(api_key, timestamp_str, max_trips_per_type=25):
    print("Fetching live BKK vehicles (vehicles-for-location)...")
    url_vehicles = "https://go.bkk.hu/api/query/v1/ws/otp/api/where/vehicles-for-location.json"
    params = {
        "lat": 47.4979,
        "lon": 19.0402,
        "radius": 15000,
        "includeReferences": "routes,trips",
        "key": api_key,
    }
    resp = requests.get(url_vehicles, params=params, timeout=30)
    resp.raise_for_status()
    v_json = resp.json()

    # Archive raw JSON to landing zone
    raw_v_path = os.path.join(RAW_FUTAR_DIR, f"vehicles_{timestamp_str}.json")
    with open(raw_v_path, "w", encoding="utf-8") as f:
        json.dump(v_json, f, ensure_ascii=False)

    vehicles = v_json.get("data", {}).get("list", [])
    print(f"  Found {len(vehicles)} total active vehicles.")

    # Group surface vehicles (BUS, TRAM, TROLLEYBUS) that have a tripId
    by_type = {"BUS": [], "TRAM": [], "TROLLEYBUS": []}
    for v in vehicles:
        v_type = v.get("vehicleRouteType")
        if v_type in by_type and v.get("tripId"):
            by_type[v_type].append(v)

    sampled_vehicles = []
    for v_type, v_list in by_type.items():
        sample_size = min(len(v_list), max_trips_per_type)
        sampled_vehicles.extend(random.sample(v_list, sample_size))
        print(f"  Sampling {sample_size} / {len(v_list)} active {v_type} vehicles...")

    # Query trip-details to get scheduled vs predicted arrival times (delays)
    url_trip = "https://go.bkk.hu/api/query/v1/ws/otp/api/where/trip-details.json"
    rows_to_insert = []
    trip_details_archive = []

    for v in sampled_vehicles:
        trip_id = v.get("tripId")
        route_id = v.get("routeId")
        v_type = v.get("vehicleRouteType")
        loc = v.get("location", {})
        lat = loc.get("lat")
        lon = loc.get("lon")
        current_seq = v.get("stopSequence")

        try:
            t_resp = requests.get(
                url_trip,
                params={"tripId": trip_id, "includeReferences": "false", "key": api_key},
                timeout=15,
            )
            if t_resp.status_code != 200:
                continue
            t_data = t_resp.json().get("data", {}).get("entry", {})
            if not t_data:
                continue

            trip_details_archive.append({"tripId": trip_id, "entry": t_data})
            stop_times = t_data.get("stopTimes", [])
            if not stop_times:
                continue

            # Find matching stopSequence, or fall back to first stop with prediction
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
                continue

            stop_id = target_st.get("stopId") or v.get("stopId")
            sched = target_st.get("arrivalTime") or target_st.get("departureTime")
            pred = target_st.get("predictedArrivalTime") or target_st.get("predictedDepartureTime")
            status = str(t_data.get("status", "")).upper()
            is_cancelled = (status == "CANCELED")

            if sched is not None and pred is not None:
                delay_sec = int(pred - sched)
            else:
                delay_sec = None

            rows_to_insert.append((
                trip_id,
                route_id,
                stop_id,
                v_type,
                lat,
                lon,
                sched,
                pred,
                delay_sec,
                is_cancelled,
            ))
            time.sleep(0.05)  # Gentle rate limiting
        except Exception as e:
            print(f"  Warning: failed trip {trip_id}: {e}")

    # Save raw trip-details batch
    raw_t_path = os.path.join(RAW_FUTAR_DIR, f"trip_details_{timestamp_str}.json")
    with open(raw_t_path, "w", encoding="utf-8") as f:
        json.dump(trip_details_archive, f, ensure_ascii=False)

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
        "hourly": "temperature_2m,precipitation,wind_speed_10m,visibility",
        "timezone": "Europe/Budapest",
        "forecast_days": 1,
    }
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    w_json = resp.json()

    # Archive raw JSON
    raw_w_path = os.path.join(RAW_WEATHER_DIR, f"weather_{timestamp_str}.json")
    with open(raw_w_path, "w", encoding="utf-8") as f:
        json.dump(w_json, f, ensure_ascii=False)

    if not isinstance(w_json, list):
        w_json = [w_json]

    current_hour_str = datetime.now().strftime("%Y-%m-%dT%H:00")
    weather_rows = []

    for idx, district_resp in enumerate(w_json):
        district_name = df_dist.iloc[idx]["kerulet"]
        hourly = district_resp.get("hourly", {})
        times = hourly.get("time", [])

        if current_hour_str in times:
            h_idx = times.index(current_hour_str)
        else:
            h_idx = min(datetime.now().hour, len(times) - 1)

        weather_rows.append((
            times[h_idx].replace("T", " "),
            district_name,
            hourly["temperature_2m"][h_idx],
            hourly["precipitation"][h_idx],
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
                        precipitation_mm, wind_speed_kmh, visibility_m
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