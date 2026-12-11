import os
import math
import gzip
import json
import random
import argparse
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

# --- Paths & Defaults ---
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_FUTAR_DIR = os.path.join(BASE_DIR, "raw_data", "futar")
RAW_WEATHER_DIR = os.path.join(BASE_DIR, "raw_data", "weather")
DISTRICTS_CSV = os.path.join(BASE_DIR, "raw_data", "budapest_keruletek.csv")
ENV_PATH = os.path.join(BASE_DIR, ".env")

BP_TZ = ZoneInfo("Europe/Budapest")
DEFAULT_BBOX = "47.25,47.70,18.85,19.40"  # min_lat,max_lat,min_lon,max_lon (Budapest + outer HÉV)
MAX_BKK_API_RADIUS_M = 25000

os.makedirs(RAW_FUTAR_DIR, exist_ok=True)
os.makedirs(RAW_WEATHER_DIR, exist_ok=True)


def load_env_file():
    """Read key=value pairs from .env without requiring external packages."""
    env_vars = {}
    if not os.path.exists(ENV_PATH):
        return env_vars
    with open(ENV_PATH, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            env_vars[key.strip()] = val.strip().strip('"').strip("'")
    return env_vars


def get_config(key, env_file_vars, default=None):
    return os.environ.get(key) or env_file_vars.get(key) or default


def get_db_config(env_file_vars):
    return {
        "host": get_config("DB_HOST", env_file_vars, "localhost"),
        "port": int(get_config("DB_PORT", env_file_vars, "5432")),
        "dbname": get_config("DB_NAME", env_file_vars, "bkk_meteo"),
        "user": get_config("DB_USER", env_file_vars, "bi_user"),
        "password": get_config("DB_PASSWORD", env_file_vars, "bi_pass"),
    }


def load_api_key(env_file_vars):
    key = get_config("BKK_API_KEY", env_file_vars)
    if not key:
        raise ValueError(f"BKK_API_KEY not found in environment or {ENV_PATH}")
    return key


def parse_bbox(bbox_str):
    parts = [float(p.strip()) for p in bbox_str.split(",")]
    if len(parts) != 4:
        raise ValueError("bbox must have 4 comma-separated floats: min_lat,max_lat,min_lon,max_lon")
    min_lat, max_lat, min_lon, max_lon = parts
    if min_lat >= max_lat or min_lon >= max_lon:
        raise ValueError("Invalid bbox: expected min_lat < max_lat and min_lon < max_lon")
    return min_lat, max_lat, min_lon, max_lon


def bbox_to_center_radius(min_lat, max_lat, min_lon, max_lon):
    """Compute bounding-box center (lat, lon) and covering radius in meters (clamped to API limit)."""
    center_lat = (min_lat + max_lat) / 2.0
    center_lon = (min_lon + max_lon) / 2.0
    dlat_m = ((max_lat - min_lat) / 2.0) * 111320.0
    dlon_m = ((max_lon - min_lon) / 2.0) * 111320.0 * math.cos(math.radians(center_lat))
    radius_m = int(math.ceil(math.hypot(dlat_m, dlon_m)))
    return round(center_lat, 5), round(center_lon, 5), min(MAX_BKK_API_RADIUS_M, max(1000, radius_m))


def save_gzip_json(path, data):
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)


def fetch_single_trip(v, api_key, session, arrival_window_min=0, now_ts=None):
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

        if arrival_window_min > 0 and sched is not None and now_ts is not None:
            sched_sec = sched // 1000 if sched > 1e11 else sched
            if abs(sched_sec - now_ts) > arrival_window_min * 60:
                return None, None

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


def fetch_bkk_data(api_key, timestamp_str, bbox, surface_limits, workers=5, arrival_window_min=0):
    min_lat, max_lat, min_lon, max_lon = bbox
    center_lat, center_lon, radius_m = bbox_to_center_radius(min_lat, max_lat, min_lon, max_lon)
    print(
        f"Fetching live BKK vehicles (bbox=[{min_lat},{max_lat},{min_lon},{max_lon}], "
        f"center=({center_lat},{center_lon}), radius={radius_m}m)..."
    )
    url_vehicles = "https://go.bkk.hu/api/query/v1/ws/otp/api/where/vehicles-for-location.json"
    params = {
        "lat": center_lat,
        "lon": center_lon,
        "radius": radius_m,
        "includeReferences": "routes,trips",
        "key": api_key,
    }
    resp = requests.get(url_vehicles, params=params, timeout=30)
    resp.raise_for_status()
    v_json = resp.json()

    save_gzip_json(os.path.join(RAW_FUTAR_DIR, f"vehicles_{timestamp_str}.json.gz"), v_json)

    vehicles = v_json.get("data", {}).get("list", [])
    print(f"  Found {len(vehicles)} total active vehicles in radius.")

    # Group surface vehicles strictly inside the configured bounding box
    by_type = {k: [] for k in surface_limits}
    for v in vehicles:
        v_type = v.get("vehicleRouteType")
        loc = v.get("location", {})
        v_lat, v_lon = loc.get("lat"), loc.get("lon")
        if (
            v_type in by_type
            and v.get("tripId")
            and v_lat is not None
            and v_lon is not None
            and min_lat <= v_lat <= max_lat
            and min_lon <= v_lon <= max_lon
        ):
            by_type[v_type].append(v)

    sampled_vehicles = []
    for v_type, v_list in by_type.items():
        if not v_list:
            continue
        limit = surface_limits[v_type]
        chosen = v_list if (limit is None or len(v_list) <= limit) else random.sample(v_list, limit)
        sampled_vehicles.extend(chosen)
        print(f"  Collecting {len(chosen)} / {len(v_list)} active {v_type} vehicles in bbox...")

    rows_to_insert = []
    trip_details_archive = []
    now_ts = int(datetime.now(tz=BP_TZ).timestamp())

    with requests.Session() as session:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [
                executor.submit(fetch_single_trip, v, api_key, session, arrival_window_min, now_ts)
                for v in sampled_vehicles
            ]
            for fut in as_completed(futures):
                row, raw_entry = fut.result()
                if row:
                    rows_to_insert.append(row)
                    trip_details_archive.append(raw_entry)

    save_gzip_json(os.path.join(RAW_FUTAR_DIR, f"trip_details_{timestamp_str}.json.gz"), trip_details_archive)
    return rows_to_insert


def fetch_weather_data(timestamp_str, bbox, districts_filter=None, past_hours=1, start_date=None, end_date=None):
    min_lat, max_lat, min_lon, max_lon = bbox
    df_dist = pd.read_csv(DISTRICTS_CSV)

    # Filter districts by bounding box and optional explicit district list
    mask = (
        df_dist["center_lat"].between(min_lat, max_lat)
        & df_dist["center_lon"].between(min_lon, max_lon)
    )
    if districts_filter:
        allowed = {d.strip().upper() for d in districts_filter.split(",") if d.strip()}
        mask &= df_dist["kerulet"].astype(str).str.upper().isin(allowed)

    df_dist = df_dist[mask].reset_index(drop=True)
    if df_dist.empty:
        print("  [WARN] No Budapest districts matched the configured bbox/district filter.")
        return []

    lats = ",".join(df_dist["center_lat"].astype(str).tolist())
    lons = ",".join(df_dist["center_lon"].astype(str).tolist())
    hourly_vars = "temperature_2m,precipitation,rain,snowfall,weather_code,wind_speed_10m,visibility"

    use_archive = bool(start_date and end_date)
    if use_archive:
        print(f"Fetching Open-Meteo HISTORICAL weather ({start_date}..{end_date}) for {len(df_dist)} districts...")
        url = "https://archive-api.open-meteo.com/v1/archive"
        params = {
            "latitude": lats,
            "longitude": lons,
            "start_date": start_date,
            "end_date": end_date,
            "hourly": hourly_vars,
            "timezone": "Europe/Budapest",
        }
    else:
        past_days = max(0, math.ceil(max(0, past_hours - 1) / 24.0))
        print(f"Fetching Open-Meteo hourly weather (past_hours={past_hours}) for {len(df_dist)} districts...")
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": lats,
            "longitude": lons,
            "hourly": hourly_vars,
            "timezone": "Europe/Budapest",
            "past_days": past_days,
            "forecast_days": 1,
        }

    resp = requests.get(url, params=params, timeout=35)
    resp.raise_for_status()
    w_json = resp.json()

    save_gzip_json(os.path.join(RAW_WEATHER_DIR, f"weather_{timestamp_str}.json.gz"), w_json)

    if not isinstance(w_json, list):
        w_json = [w_json]

    now_bp = datetime.now(tz=BP_TZ).replace(minute=0, second=0, microsecond=0)
    window_start_str = (now_bp - timedelta(hours=max(1, past_hours) - 1)).strftime("%Y-%m-%dT%H:00")
    window_end_str = now_bp.strftime("%Y-%m-%dT%H:00")

    weather_rows = []
    for idx, district_resp in enumerate(w_json):
        district_name = df_dist.iloc[idx]["kerulet"]
        hourly = district_resp.get("hourly", {})
        times = hourly.get("time", [])
        if not times:
            continue

        if use_archive:
            selected_indices = list(range(len(times)))
        else:
            selected_indices = [
                i for i, t in enumerate(times) if window_start_str <= t <= window_end_str
            ]
            if not selected_indices:
                selected_indices = [min(now_bp.hour, len(times) - 1)]

        for h_idx in selected_indices:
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


def parse_args(env_file_vars):
    parser = argparse.ArgumentParser(
        description="Job_Extract_Futar_Weather: Parameterized BKK FUTÁR & Open-Meteo collector."
    )
    parser.add_argument(
        "--mode",
        choices=["all", "futar", "weather"],
        default=get_config("COLLECT_MODE", env_file_vars, "all"),
        help="Data source(s) to collect: all (default), futar (10-min job), or weather (hourly job).",
    )
    parser.add_argument(
        "--bbox",
        default=get_config("BKK_BBOX", env_file_vars, DEFAULT_BBOX),
        help="Bounding box as 'min_lat,max_lat,min_lon,max_lon' (default: Budapest 47.25,47.70,18.85,19.40).",
    )
    parser.add_argument(
        "--districts",
        default=get_config("BKK_DISTRICTS", env_file_vars),
        help="Optional comma-separated Budapest district list (e.g. 'V,VI,VII,VIII') for weather collection.",
    )
    parser.add_argument(
        "--past-hours",
        type=int,
        default=int(get_config("WEATHER_PAST_HOURS", env_file_vars, "1")),
        help="Rolling weather time window in hours ending at the current Budapest hour (default: 1).",
    )
    parser.add_argument(
        "--start-date",
        default=get_config("WEATHER_START_DATE", env_file_vars),
        help="Optional historical weather start date (YYYY-MM-DD); uses Open-Meteo Archive API when paired with --end-date.",
    )
    parser.add_argument(
        "--end-date",
        default=get_config("WEATHER_END_DATE", env_file_vars),
        help="Optional historical weather end date (YYYY-MM-DD); uses Open-Meteo Archive API when paired with --start-date.",
    )
    parser.add_argument(
        "--arrival-window-min",
        type=int,
        default=int(get_config("FUTAR_ARRIVAL_WINDOW_MIN", env_file_vars, "0")),
        help="Optional FUTÁR scheduled arrival time window in ±minutes around now (0 = no filter).",
    )
    parser.add_argument(
        "--bus-limit",
        type=int,
        default=int(get_config("FUTAR_BUS_LIMIT", env_file_vars, "150")),
        help="Max BUS vehicles sampled per run (0 = unlimited, default: 150).",
    )
    parser.add_argument(
        "--tram-limit",
        type=int,
        default=int(get_config("FUTAR_TRAM_LIMIT", env_file_vars, "100")),
        help="Max TRAM vehicles sampled per run (0 = unlimited, default: 100).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=int(get_config("FUTAR_WORKERS", env_file_vars, "5")),
        help="Concurrent worker threads for BKK trip-details requests (default: 5).",
    )
    return parser.parse_args()


def main():
    env_file_vars = load_env_file()
    args = parse_args(env_file_vars)
    bbox = parse_bbox(args.bbox)
    db_config = get_db_config(env_file_vars)

    if bool(args.start_date) != bool(args.end_date):
        raise ValueError("Both --start-date and --end-date must be specified together.")

    timestamp_str = datetime.now(tz=BP_TZ).strftime("%Y%m%d_%H%M%S")
    surface_limits = {
        "BUS": None if args.bus_limit <= 0 else args.bus_limit,
        "TRAM": None if args.tram_limit <= 0 else args.tram_limit,
        "TROLLEYBUS": None,
        "SUBURBAN_RAILWAY": None,
        "FERRY": None,
    }

    futar_rows = []
    weather_rows = []

    if args.mode in ("all", "futar"):
        api_key = load_api_key(env_file_vars)
        futar_rows = fetch_bkk_data(
            api_key,
            timestamp_str,
            bbox=bbox,
            surface_limits=surface_limits,
            workers=max(1, args.workers),
            arrival_window_min=max(0, args.arrival_window_min),
        )

    if args.mode in ("all", "weather"):
        weather_rows = fetch_weather_data(
            timestamp_str,
            bbox=bbox,
            districts_filter=args.districts,
            past_hours=max(1, args.past_hours),
            start_date=args.start_date,
            end_date=args.end_date,
        )

    conn = psycopg2.connect(**db_config)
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
        print(
            f"SUCCESS [{args.mode}]: Inserted {len(futar_rows)} BKK delay rows "
            f"and {len(weather_rows)} weather rows into staging!"
        )
    finally:
        conn.close()


if __name__ == "__main__":
    main()