import os
import requests
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FUTAR_CSV = os.path.join(BASE_DIR, "raw_data", "snow_futar.csv")
WEATHER_CSV = os.path.join(BASE_DIR, "raw_data", "snow_weather.csv")
DISTRICTS_CSV = os.path.join(BASE_DIR, "raw_data", "budapest_keruletek.csv")

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "bkk_meteo",
    "user": "bi_user",
    "password": "bi_pass",
}


def main():
    if not os.path.exists(FUTAR_CSV) or not os.path.exists(WEATHER_CSV):
        raise FileNotFoundError("Missing snow_futar.csv or snow_weather.csv in raw_data/ folder!")

    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            # 1. Ensure staging columns exist
            cur.execute("""
                ALTER TABLE staging.raw_weather
                ADD COLUMN IF NOT EXISTS rain_mm DOUBLE PRECISION DEFAULT 0,
                ADD COLUMN IF NOT EXISTS snowfall_cm DOUBLE PRECISION DEFAULT 0,
                ADD COLUMN IF NOT EXISTS weather_code INTEGER DEFAULT 0;
            """)

            # 2. Ingest BKK Transit Data
            print("1. Ingesting BKK snow data into staging.raw_futar...")
            df_f = pd.read_csv(FUTAR_CSV)
            futar_rows = []
            for _, r in df_f.iterrows():
                sched = int(r["scheduled_arrival"])
                pred = int(r["predicted_arrival"]) if pd.notna(r["predicted_arrival"]) else None
                delay = int(r["delay_sec"]) if pd.notna(r["delay_sec"]) else None
                futar_rows.append((
                    str(r["trip_id"]),
                    str(r["route_id"]),
                    str(r["stop_id"]),
                    str(r["vehicle_type"]),
                    float(r["lat"]),
                    float(r["lon"]),
                    sched,
                    pred,
                    delay,
                    bool(r["is_cancelled"]),
                ))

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
            print(f"   [OK] Inserted {len(futar_rows)} BKK rows.")

            # 3. Backfill Meteorological Weather Data from Open-Meteo
            print("2. Backfilling exact Open-Meteo snowfall & weather codes...")
            df_w_raw = pd.read_csv(WEATHER_CSV)
            captured_hours = set(df_w_raw["weather_hour"].dropna().unique())
            df_dist = pd.read_csv(DISTRICTS_CSV)
            lats = ",".join(df_dist["center_lat"].astype(str).tolist())
            lons = ",".join(df_dist["center_lon"].astype(str).tolist())

            weather_rows = []
            api_success = False

            try:
                url = "https://api.open-meteo.com/v1/forecast"
                params = {
                    "latitude": lats,
                    "longitude": lons,
                    "hourly": "temperature_2m,precipitation,rain,snowfall,weather_code,wind_speed_10m,visibility",
                    "timezone": "Europe/Budapest",
                    "past_days": 1,
                    "forecast_days": 1,
                }
                r = requests.get(url, params=params, timeout=35)
                r.raise_for_status()
                w_json = r.json()
                if not isinstance(w_json, list):
                    w_json = [w_json]

                for idx, d_resp in enumerate(w_json):
                    d_name = df_dist.iloc[idx]["kerulet"]
                    hourly = d_resp.get("hourly", {})
                    times = [t.replace("T", " ") for t in hourly.get("time", [])]
                    for h_idx, t_str in enumerate(times):
                        if t_str in captured_hours:
                            weather_rows.append((
                                t_str,
                                d_name,
                                float(hourly["temperature_2m"][h_idx]),
                                float(hourly["precipitation"][h_idx]),
                                float(hourly.get("rain", [0] * len(times))[h_idx]),
                                float(hourly.get("snowfall", [0] * len(times))[h_idx]),
                                int(hourly.get("weather_code", [0] * len(times))[h_idx]),
                                float(hourly["wind_speed_10m"][h_idx]),
                                float(hourly["visibility"][h_idx]),
                            ))
                api_success = True
                print(f"   [OK] Fetched official meteorological records for {len(captured_hours)} hours across all 23 districts.")
            except Exception as e:
                print(f"   [WARN] Open-Meteo backfill query failed ({e}), falling back to local CSV records...")

            # Fallback to local CSV if API is unreachable
            if not api_success or not weather_rows:
                weather_rows = []
                for _, r in df_w_raw.drop_duplicates(subset=["weather_hour", "district"]).iterrows():
                    temp = float(r["temperature_c"])
                    prec = float(r["precipitation_mm"])
                    # Standard meteorological rule: precipitation at <= 1.0 °C is snow
                    snow = prec * 1.0 if (prec > 0 and temp <= 1.0) else 0.0
                    rain = prec if (prec > 0 and temp > 1.0) else 0.0
                    wcode = 71 if snow > 0 else (61 if rain > 0 else 0)
                    weather_rows.append((
                        str(r["weather_hour"]),
                        str(r["district"]),
                        temp,
                        prec,
                        rain,
                        snow,
                        wcode,
                        float(r["wind_speed_kmh"]),
                        float(r["visibility_m"]),
                    ))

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
            print(f"   [OK] Inserted {len(weather_rows)} enriched weather rows.")

        conn.commit()
        print("\nSUCCESS: All snow data imported and staging enriched successfully!")
    finally:
        conn.close()


if __name__ == "__main__":
    main()