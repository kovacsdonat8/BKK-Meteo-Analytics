import os
import math
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GTFS_DIR = os.path.join(BASE_DIR, "raw_data", "gtfs")
DISTRICTS_CSV = os.path.join(BASE_DIR, "raw_data", "budapest_keruletek.csv")

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "bkk_meteo",
    "user": "bi_user",
    "password": "bi_pass",
}

BP_TZ = ZoneInfo("Europe/Budapest")
HU_DAYS = ["Hétfő", "Kedd", "Szerda", "Csütörtök", "Péntek", "Szombat", "Vasárnap"]

# --- Helper Classification Functions ---
def strip_bkk(val):
    if val is None or pd.isna(val):
        return None
    s = str(val).strip()
    return s[4:] if s.startswith("BKK_") else s

def map_vehicle_type(v):
    mapping = {
        "BUS": "Autóbusz",
        "TRAM": "Villamos",
        "TROLLEYBUS": "Trolibusz",
        "SUBURBAN_RAILWAY": "HÉV",
        "RAIL": "HÉV / Vasút",
        "FERRY": "Hajó",
        "COACH": "Elővárosi busz",
    }
    return mapping.get(str(v).upper(), "Egyéb")

def get_peak_category(hour):
    if 6 <= hour <= 9:
        return "Reggeli csúcs"
    elif 10 <= hour <= 14:
        return "Napközbeni"
    elif 15 <= hour <= 19:
        return "Délutáni csúcs"
    return "Éjszakai"

def get_temp_band(t):
    if t < 0:
        return "Fagypont alatt (<0 °C)"
    elif t < 10:
        return "Hideg (0–10 °C)"
    elif t < 20:
        return "Mérsékelt (10–20 °C)"
    return "Meleg (>=20 °C)"

def get_precip_band(p, temp_c=None, snow_cm=0.0, rain_mm=0.0, weather_code=0):
    if weather_code in {66, 67, 56, 57}:
        return "Ónos eső"
    if weather_code in {71, 73, 75, 77, 85, 86} or (snow_cm is not None and snow_cm > 0):
        if rain_mm is not None and rain_mm > 0.5:
            return "Havas eső"
        return "Intenzív havazás" if (snow_cm is not None and snow_cm >= 1.0) else "Havazás"
    if (rain_mm is not None and rain_mm > 0) or (p is not None and p > 0 and temp_c is not None and temp_c > 2.0):
        return "Gyenge eső (<3 mm/h)" if p <= 3.0 else "Intenzív eső (>3 mm/h)"
    if p is not None and p > 0:
        if temp_c is not None and temp_c <= 1.0:
            return "Havazás"
        return "Havas eső"
    return "Száraz"

def get_wind_band(w):
    if w is None or w < 15:
        return "Gyenge (<15 km/h)"
    elif w <= 30:
        return "Mérsékelt (15–30 km/h)"
    return "Erős (>30 km/h)"

def get_delay_category(sec):
    if sec is None:
        return "Ismeretlen"
    if sec < 120:
        return "Pontos (<120 mp)"
    elif sec <= 300:
        return "Mérsékelt (120–300 mp)"
    return "Kritikus (>300 mp)"

def nearest_district(lat, lon, districts_list):
    best_dist = float("inf")
    best_kerulet, best_suly = "V", 1.0
    cos_lat = math.cos(math.radians(47.5))
    for kerulet, c_lat, c_lon, suly in districts_list:
        d = ((lat - c_lat) ** 2) + (((lon - c_lon) * cos_lat) ** 2)
        if d < best_dist:
            best_dist = d
            best_kerulet, best_suly = kerulet, suly
    return best_kerulet, best_suly

def main():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            # Ensure keses_kategoria column exists on fact table (matches spec)
            cur.execute("""
                ALTER TABLE dwh.fact_jarat_teljesitmeny
                ADD COLUMN IF NOT EXISTS keses_kategoria VARCHAR(30);
            """)

            # ---------------------------------------------------------
            # 1. LOAD STATIC GTFS & KSH FILES INTO STAGING (UTF-8)
            # ---------------------------------------------------------
            print("1. Loading static GTFS & KSH data into staging...")
            df_routes = pd.read_csv(os.path.join(GTFS_DIR, "routes.txt"), encoding="utf-8", dtype=str)
            df_stops = pd.read_csv(os.path.join(GTFS_DIR, "stops.txt"), encoding="utf-8", dtype={"stop_id": str, "stop_name": str})
            df_dist = pd.read_csv(DISTRICTS_CSV, encoding="utf-8")

            cur.execute("TRUNCATE TABLE staging.gtfs_routes, staging.gtfs_stops, staging.ksh_keruletek;")

            route_rows = [
                (
                    str(r["route_id"]).strip(),
                    str(r["agency_id"]).strip() if pd.notna(r.get("agency_id")) else "BKK",
                    str(r["route_short_name"]).strip() if pd.notna(r.get("route_short_name")) else "",
                    str(r["route_desc"]).strip()[:255] if pd.notna(r.get("route_desc")) else "",
                    int(r["route_type"]) if pd.notna(r.get("route_type")) else 3,
                )
                for _, r in df_routes.iterrows()
            ]
            execute_values(
                cur,
                "INSERT INTO staging.gtfs_routes (route_id, agency_id, route_short_name, route_long_name, route_type) VALUES %s ON CONFLICT (route_id) DO NOTHING",
                route_rows,
            )

            stop_rows = [
                (
                    str(s["stop_id"]).strip(),
                    str(s["stop_name"]).strip()[:255] if pd.notna(s.get("stop_name")) else "Ismeretlen",
                    float(s["stop_lat"]) if pd.notna(s.get("stop_lat")) else None,
                    float(s["stop_lon"]) if pd.notna(s.get("stop_lon")) else None,
                )
                for _, s in df_stops.iterrows()
            ]
            execute_values(
                cur,
                "INSERT INTO staging.gtfs_stops (stop_id, stop_name, stop_lat, stop_lon) VALUES %s ON CONFLICT (stop_id) DO NOTHING",
                stop_rows,
            )

            dist_rows = [
                (r["kerulet"], float(r["nepsuruseg"]), float(r["forgalmi_suly"]), float(r["center_lat"]), float(r["center_lon"]))
                for _, r in df_dist.iterrows()
            ]
            execute_values(
                cur,
                "INSERT INTO staging.ksh_keruletek (kerulet, nepsuruseg, forgalmi_suly, center_lat, center_lon) VALUES %s ON CONFLICT (kerulet) DO NOTHING",
                dist_rows,
            )
            print(f"   Loaded {len(route_rows)} routes, {len(stop_rows)} stops, {len(dist_rows)} districts.")

            # ---------------------------------------------------------
            # 2. EXTRACT & CLEAN RAW FUTAR + WEATHER FROM STAGING
            # ---------------------------------------------------------
            print("2. Cleaning & transforming raw_futar and raw_weather...")
            cur.execute("""
                SELECT DISTINCT ON (trip_id, stop_id, scheduled_arrival)
                    id, collected_at, trip_id, route_id, stop_id, vehicle_type,
                    lat, lon, scheduled_arrival, predicted_arrival, delay_sec, is_cancelled
                FROM staging.raw_futar
                ORDER BY trip_id, stop_id, scheduled_arrival, collected_at DESC;
            """)
            raw_futar = cur.fetchall()
            futar_cols = ["id", "collected_at", "trip_id", "route_id", "stop_id", "vehicle_type",
                          "lat", "lon", "scheduled_arrival", "predicted_arrival", "delay_sec", "is_cancelled"]
            df_futar = pd.DataFrame(raw_futar, columns=futar_cols)
            initial_count = len(df_futar)

            # Filter out invalid Budapest GPS & extreme technical delays (>120 min = 7200 sec)
            ALLOWED_TYPES = {"BUS", "TRAM", "TROLLEYBUS", "SUBURBAN_RAILWAY", "FERRY"}
            df_futar = df_futar[
                df_futar["vehicle_type"].isin(ALLOWED_TYPES) &
                df_futar["lat"].between(47.25, 47.70) &
                df_futar["lon"].between(18.85, 19.40) &
                df_futar["scheduled_arrival"].notna() &
                (df_futar["delay_sec"].isna() | df_futar["delay_sec"].between(-600, 3600))
            ].copy()
            filtered_out = initial_count - len(df_futar)
            print(f"   Deduplicated rows: {initial_count} | Filtered invalid GPS/outliers: {filtered_out} | Clean rows: {len(df_futar)}")

            # Strip BKK_ prefix
            df_futar["clean_route_id"] = df_futar["route_id"].apply(strip_bkk)
            df_futar["clean_stop_id"] = df_futar["stop_id"].apply(strip_bkk)

            # Deduplicate hourly weather per district
            cur.execute("""
                SELECT DISTINCT ON (weather_hour, district)
                    weather_hour, district, temperature_c, precipitation_mm,
                    COALESCE(rain_mm, 0), COALESCE(snowfall_cm, 0), COALESCE(weather_code, 0),
                    wind_speed_kmh, visibility_m
                FROM staging.raw_weather
                ORDER BY weather_hour, district, collected_at DESC;
            """)
            weather_map = {}
            for wh, dist, temp, prec, rain, snow, wcode, wind, vis in cur.fetchall():
                weather_map[(wh.strftime("%Y-%m-%d %H:00"), dist)] = (temp, prec, rain, snow, wcode, wind, vis)

            # Build quick GTFS lookup dicts
            routes_lookup = {
                r[0]: {"short_name": r[2], "agency": r[1]} for r in route_rows
            }
            stops_lookup = {
                s[0]: {"name": s[1], "lat": s[2], "lon": s[3]} for s in stop_rows
            }

            # ---------------------------------------------------------
            # 3. REBUILD DWH STAR SCHEMA (DIMENSIONS & FACT)
            # ---------------------------------------------------------
            print("3. Populating DWH Star Schema tables...")
            cur.execute("""
                TRUNCATE TABLE
                    dwh.fact_jarat_teljesitmeny,
                    dwh.dim_idopont,
                    dwh.dim_jarat,
                    dwh.dim_megallo,
                    dwh.dim_idojaras
                RESTART IDENTITY CASCADE;
            """)

            dim_idopont_cache = {}
            dim_jarat_cache = {}
            dim_megallo_cache = {}
            dim_idojaras_cache = {}
            fact_rows = []
            districts_list = [
                (r.kerulet, float(r.center_lat), float(r.center_lon), float(r.forgalmi_suly))
                for r in df_dist.itertuples(index=False)
            ]
            latest_weather_by_district = {}
            for (_, dist), vals in weather_map.items():
                latest_weather_by_district[dist] = vals

            for row in df_futar.itertuples(index=False):
                # Convert UNIX timestamp to Europe/Budapest local time
                sched_ts = int(row.scheduled_arrival)
                if sched_ts > 1e11:
                    sched_ts //= 1000
                sched_dt = datetime.fromtimestamp(sched_ts, tz=timezone.utc).astimezone(BP_TZ)

                pred_dt = None
                if pd.notna(row.predicted_arrival):
                    pred_ts = int(row.predicted_arrival)
                    if pred_ts > 1e11:
                        pred_ts //= 1000
                    pred_dt = datetime.fromtimestamp(pred_ts, tz=timezone.utc).astimezone(BP_TZ)

                # --- Dim Idopont ---
                dp_key = (sched_dt.date(), sched_dt.hour)
                if dp_key not in dim_idopont_cache:
                    cur.execute(
                        """
                        INSERT INTO dwh.dim_idopont (datum, ev, honap, nap_neve, ora, munkanap_e, csucsido_kategoria)
                        VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING datum_id;
                        """,
                        (
                            sched_dt.date(),
                            sched_dt.year,
                            sched_dt.month,
                            HU_DAYS[sched_dt.weekday()],
                            sched_dt.hour,
                            sched_dt.weekday() < 5,
                            get_peak_category(sched_dt.hour),
                        ),
                    )
                    dim_idopont_cache[dp_key] = cur.fetchone()[0]
                datum_id = dim_idopont_cache[dp_key]

                # --- Dim Jarat ---
                r_id = row.clean_route_id or "UNKNOWN"
                if r_id not in dim_jarat_cache:
                    r_meta = routes_lookup.get(r_id, {})
                    viszonylat = r_meta.get("short_name") or r_id
                    uzemelteto = r_meta.get("agency") or "BKK"
                    cur.execute(
                        """
                        INSERT INTO dwh.dim_jarat (bkk_route_id, viszonylat_jelzes, jarmutipus, uzemelteto)
                        VALUES (%s, %s, %s, %s) RETURNING jarat_id;
                        """,
                        (r_id, viszonylat, map_vehicle_type(row.vehicle_type), uzemelteto),
                    )
                    dim_jarat_cache[r_id] = cur.fetchone()[0]
                jarat_id = dim_jarat_cache[r_id]

                # --- Dim Megallo ---
                s_id = row.clean_stop_id or "UNKNOWN"
                if s_id not in dim_megallo_cache:
                    s_meta = stops_lookup.get(s_id, {})
                    s_lat = s_meta.get("lat") or float(row.lat)
                    s_lon = s_meta.get("lon") or float(row.lon)
                    s_name = s_meta.get("name") or f"Megálló {s_id}"
                    kerulet, suly = nearest_district(s_lat, s_lon, districts_list)
                    cur.execute(
                        """
                        INSERT INTO dwh.dim_megallo (bkk_stop_id, megallo_nev, lat, lon, kerulet, forgalmi_suly, vegallomas_e)
                        VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING megallo_id;
                        """,
                        (s_id, s_name, s_lat, s_lon, kerulet, suly, False),
                    )
                    dim_megallo_cache[s_id] = (cur.fetchone()[0], kerulet)
                megallo_id, kerulet = dim_megallo_cache[s_id]

                # --- Dim Idojaras (Join by hour + district) ---
                hour_key = sched_dt.strftime("%Y-%m-%d %H:00")
                w_vals = weather_map.get((hour_key, kerulet)) or latest_weather_by_district.get(
                    kerulet, (5.0, 0.0, 0.0, 0.0, 0, 10.0, 10000.0)
                )

                temp_c, prec_mm, rain_mm, snow_cm, wcode, wind_kmh, _ = w_vals
                w_key = (
                    get_temp_band(temp_c),
                    get_precip_band(prec_mm, temp_c, snow_cm, rain_mm, wcode),
                    get_wind_band(wind_kmh),
                )
                if w_key not in dim_idojaras_cache:
                    cur.execute(
                        """
                        INSERT INTO dwh.dim_idojaras (homerseklet_sav, csapadek_kategoria, szel_erosseg)
                        VALUES (%s, %s, %s) RETURNING idojaras_id;
                        """,
                        w_key,
                    )
                    dim_idojaras_cache[w_key] = cur.fetchone()[0]
                idojaras_id = dim_idojaras_cache[w_key]

                delay_val = int(row.delay_sec) if pd.notna(row.delay_sec) else None
                fact_rows.append((
                    datum_id,
                    jarat_id,
                    megallo_id,
                    idojaras_id,
                    sched_dt.replace(tzinfo=None),
                    pred_dt.replace(tzinfo=None) if pred_dt else None,
                    delay_val,
                    bool(row.is_cancelled),
                    get_delay_category(delay_val),
                ))

            execute_values(
                cur,
                """
                INSERT INTO dwh.fact_jarat_teljesitmeny (
                    datum_id, jarat_id, megallo_id, idojaras_id,
                    tervezett_erkezes, tenyleges_erkezes, keses_mp,
                    kimaradt_jarat_flag, keses_kategoria
                ) VALUES %s
                """,
                fact_rows,
            )

            # ---------------------------------------------------------
            # 4. AUTOMATED ETL DATA QUALITY TESTS
            # ---------------------------------------------------------
            print("\n4. Running Automated ETL Data Quality Tests...")
            cur.execute("""
                SELECT
                    COUNT(*) AS total_facts,
                    COUNT(*) FILTER (WHERE datum_id IS NULL OR jarat_id IS NULL OR megallo_id IS NULL OR idojaras_id IS NULL) AS null_fks
                FROM dwh.fact_jarat_teljesitmeny;
            """)
            total_facts, null_fks = cur.fetchone()
            assert total_facts > 0, "TEST FAILED: Fact table is empty!"
            assert null_fks == 0, f"TEST FAILED: Found {null_fks} NULL foreign keys!"

            print(f"   [PASS] Fact rows loaded: {total_facts}")
            print(f"   [PASS] Referential integrity (NULL foreign keys): {null_fks}")
            print(f"   [PASS] Dimensions -> dim_idopont: {len(dim_idopont_cache)}, dim_jarat: {len(dim_jarat_cache)}, dim_megallo: {len(dim_megallo_cache)}, dim_idojaras: {len(dim_idojaras_cache)}")

        conn.commit()
        print("\nALL ETL STEPS & QUALITY CHECKS SUCCEEDED!")
    finally:
        conn.close()

if __name__ == "__main__":
    main()