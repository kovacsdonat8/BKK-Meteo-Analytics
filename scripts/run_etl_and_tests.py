import os
import math
import argparse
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

JOB_NAME = "Job_Load_Fact_Performance"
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

# Curated set of Budapest BKK bus/trolleybus routes running predominantly on dedicated bus lanes
# (Rákóczi út–Thököly út, Baross utca, Váci út, Budaörsi út, Üllői út, Kiskörút, Bajcsy-Zsilinszky út, etc.)
BUS_LANE_ROUTES = {
    "5", "7", "7E", "8E", "9", "15", "20E", "30", "30A", "32", "34",
    "40", "40B", "40E", "72", "73", "76", "78", "80", "88", "88A",
    "95", "100E", "105", "106", "107", "108E", "110", "112", "133E",
    "139", "140", "140A", "150", "154", "178", "188", "188E", "200E",
    "210", "210B", "212", "212A", "212B", "230", "240", "272",
}

def has_bus_lane(vehicle_type, viszonylat_jelzes):
    if str(vehicle_type).strip().upper() not in {"BUS", "TROLLEYBUS", "AUTÓBUSZ", "TROLIBUSZ"}:
        return False
    return str(viszonylat_jelzes).strip().upper() in BUS_LANE_ROUTES

def get_wind_band(w):
    if w is None or w < 15:
        return "Gyenge (<15 km/h)"
    elif w <= 30:
        return "Mérsékelt (15–30 km/h)"
    return "Erős (>30 km/h)"

def get_visibility_band(vis_m):
    if vis_m is None or pd.isna(vis_m):
        return "Ismeretlen"
    if vis_m < 1000:
        return "Ködös / Nagyon rossz (<1 km)"
    elif vis_m < 5000:
        return "Korlátozott (1–5 km)"
    return "Jó (>=5 km)"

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
    best_kerulet, best_suly, best_nepsuruseg = "V", 1.0, 8500.0
    cos_lat = math.cos(math.radians(47.5))
    for kerulet, c_lat, c_lon, suly, nepsuruseg in districts_list:
        d = ((lat - c_lat) ** 2) + (((lon - c_lon) * cos_lat) ** 2)
        if d < best_dist:
            best_dist = d
            best_kerulet, best_suly, best_nepsuruseg = kerulet, suly, nepsuruseg
    return best_kerulet, best_suly, best_nepsuruseg

def floats_close(a, b, tol=1e-6):
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    return abs(float(a) - float(b)) <= tol


def ensure_schema_and_indexes(cur):
    """Idempotently ensure PostGIS, SCD columns, metadata tables, and indexes exist on existing DBs."""
    cur.execute("""
        CREATE EXTENSION IF NOT EXISTS postgis;

        ALTER TABLE staging.raw_weather
            ADD COLUMN IF NOT EXISTS rain_mm DOUBLE PRECISION DEFAULT 0,
            ADD COLUMN IF NOT EXISTS snowfall_cm DOUBLE PRECISION DEFAULT 0,
            ADD COLUMN IF NOT EXISTS weather_code INTEGER DEFAULT 0;

        ALTER TABLE staging.gtfs_stops
            ADD COLUMN IF NOT EXISTS geom GEOMETRY(Point, 4326);

        ALTER TABLE staging.ksh_keruletek
            ADD COLUMN IF NOT EXISTS geom GEOMETRY(Point, 4326);

        ALTER TABLE dwh.dim_jarat
            ADD COLUMN IF NOT EXISTS buszsav_e BOOLEAN DEFAULT FALSE,
            ADD COLUMN IF NOT EXISTS valid_from TIMESTAMP NOT NULL DEFAULT NOW(),
            ADD COLUMN IF NOT EXISTS valid_to TIMESTAMP,
            ADD COLUMN IF NOT EXISTS is_current BOOLEAN NOT NULL DEFAULT TRUE;

        UPDATE dwh.dim_jarat SET buszsav_e = FALSE WHERE buszsav_e IS NULL;
        ALTER TABLE dwh.dim_jarat DROP CONSTRAINT IF EXISTS dim_jarat_bkk_route_id_key;

        ALTER TABLE dwh.dim_megallo
            ADD COLUMN IF NOT EXISTS nepsuruseg DOUBLE PRECISION,
            ADD COLUMN IF NOT EXISTS geom GEOMETRY(Point, 4326),
            ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP NOT NULL DEFAULT NOW();

        UPDATE dwh.dim_megallo
        SET geom = ST_SetSRID(ST_MakePoint(lon, lat), 4326)
        WHERE geom IS NULL AND lat IS NOT NULL AND lon IS NOT NULL;

        ALTER TABLE dwh.dim_idojaras
            ADD COLUMN IF NOT EXISTS latotavolsag_kategoria VARCHAR(40) NOT NULL DEFAULT 'Jó (>=5 km)';

        ALTER TABLE dwh.fact_jarat_teljesitmeny
            ADD COLUMN IF NOT EXISTS trip_id VARCHAR(100),
            ADD COLUMN IF NOT EXISTS keses_kategoria VARCHAR(30),
            ADD COLUMN IF NOT EXISTS loaded_at TIMESTAMP NOT NULL DEFAULT NOW();

        -- Clean up any legacy pre-migration fact rows without trip_id before creating unique business-key index
        DO $$
        BEGIN
            IF to_regclass('dwh.fact_predikcio') IS NOT NULL THEN
                DELETE FROM dwh.fact_predikcio
                WHERE fact_id IN (
                    SELECT fact_id FROM dwh.fact_jarat_teljesitmeny WHERE trip_id IS NULL
                );
            END IF;
            DELETE FROM dwh.fact_jarat_teljesitmeny WHERE trip_id IS NULL;
        END $$;

        CREATE TABLE IF NOT EXISTS dwh.etl_watermark (
            job_name VARCHAR(100) PRIMARY KEY,
            last_processed_id BIGINT NOT NULL DEFAULT 0,
            last_run_at TIMESTAMP NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS dwh.etl_run_log (
            run_id SERIAL PRIMARY KEY,
            job_name VARCHAR(100) NOT NULL,
            started_at TIMESTAMP NOT NULL DEFAULT NOW(),
            finished_at TIMESTAMP,
            mode VARCHAR(20) NOT NULL,
            staging_rows_read INTEGER DEFAULT 0,
            staging_rows_filtered INTEGER DEFAULT 0,
            facts_upserted INTEGER DEFAULT 0,
            dim_jarat_scd2_inserted INTEGER DEFAULT 0,
            dim_jarat_scd2_versioned INTEGER DEFAULT 0,
            dim_megallo_scd1_inserted INTEGER DEFAULT 0,
            dim_megallo_scd1_updated INTEGER DEFAULT 0,
            dq_passed BOOLEAN DEFAULT FALSE
        );

        CREATE INDEX IF NOT EXISTS idx_raw_futar_dedup
            ON staging.raw_futar (trip_id, stop_id, scheduled_arrival, collected_at DESC);
        CREATE INDEX IF NOT EXISTS idx_raw_futar_collected_at
            ON staging.raw_futar (collected_at);
        CREATE INDEX IF NOT EXISTS idx_raw_weather_dedup
            ON staging.raw_weather (weather_hour, district, collected_at DESC);
        CREATE INDEX IF NOT EXISTS idx_gtfs_stops_geom
            ON staging.gtfs_stops USING GIST (geom);
        CREATE INDEX IF NOT EXISTS idx_ksh_keruletek_geom
            ON staging.ksh_keruletek USING GIST (geom);

        CREATE INDEX IF NOT EXISTS idx_fact_datum_id
            ON dwh.fact_jarat_teljesitmeny (datum_id);
        CREATE INDEX IF NOT EXISTS idx_fact_jarat_id
            ON dwh.fact_jarat_teljesitmeny (jarat_id);
        CREATE INDEX IF NOT EXISTS idx_fact_megallo_id
            ON dwh.fact_jarat_teljesitmeny (megallo_id);
        CREATE INDEX IF NOT EXISTS idx_fact_idojaras_id
            ON dwh.fact_jarat_teljesitmeny (idojaras_id);
        CREATE INDEX IF NOT EXISTS idx_fact_keses_kategoria
            ON dwh.fact_jarat_teljesitmeny (keses_kategoria);
        CREATE INDEX IF NOT EXISTS idx_fact_tervezett_erkezes
            ON dwh.fact_jarat_teljesitmeny (tervezett_erkezes);

        DROP INDEX IF EXISTS dwh.idx_fact_trip_stop_sched;
        CREATE UNIQUE INDEX IF NOT EXISTS uq_fact_trip_stop_sched
            ON dwh.fact_jarat_teljesitmeny (trip_id, megallo_id, tervezett_erkezes);

        DROP INDEX IF EXISTS dwh.idx_dim_idopont_datum_ora;
        CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_idopont_datum_ora
            ON dwh.dim_idopont (datum, ora);
        CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_jarat_current
            ON dwh.dim_jarat (bkk_route_id) WHERE is_current = TRUE;
        CREATE INDEX IF NOT EXISTS idx_dim_jarat_bkk_route_id
            ON dwh.dim_jarat (bkk_route_id);
        CREATE INDEX IF NOT EXISTS idx_dim_jarat_jarmutipus
            ON dwh.dim_jarat (jarmutipus);
        CREATE INDEX IF NOT EXISTS idx_dim_megallo_kerulet
            ON dwh.dim_megallo (kerulet);
        CREATE INDEX IF NOT EXISTS idx_dim_megallo_geom
            ON dwh.dim_megallo USING GIST (geom);
        CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_idojaras_bands
            ON dwh.dim_idojaras (homerseklet_sav, csapadek_kategoria, szel_erosseg, latotavolsag_kategoria);
    """)


def load_existing_dimension_caches(cur):
    """Preload current DWH dimension keys and tracked attributes for fast incremental SCD processing."""
    cur.execute("SELECT datum, ora, datum_id FROM dwh.dim_idopont;")
    dim_idopont_cache = {(d, o): did for d, o, did in cur.fetchall()}

    cur.execute("""
        SELECT bkk_route_id, jarat_id, viszonylat_jelzes, jarmutipus, uzemelteto, COALESCE(buszsav_e, FALSE)
        FROM dwh.dim_jarat
        WHERE is_current = TRUE;
    """)
    dim_jarat_cache = {
        r_id: (jid, visz, jtype, uzem, bool(busz))
        for r_id, jid, visz, jtype, uzem, busz in cur.fetchall()
    }

    cur.execute("""
        SELECT bkk_stop_id, megallo_id, megallo_nev, lat, lon, kerulet, nepsuruseg, forgalmi_suly, COALESCE(vegallomas_e, FALSE)
        FROM dwh.dim_megallo;
    """)
    dim_megallo_cache = {
        s_id: (mid, name, lat, lon, ker, nep, suly, bool(veg))
        for s_id, mid, name, lat, lon, ker, nep, suly, veg in cur.fetchall()
    }

    cur.execute("""
        SELECT homerseklet_sav, csapadek_kategoria, szel_erosseg, latotavolsag_kategoria, idojaras_id
        FROM dwh.dim_idojaras;
    """)
    dim_idojaras_cache = {
        (t, p, w, v): iid for t, p, w, v, iid in cur.fetchall()
    }

    return dim_idopont_cache, dim_jarat_cache, dim_megallo_cache, dim_idojaras_cache


def upsert_dim_idopont(cur, cache, sched_dt):
    dp_key = (sched_dt.date(), sched_dt.hour)
    if dp_key in cache:
        return cache[dp_key]

    cur.execute(
        """
        INSERT INTO dwh.dim_idopont (datum, ev, honap, nap_neve, ora, munkanap_e, csucsido_kategoria)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (datum, ora) DO NOTHING
        RETURNING datum_id;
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
    res = cur.fetchone()
    if res:
        datum_id = res[0]
    else:
        cur.execute(
            "SELECT datum_id FROM dwh.dim_idopont WHERE datum = %s AND ora = %s;",
            dp_key,
        )
        datum_id = cur.fetchone()[0]
    cache[dp_key] = datum_id
    return datum_id


def upsert_dim_jarat_scd2(cur, cache, r_id, viszonylat, jarmutipus, uzemelteto, buszsav, stats):
    """SCD Type 2 maintenance for dwh.dim_jarat: expires changed versions and inserts a new active row."""
    buszsav_bool = bool(buszsav)
    existing = cache.get(r_id)

    if existing is None:
        cur.execute(
            """
            INSERT INTO dwh.dim_jarat (
                bkk_route_id, viszonylat_jelzes, jarmutipus, uzemelteto, buszsav_e,
                valid_from, valid_to, is_current
            )
            VALUES (%s, %s, %s, %s, %s, NOW(), NULL, TRUE)
            RETURNING jarat_id;
            """,
            (r_id, viszonylat, jarmutipus, uzemelteto, buszsav_bool),
        )
        jarat_id = cur.fetchone()[0]
        cache[r_id] = (jarat_id, viszonylat, jarmutipus, uzemelteto, buszsav_bool)
        stats["jarat_inserted"] += 1
        return jarat_id

    old_id, old_visz, old_jtype, old_uzem, old_busz = existing
    if (old_visz, old_jtype, old_uzem, old_busz) == (viszonylat, jarmutipus, uzemelteto, buszsav_bool):
        return old_id

    # Attribute change detected -> close previous version and insert new active version (SCD Type 2)
    cur.execute(
        """
        UPDATE dwh.dim_jarat
        SET valid_to = NOW(), is_current = FALSE
        WHERE jarat_id = %s;
        """,
        (old_id,),
    )
    cur.execute(
        """
        INSERT INTO dwh.dim_jarat (
            bkk_route_id, viszonylat_jelzes, jarmutipus, uzemelteto, buszsav_e,
            valid_from, valid_to, is_current
        )
        VALUES (%s, %s, %s, %s, %s, NOW(), NULL, TRUE)
        RETURNING jarat_id;
        """,
        (r_id, viszonylat, jarmutipus, uzemelteto, buszsav_bool),
    )
    new_id = cur.fetchone()[0]
    cache[r_id] = (new_id, viszonylat, jarmutipus, uzemelteto, buszsav_bool)
    stats["jarat_versioned"] += 1
    return new_id


def upsert_dim_megallo_scd1(
    cur, cache, s_id, s_name, s_lat, s_lon, kerulet, nepsuruseg, suly, vegallomas_e, stats
):
    """SCD Type 1 maintenance for dwh.dim_megallo: inserts new stops or overwrites changed attributes in place."""
    veg_bool = bool(vegallomas_e)
    existing = cache.get(s_id)

    if existing is None:
        cur.execute(
            """
            INSERT INTO dwh.dim_megallo (
                bkk_stop_id, megallo_nev, lat, lon, kerulet,
                nepsuruseg, forgalmi_suly, vegallomas_e, geom, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, ST_SetSRID(ST_MakePoint(%s, %s), 4326), NOW())
            RETURNING megallo_id;
            """,
            (s_id, s_name, s_lat, s_lon, kerulet, nepsuruseg, suly, veg_bool, s_lon, s_lat),
        )
        megallo_id = cur.fetchone()[0]
        cache[s_id] = (megallo_id, s_name, s_lat, s_lon, kerulet, nepsuruseg, suly, veg_bool)
        stats["megallo_inserted"] += 1
        return megallo_id, kerulet

    old_id, old_name, old_lat, old_lon, old_ker, old_nep, old_suly, old_veg = existing
    unchanged = (
        old_name == s_name
        and old_ker == kerulet
        and old_veg == veg_bool
        and floats_close(old_lat, s_lat)
        and floats_close(old_lon, s_lon)
        and floats_close(old_nep, nepsuruseg)
        and floats_close(old_suly, suly)
    )
    if unchanged:
        return old_id, old_ker

    # Attribute change detected -> overwrite in place (SCD Type 1)
    cur.execute(
        """
        UPDATE dwh.dim_megallo
        SET megallo_nev = %s,
            lat = %s,
            lon = %s,
            kerulet = %s,
            nepsuruseg = %s,
            forgalmi_suly = %s,
            vegallomas_e = %s,
            geom = ST_SetSRID(ST_MakePoint(%s, %s), 4326),
            updated_at = NOW()
        WHERE megallo_id = %s;
        """,
        (s_name, s_lat, s_lon, kerulet, nepsuruseg, suly, veg_bool, s_lon, s_lat, old_id),
    )
    cache[s_id] = (old_id, s_name, s_lat, s_lon, kerulet, nepsuruseg, suly, veg_bool)
    stats["megallo_updated"] += 1
    return old_id, kerulet


def upsert_dim_idojaras(cur, cache, w_key):
    if w_key in cache:
        return cache[w_key]

    cur.execute(
        """
        INSERT INTO dwh.dim_idojaras (
            homerseklet_sav, csapadek_kategoria, szel_erosseg, latotavolsag_kategoria
        )
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (homerseklet_sav, csapadek_kategoria, szel_erosseg, latotavolsag_kategoria) DO NOTHING
        RETURNING idojaras_id;
        """,
        w_key,
    )
    res = cur.fetchone()
    if res:
        idojaras_id = res[0]
    else:
        cur.execute(
            """
            SELECT idojaras_id FROM dwh.dim_idojaras
            WHERE homerseklet_sav = %s
              AND csapadek_kategoria = %s
              AND szel_erosseg = %s
              AND latotavolsag_kategoria = %s;
            """,
            w_key,
        )
        idojaras_id = cur.fetchone()[0]
    cache[w_key] = idojaras_id
    return idojaras_id


def run_data_quality_tests(cur):
    """Comprehensive automated ETL data quality suite: NULLs, FKs/orphans, duplicates, SCD2, and value ranges."""
    print("\n4. Running Automated ETL Data Quality Test Suite...")
    failures = []

    def check(name, condition, detail):
        if condition:
            print(f"   [PASS] {name}: {detail}")
        else:
            print(f"   [FAIL] {name}: {detail}")
            failures.append(f"{name} ({detail})")

    # 4.1 Fact table row count, NULL FKs, required fields, delay domain, and duplicates
    cur.execute("""
        SELECT
            COUNT(*) AS total_facts,
            COUNT(*) FILTER (WHERE datum_id IS NULL OR jarat_id IS NULL OR megallo_id IS NULL OR idojaras_id IS NULL) AS null_fks,
            COUNT(*) FILTER (WHERE trip_id IS NULL OR tervezett_erkezes IS NULL OR keses_kategoria IS NULL OR kimaradt_jarat_flag IS NULL) AS null_required,
            COUNT(*) FILTER (WHERE keses_mp IS NOT NULL AND (keses_mp < -600 OR keses_mp > 7200)) AS invalid_delays,
            COUNT(*) FILTER (WHERE keses_kategoria NOT IN (
                'Pontos (<120 mp)', 'Mérsékelt (120–300 mp)', 'Kritikus (>300 mp)', 'Ismeretlen'
            )) AS invalid_delay_cats,
            COUNT(*) - COUNT(DISTINCT (trip_id, megallo_id, tervezett_erkezes)) AS duplicate_facts
        FROM dwh.fact_jarat_teljesitmeny;
    """)
    total_facts, null_fks, null_req, invalid_delays, invalid_cats, dup_facts = cur.fetchone()
    check("Fact table non-empty", total_facts > 0, f"{total_facts} rows")
    check("Fact NULL foreign keys", null_fks == 0, f"{null_fks} violations")
    check("Fact required fields NOT NULL", null_req == 0, f"{null_req} violations")
    check("Fact delay range (-600..7200 mp)", invalid_delays == 0, f"{invalid_delays} violations")
    check("Fact delay category domain", invalid_cats == 0, f"{invalid_cats} violations")
    check("Fact uniqueness (trip_id, megallo_id, tervezett_erkezes)", dup_facts == 0, f"{dup_facts} duplicates")

    # 4.2 Referential integrity (explicit orphan FK check across all 4 dimensions)
    cur.execute("""
        SELECT COUNT(*)
        FROM dwh.fact_jarat_teljesitmeny f
        LEFT JOIN dwh.dim_idopont t ON f.datum_id = t.datum_id
        LEFT JOIN dwh.dim_jarat j ON f.jarat_id = j.jarat_id
        LEFT JOIN dwh.dim_megallo m ON f.megallo_id = m.megallo_id
        LEFT JOIN dwh.dim_idojaras w ON f.idojaras_id = w.idojaras_id
        WHERE t.datum_id IS NULL OR j.jarat_id IS NULL OR m.megallo_id IS NULL OR w.idojaras_id IS NULL;
    """)
    orphan_fks = cur.fetchone()[0]
    check("Referential integrity (orphan FKs)", orphan_fks == 0, f"{orphan_fks} orphans")

    # 4.3 dim_idopont NULLs, uniqueness, and value ranges
    cur.execute("""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE datum IS NULL OR ora IS NULL OR nap_neve IS NULL OR csucsido_kategoria IS NULL),
            COUNT(*) - COUNT(DISTINCT (datum, ora)),
            COUNT(*) FILTER (WHERE ora < 0 OR ora > 23 OR honap < 1 OR honap > 12)
        FROM dwh.dim_idopont;
    """)
    cnt_t, null_t, dup_t, range_t = cur.fetchone()
    check("dim_idopont NULL & uniqueness & range", (null_t == 0 and dup_t == 0 and range_t == 0),
          f"rows={cnt_t}, nulls={null_t}, dups={dup_t}, out_of_range={range_t}")

    # 4.4 dim_jarat (SCD Type 2) NULLs, single-active-row uniqueness, and temporal consistency
    cur.execute("""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE is_current = TRUE),
            COUNT(*) FILTER (WHERE bkk_route_id IS NULL OR viszonylat_jelzes IS NULL OR jarmutipus IS NULL OR buszsav_e IS NULL OR valid_from IS NULL OR is_current IS NULL),
            COUNT(*) FILTER (WHERE is_current = TRUE) - COUNT(DISTINCT bkk_route_id) FILTER (WHERE is_current = TRUE),
            COUNT(*) FILTER (WHERE (is_current = TRUE AND valid_to IS NOT NULL) OR (is_current = FALSE AND (valid_to IS NULL OR valid_to < valid_from)))
        FROM dwh.dim_jarat;
    """)
    cnt_j, active_j, null_j, dup_active_j, scd2_bad = cur.fetchone()
    check("dim_jarat (SCD2) NULLs & active uniqueness", (null_j == 0 and dup_active_j == 0),
          f"total={cnt_j}, active={active_j}, nulls={null_j}, active_dups={dup_active_j}")
    check("dim_jarat (SCD2) temporal validity", scd2_bad == 0, f"{scd2_bad} invalid intervals")

    # 4.5 dim_megallo (SCD Type 1) NULLs, uniqueness, PostGIS geom, and coordinate/weight ranges
    cur.execute("""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE bkk_stop_id IS NULL OR megallo_nev IS NULL OR lat IS NULL OR lon IS NULL OR kerulet IS NULL OR forgalmi_suly IS NULL OR geom IS NULL),
            COUNT(*) - COUNT(DISTINCT bkk_stop_id),
            COUNT(*) FILTER (WHERE lat < 47.10 OR lat > 47.85 OR lon < 18.70 OR lon > 19.55 OR forgalmi_suly <= 0 OR (nepsuruseg IS NOT NULL AND nepsuruseg <= 0))
        FROM dwh.dim_megallo;
    """)
    cnt_m, null_m, dup_m, range_m = cur.fetchone()
    check("dim_megallo (SCD1) NULLs, uniqueness & ranges", (null_m == 0 and dup_m == 0 and range_m == 0),
          f"rows={cnt_m}, nulls={null_m}, dups={dup_m}, out_of_range={range_m}")

    # 4.6 dim_idojaras NULLs and uniqueness
    cur.execute("""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (WHERE homerseklet_sav IS NULL OR csapadek_kategoria IS NULL OR szel_erosseg IS NULL OR latotavolsag_kategoria IS NULL),
            COUNT(*) - COUNT(DISTINCT (homerseklet_sav, csapadek_kategoria, szel_erosseg, latotavolsag_kategoria))
        FROM dwh.dim_idojaras;
    """)
    cnt_w, null_w, dup_w = cur.fetchone()
    check("dim_idojaras NULLs & uniqueness", (null_w == 0 and dup_w == 0),
          f"rows={cnt_w}, nulls={null_w}, dups={dup_w}")

    if failures:
        raise AssertionError("DATA QUALITY TESTS FAILED: " + "; ".join(failures))


def parse_args():
    parser = argparse.ArgumentParser(description="Incremental BKK-Meteo ETL with SCD Type 1/2 and DQ tests.")
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Re-process all staging.raw_futar rows from id=0 using SCD1/SCD2 and fact upsert (no TRUNCATE).",
    )
    parser.add_argument(
        "--skip-static",
        action="store_true",
        help="Skip reloading GTFS/KSH CSV files into staging and use existing staging tables.",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    started_at = datetime.now()
    mode = "full_refresh" if args.full_refresh else "incremental"

    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            ensure_schema_and_indexes(cur)

            # ---------------------------------------------------------
            # 1. LOAD STATIC GTFS & KSH FILES INTO STAGING (UTF-8)
            # ---------------------------------------------------------
            if not args.skip_static:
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

                cur.execute("""
                    UPDATE staging.gtfs_stops
                    SET geom = ST_SetSRID(ST_MakePoint(stop_lon, stop_lat), 4326)
                    WHERE stop_lat IS NOT NULL AND stop_lon IS NOT NULL;

                    UPDATE staging.ksh_keruletek
                    SET geom = ST_SetSRID(ST_MakePoint(center_lon, center_lat), 4326)
                    WHERE center_lat IS NOT NULL AND center_lon IS NOT NULL;
                """)
            else:
                print("1. Reading static GTFS & KSH data from existing staging tables (--skip-static)...")
                cur.execute("SELECT route_id, agency_id, route_short_name, route_long_name, route_type FROM staging.gtfs_routes;")
                route_rows = cur.fetchall()
                cur.execute("SELECT stop_id, stop_name, stop_lat, stop_lon FROM staging.gtfs_stops;")
                stop_rows = cur.fetchall()
                cur.execute("SELECT kerulet, nepsuruseg, forgalmi_suly, center_lat, center_lon FROM staging.ksh_keruletek;")
                dist_rows = cur.fetchall()

            # Compute nearest district per stop via PostGIS geography distance
            cur.execute("""
                SELECT s.stop_id, nearest.kerulet, nearest.forgalmi_suly, nearest.nepsuruseg
                FROM staging.gtfs_stops s
                CROSS JOIN LATERAL (
                    SELECT k.kerulet, k.forgalmi_suly, k.nepsuruseg
                    FROM staging.ksh_keruletek k
                    WHERE k.geom IS NOT NULL
                    ORDER BY ST_Distance(s.geom::geography, k.geom::geography)
                    LIMIT 1
                ) AS nearest
                WHERE s.geom IS NOT NULL;
            """)
            stop_district_map = {
                stop_id: (kerulet, suly, nepsuruseg)
                for stop_id, kerulet, suly, nepsuruseg in cur.fetchall()
            }
            print(f"   Static reference ready: {len(route_rows)} routes, {len(stop_rows)} stops ({len(stop_district_map)} matched via PostGIS), {len(dist_rows)} districts.")

            routes_lookup = {
                r[0]: {"short_name": r[2], "agency": r[1]} for r in route_rows
            }
            stops_lookup = {
                s[0]: {"name": s[1], "lat": s[2], "lon": s[3]} for s in stop_rows
            }
            districts_list = [
                (r[0], float(r[3]), float(r[4]), float(r[2]), float(r[1]))
                for r in dist_rows
            ]

            # Preload existing DWH dimensions for incremental SCD Type 1 & Type 2 processing
            dim_idopont_cache, dim_jarat_cache, dim_megallo_cache, dim_idojaras_cache = load_existing_dimension_caches(cur)
            scd_stats = {
                "jarat_inserted": 0,
                "jarat_versioned": 0,
                "megallo_inserted": 0,
                "megallo_updated": 0,
            }

            # Apply SCD Type 1 / Type 2 updates to existing DWH dimensions if GTFS or KSH metadata changed
            for s_id in list(dim_megallo_cache.keys()):
                if s_id in stops_lookup:
                    s_meta = stops_lookup[s_id]
                    old_vals = dim_megallo_cache[s_id]
                    s_lat = s_meta["lat"] if s_meta["lat"] is not None else old_vals[2]
                    s_lon = s_meta["lon"] if s_meta["lon"] is not None else old_vals[3]
                    s_name = s_meta["name"] or old_vals[1]
                    if s_id in stop_district_map:
                        kerulet, suly, nepsuruseg = stop_district_map[s_id]
                    else:
                        kerulet, suly, nepsuruseg = nearest_district(s_lat, s_lon, districts_list)
                    upsert_dim_megallo_scd1(
                        cur, dim_megallo_cache, s_id, s_name, s_lat, s_lon,
                        kerulet, nepsuruseg, suly, old_vals[7], scd_stats,
                    )

            for r_id in list(dim_jarat_cache.keys()):
                if r_id in routes_lookup:
                    r_meta = routes_lookup[r_id]
                    old_vals = dim_jarat_cache[r_id]
                    viszonylat = r_meta.get("short_name") or old_vals[1]
                    jarmutipus = old_vals[2]
                    uzemelteto = r_meta.get("agency") or old_vals[3] or "BKK"
                    buszsav = has_bus_lane(jarmutipus, viszonylat)
                    upsert_dim_jarat_scd2(
                        cur, dim_jarat_cache, r_id, viszonylat, jarmutipus, uzemelteto, buszsav, scd_stats
                    )

            # ---------------------------------------------------------
            # 2. INCREMENTAL EXTRACT & CLEAN FROM STAGING
            # ---------------------------------------------------------
            cur.execute("SELECT last_processed_id FROM dwh.etl_watermark WHERE job_name = %s;", (JOB_NAME,))
            wm_row = cur.fetchone()
            prev_watermark = int(wm_row[0]) if wm_row else 0

            cur.execute("SELECT COALESCE(MAX(id), 0) FROM staging.raw_futar;")
            max_raw_id = int(cur.fetchone()[0])

            if args.full_refresh:
                start_id = 0
                print(f"2. Full refresh mode (--full-refresh): scanning staging.raw_futar id 1..{max_raw_id} (no TRUNCATE)...")
            elif max_raw_id < prev_watermark:
                start_id = 0
                print(f"2. Staging reset detected (max_id={max_raw_id} < watermark={prev_watermark}); rescanning from id=0...")
            else:
                start_id = prev_watermark
                print(f"2. Incremental extract from staging.raw_futar (id > {start_id} .. {max_raw_id})...")

            staging_rows_read = 0
            filtered_out = 0
            facts_upserted = 0

            if max_raw_id > start_id:
                cur.execute(
                    """
                    SELECT DISTINCT ON (trip_id, stop_id, scheduled_arrival)
                        id, collected_at, trip_id, route_id, stop_id, vehicle_type,
                        lat, lon, scheduled_arrival, predicted_arrival, delay_sec, is_cancelled
                    FROM staging.raw_futar
                    WHERE id > %s AND id <= %s
                    ORDER BY trip_id, stop_id, scheduled_arrival, collected_at DESC;
                    """,
                    (start_id, max_raw_id),
                )
                raw_futar = cur.fetchall()
                futar_cols = [
                    "id", "collected_at", "trip_id", "route_id", "stop_id", "vehicle_type",
                    "lat", "lon", "scheduled_arrival", "predicted_arrival", "delay_sec", "is_cancelled",
                ]
                df_futar = pd.DataFrame(raw_futar, columns=futar_cols)
                staging_rows_read = len(df_futar)

                # Filter out invalid Budapest GPS & extreme technical delays (>120 min = 7200 sec)
                ALLOWED_TYPES = {"BUS", "TRAM", "TROLLEYBUS", "SUBURBAN_RAILWAY", "FERRY"}
                df_futar = df_futar[
                    df_futar["trip_id"].notna() &
                    df_futar["vehicle_type"].isin(ALLOWED_TYPES) &
                    df_futar["lat"].between(47.25, 47.70) &
                    df_futar["lon"].between(18.85, 19.40) &
                    df_futar["scheduled_arrival"].notna() &
                    (df_futar["delay_sec"].isna() | df_futar["delay_sec"].between(-600, 7200))
                ].copy()

                # Strip BKK_ prefix and ensure post-normalization deduplication
                df_futar["clean_route_id"] = df_futar["route_id"].apply(strip_bkk)
                df_futar["clean_stop_id"] = df_futar["stop_id"].apply(strip_bkk)
                df_futar = df_futar.drop_duplicates(
                    subset=["trip_id", "clean_stop_id", "scheduled_arrival"], keep="first"
                ).copy()

                filtered_out = staging_rows_read - len(df_futar)
                print(f"   Batch deduplicated rows: {staging_rows_read} | Filtered invalid GPS/outliers: {filtered_out} | Clean rows: {len(df_futar)}")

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
                latest_weather_by_district = {}
                for wh, dist, temp, prec, rain, snow, wcode, wind, vis in cur.fetchall():
                    vals = (temp, prec, rain, snow, wcode, wind, vis)
                    weather_map[(wh.strftime("%Y-%m-%d %H:00"), dist)] = vals
                    latest_weather_by_district[dist] = vals

                # ---------------------------------------------------------
                # 3. INCREMENTAL DWH LOAD (SCD TYPE 1/2 DIMENSIONS & FACT UPSERT)
                # ---------------------------------------------------------
                print("3. Applying SCD Type 1/2 dimension updates & incremental fact upsert...")
                fact_rows_by_key = {}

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
                    datum_id = upsert_dim_idopont(cur, dim_idopont_cache, sched_dt)

                    # --- Dim Jarat (SCD Type 2) ---
                    r_id = row.clean_route_id or "UNKNOWN"
                    r_meta = routes_lookup.get(r_id, {})
                    viszonylat = r_meta.get("short_name") or r_id
                    jarmutipus = map_vehicle_type(row.vehicle_type)
                    uzemelteto = r_meta.get("agency") or "BKK"
                    buszsav = has_bus_lane(row.vehicle_type, viszonylat)
                    jarat_id = upsert_dim_jarat_scd2(
                        cur, dim_jarat_cache, r_id, viszonylat, jarmutipus, uzemelteto, buszsav, scd_stats
                    )

                    # --- Dim Megallo (SCD Type 1) ---
                    s_id = row.clean_stop_id or "UNKNOWN"
                    s_meta = stops_lookup.get(s_id, {})
                    s_lat = s_meta.get("lat") if s_meta.get("lat") is not None else float(row.lat)
                    s_lon = s_meta.get("lon") if s_meta.get("lon") is not None else float(row.lon)
                    s_name = s_meta.get("name") or f"Megálló {s_id}"
                    if s_id in stop_district_map:
                        kerulet, suly, nepsuruseg = stop_district_map[s_id]
                    else:
                        kerulet, suly, nepsuruseg = nearest_district(s_lat, s_lon, districts_list)
                    existing_veg = dim_megallo_cache[s_id][7] if s_id in dim_megallo_cache else False
                    megallo_id, kerulet = upsert_dim_megallo_scd1(
                        cur, dim_megallo_cache, s_id, s_name, s_lat, s_lon,
                        kerulet, nepsuruseg, suly, existing_veg, scd_stats,
                    )

                    # --- Dim Idojaras (Join by hour + district) ---
                    hour_key = sched_dt.strftime("%Y-%m-%d %H:00")
                    w_vals = weather_map.get((hour_key, kerulet)) or latest_weather_by_district.get(
                        kerulet, (5.0, 0.0, 0.0, 0.0, 0, 10.0, 10000.0)
                    )
                    temp_c, prec_mm, rain_mm, snow_cm, wcode, wind_kmh, vis_m = w_vals
                    w_key = (
                        get_temp_band(temp_c),
                        get_precip_band(prec_mm, temp_c, snow_cm, rain_mm, wcode),
                        get_wind_band(wind_kmh),
                        get_visibility_band(vis_m),
                    )
                    idojaras_id = upsert_dim_idojaras(cur, dim_idojaras_cache, w_key)

                    delay_val = int(row.delay_sec) if pd.notna(row.delay_sec) else None
                    sched_naive = sched_dt.replace(tzinfo=None)
                    pred_naive = pred_dt.replace(tzinfo=None) if pred_dt else None
                    fact_key = (row.trip_id, megallo_id, sched_naive)
                    fact_rows_by_key[fact_key] = (
                        row.trip_id,
                        datum_id,
                        jarat_id,
                        megallo_id,
                        idojaras_id,
                        sched_naive,
                        pred_naive,
                        delay_val,
                        bool(row.is_cancelled),
                        get_delay_category(delay_val),
                    )

                fact_rows = list(fact_rows_by_key.values())
                if fact_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO dwh.fact_jarat_teljesitmeny (
                            trip_id, datum_id, jarat_id, megallo_id, idojaras_id,
                            tervezett_erkezes, tenyleges_erkezes, keses_mp,
                            kimaradt_jarat_flag, keses_kategoria
                        ) VALUES %s
                        ON CONFLICT (trip_id, megallo_id, tervezett_erkezes) DO UPDATE SET
                            datum_id = EXCLUDED.datum_id,
                            jarat_id = EXCLUDED.jarat_id,
                            idojaras_id = EXCLUDED.idojaras_id,
                            tenyleges_erkezes = EXCLUDED.tenyleges_erkezes,
                            keses_mp = EXCLUDED.keses_mp,
                            kimaradt_jarat_flag = EXCLUDED.kimaradt_jarat_flag,
                            keses_kategoria = EXCLUDED.keses_kategoria,
                            loaded_at = NOW();
                        """,
                        fact_rows,
                    )
                    facts_upserted = len(fact_rows)

                # Advance incremental watermark
                cur.execute(
                    """
                    INSERT INTO dwh.etl_watermark (job_name, last_processed_id, last_run_at)
                    VALUES (%s, %s, NOW())
                    ON CONFLICT (job_name) DO UPDATE SET
                        last_processed_id = EXCLUDED.last_processed_id,
                        last_run_at = NOW();
                    """,
                    (JOB_NAME, max_raw_id),
                )
            else:
                print(f"   No new rows in staging.raw_futar since watermark id={start_id}.")

            print(
                f"   SCD summary -> dim_jarat (SCD2): +{scd_stats['jarat_inserted']} inserted, {scd_stats['jarat_versioned']} versioned | "
                f"dim_megallo (SCD1): +{scd_stats['megallo_inserted']} inserted, {scd_stats['megallo_updated']} updated | "
                f"facts upserted: {facts_upserted}"
            )

            # ---------------------------------------------------------
            # 4. AUTOMATED ETL DATA QUALITY TEST SUITE
            # ---------------------------------------------------------
            run_data_quality_tests(cur)

            # 5. Record ETL run audit log
            cur.execute(
                """
                INSERT INTO dwh.etl_run_log (
                    job_name, started_at, finished_at, mode,
                    staging_rows_read, staging_rows_filtered, facts_upserted,
                    dim_jarat_scd2_inserted, dim_jarat_scd2_versioned,
                    dim_megallo_scd1_inserted, dim_megallo_scd1_updated,
                    dq_passed
                ) VALUES (%s, %s, NOW(), %s, %s, %s, %s, %s, %s, %s, %s, TRUE);
                """,
                (
                    JOB_NAME, started_at, mode,
                    staging_rows_read, filtered_out, facts_upserted,
                    scd_stats["jarat_inserted"], scd_stats["jarat_versioned"],
                    scd_stats["megallo_inserted"], scd_stats["megallo_updated"],
                ),
            )

        conn.commit()
        print("\nALL INCREMENTAL ETL STEPS, SCD UPDATES & DATA QUALITY CHECKS SUCCEEDED!")
    finally:
        conn.close()


if __name__ == "__main__":
    main()