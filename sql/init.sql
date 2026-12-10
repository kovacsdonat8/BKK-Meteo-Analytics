-- 0. Enable PostGIS geospatial extension
CREATE EXTENSION IF NOT EXISTS postgis;

-- 1. Create schemas
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dwh;

-- 2. Staging tables (raw incoming data before ETL)
CREATE TABLE IF NOT EXISTS staging.raw_futar (
    id SERIAL PRIMARY KEY,
    collected_at TIMESTAMP DEFAULT NOW(),
    trip_id VARCHAR(100),
    route_id VARCHAR(50),
    stop_id VARCHAR(50),
    vehicle_type VARCHAR(50),
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    scheduled_arrival BIGINT,
    predicted_arrival BIGINT,
    delay_sec INTEGER,
    is_cancelled BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS staging.raw_weather (
    id SERIAL PRIMARY KEY,
    collected_at TIMESTAMP DEFAULT NOW(),
    weather_hour TIMESTAMP,
    district VARCHAR(10),
    temperature_c DOUBLE PRECISION,
    precipitation_mm DOUBLE PRECISION,
    rain_mm DOUBLE PRECISION DEFAULT 0,
    snowfall_cm DOUBLE PRECISION DEFAULT 0,
    weather_code INTEGER DEFAULT 0,
    wind_speed_kmh DOUBLE PRECISION,
    visibility_m DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS staging.gtfs_routes (
    route_id VARCHAR(50) PRIMARY KEY,
    agency_id VARCHAR(50),
    route_short_name VARCHAR(50),
    route_long_name VARCHAR(255),
    route_type INTEGER
);

CREATE TABLE IF NOT EXISTS staging.gtfs_stops (
    stop_id VARCHAR(50) PRIMARY KEY,
    stop_name VARCHAR(255),
    stop_lat DOUBLE PRECISION,
    stop_lon DOUBLE PRECISION,
    geom GEOMETRY(Point, 4326)
);

CREATE TABLE IF NOT EXISTS staging.ksh_keruletek (
    kerulet VARCHAR(10) PRIMARY KEY,
    nepsuruseg DOUBLE PRECISION,
    forgalmi_suly DOUBLE PRECISION,
    center_lat DOUBLE PRECISION,
    center_lon DOUBLE PRECISION,
    geom GEOMETRY(Point, 4326)
);

-- 3. DWH Star Schema (Dimension tables)
CREATE TABLE IF NOT EXISTS dwh.dim_idopont (
    datum_id SERIAL PRIMARY KEY,
    datum DATE NOT NULL,
    ev INTEGER NOT NULL,
    honap INTEGER NOT NULL,
    nap_neve VARCHAR(20) NOT NULL,
    ora INTEGER NOT NULL,
    munkanap_e BOOLEAN NOT NULL,
    csucsido_kategoria VARCHAR(30) NOT NULL
);

CREATE TABLE IF NOT EXISTS dwh.dim_jarat (
    jarat_id SERIAL PRIMARY KEY,
    bkk_route_id VARCHAR(50) UNIQUE,
    viszonylat_jelzes VARCHAR(50) NOT NULL,
    jarmutipus VARCHAR(30) NOT NULL,
    uzemelteto VARCHAR(100),
    buszsav_e BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS dwh.dim_megallo (
    megallo_id SERIAL PRIMARY KEY,
    bkk_stop_id VARCHAR(50) UNIQUE,
    megallo_nev VARCHAR(255) NOT NULL,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    kerulet VARCHAR(10),
    nepsuruseg DOUBLE PRECISION,
    forgalmi_suly DOUBLE PRECISION,
    vegallomas_e BOOLEAN DEFAULT FALSE,
    geom GEOMETRY(Point, 4326)
);

CREATE TABLE IF NOT EXISTS dwh.dim_idojaras (
    idojaras_id SERIAL PRIMARY KEY,
    homerseklet_sav VARCHAR(30) NOT NULL,
    csapadek_kategoria VARCHAR(40) NOT NULL,
    szel_erosseg VARCHAR(30) NOT NULL,
    latotavolsag_kategoria VARCHAR(40) NOT NULL DEFAULT 'Jó (>=5 km)'
);

-- 4. DWH Star Schema (Fact table)
CREATE TABLE IF NOT EXISTS dwh.fact_jarat_teljesitmeny (
    fact_id SERIAL PRIMARY KEY,
    trip_id VARCHAR(100),
    datum_id INTEGER REFERENCES dwh.dim_idopont(datum_id),
    jarat_id INTEGER REFERENCES dwh.dim_jarat(jarat_id),
    megallo_id INTEGER REFERENCES dwh.dim_megallo(megallo_id),
    idojaras_id INTEGER REFERENCES dwh.dim_idojaras(idojaras_id),
    tervezett_erkezes TIMESTAMP,
    tenyleges_erkezes TIMESTAMP,
    keses_mp INTEGER,
    keses_kategoria VARCHAR(30),
    kimaradt_jarat_flag BOOLEAN DEFAULT FALSE
);

-- 5. Indexes (Staging & DWH Star Schema + PostGIS GIST spatial indexes)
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
CREATE INDEX IF NOT EXISTS idx_fact_trip_stop_sched
    ON dwh.fact_jarat_teljesitmeny (trip_id, megallo_id, tervezett_erkezes);

CREATE INDEX IF NOT EXISTS idx_dim_idopont_datum_ora
    ON dwh.dim_idopont (datum, ora);
CREATE INDEX IF NOT EXISTS idx_dim_jarat_jarmutipus
    ON dwh.dim_jarat (jarmutipus);
CREATE INDEX IF NOT EXISTS idx_dim_megallo_kerulet
    ON dwh.dim_megallo (kerulet);
CREATE INDEX IF NOT EXISTS idx_dim_megallo_geom
    ON dwh.dim_megallo USING GIST (geom);