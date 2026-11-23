-- 1. Create schemas
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dwh;

-- 2. Staging tables (raw incoming data before Pentaho ETL)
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
    stop_lon DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS staging.ksh_keruletek (
    kerulet VARCHAR(10) PRIMARY KEY,
    nepsuruseg DOUBLE PRECISION,
    forgalmi_suly DOUBLE PRECISION,
    center_lat DOUBLE PRECISION,
    center_lon DOUBLE PRECISION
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
    uzemelteto VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dwh.dim_megallo (
    megallo_id SERIAL PRIMARY KEY,
    bkk_stop_id VARCHAR(50) UNIQUE,
    megallo_nev VARCHAR(255) NOT NULL,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    kerulet VARCHAR(10),
    forgalmi_suly DOUBLE PRECISION,
    vegallomas_e BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS dwh.dim_idojaras (
    idojaras_id SERIAL PRIMARY KEY,
    homerseklet_sav VARCHAR(30) NOT NULL,
    csapadek_kategoria VARCHAR(40) NOT NULL,
    szel_erosseg VARCHAR(30) NOT NULL
);

-- 4. DWH Star Schema (Fact table)
CREATE TABLE IF NOT EXISTS dwh.fact_jarat_teljesitmeny (
    fact_id SERIAL PRIMARY KEY,
    datum_id INTEGER REFERENCES dwh.dim_idopont(datum_id),
    jarat_id INTEGER REFERENCES dwh.dim_jarat(jarat_id),
    megallo_id INTEGER REFERENCES dwh.dim_megallo(megallo_id),
    idojaras_id INTEGER REFERENCES dwh.dim_idojaras(idojaras_id),
    tervezett_erkezes TIMESTAMP,
    tenyleges_erkezes TIMESTAMP,
    keses_mp INTEGER,
    kimaradt_jarat_flag BOOLEAN DEFAULT FALSE
);