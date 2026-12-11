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

-- SCD Type 2: tracks historical changes in route attributes (viszonylat_jelzes, jarmutipus, uzemelteto, buszsav_e)
CREATE TABLE IF NOT EXISTS dwh.dim_jarat (
    jarat_id SERIAL PRIMARY KEY,
    bkk_route_id VARCHAR(50) NOT NULL,
    viszonylat_jelzes VARCHAR(50) NOT NULL,
    jarmutipus VARCHAR(30) NOT NULL,
    uzemelteto VARCHAR(100),
    buszsav_e BOOLEAN NOT NULL DEFAULT FALSE,
    valid_from TIMESTAMP NOT NULL DEFAULT NOW(),
    valid_to TIMESTAMP,
    is_current BOOLEAN NOT NULL DEFAULT TRUE
);

-- SCD Type 1: overwrites stop metadata & KSH district metrics in place
CREATE TABLE IF NOT EXISTS dwh.dim_megallo (
    megallo_id SERIAL PRIMARY KEY,
    bkk_stop_id VARCHAR(50) UNIQUE NOT NULL,
    megallo_nev VARCHAR(255) NOT NULL,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    kerulet VARCHAR(10),
    nepsuruseg DOUBLE PRECISION,
    forgalmi_suly DOUBLE PRECISION,
    vegallomas_e BOOLEAN DEFAULT FALSE,
    geom GEOMETRY(Point, 4326),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dwh.dim_idojaras (
    idojaras_id SERIAL PRIMARY KEY,
    homerseklet_sav VARCHAR(30) NOT NULL,
    csapadek_kategoria VARCHAR(40) NOT NULL,
    szel_erosseg VARCHAR(30) NOT NULL,
    latotavolsag_kategoria VARCHAR(40) NOT NULL DEFAULT 'Jó (>=5 km)'
);

-- 4. DWH Star Schema (Fact table - Incremental)
CREATE TABLE IF NOT EXISTS dwh.fact_jarat_teljesitmeny (
    fact_id SERIAL PRIMARY KEY,
    trip_id VARCHAR(100) NOT NULL,
    datum_id INTEGER REFERENCES dwh.dim_idopont(datum_id),
    jarat_id INTEGER REFERENCES dwh.dim_jarat(jarat_id),
    megallo_id INTEGER REFERENCES dwh.dim_megallo(megallo_id),
    idojaras_id INTEGER REFERENCES dwh.dim_idojaras(idojaras_id),
    tervezett_erkezes TIMESTAMP NOT NULL,
    tenyleges_erkezes TIMESTAMP,
    keses_mp INTEGER,
    keses_kategoria VARCHAR(30),
    kimaradt_jarat_flag BOOLEAN DEFAULT FALSE,
    loaded_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- 5. ETL Metadata Tables (Incremental Watermark & Audit Log)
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

-- 6. ML Prediction, Anomaly Detection & Weather-Forecast Tables
CREATE TABLE IF NOT EXISTS dwh.fact_predikcio (
    pred_id SERIAL PRIMARY KEY,
    fact_id INTEGER REFERENCES dwh.fact_jarat_teljesitmeny(fact_id),
    datum_id INTEGER REFERENCES dwh.dim_idopont(datum_id),
    jarat_id INTEGER REFERENCES dwh.dim_jarat(jarat_id),
    megallo_id INTEGER REFERENCES dwh.dim_megallo(megallo_id),
    idojaras_id INTEGER REFERENCES dwh.dim_idojaras(idojaras_id),
    valos_keses_mp INTEGER,
    prediktalt_keses_mp DOUBLE PRECISION,
    hiba_mp DOUBLE PRECISION,
    abs_hiba_mp DOUBLE PRECISION,
    z_score DOUBLE PRECISION,
    anomalia_flag BOOLEAN,
    modell_nev VARCHAR(50)
);

CREATE TABLE IF NOT EXISTS dwh.ml_modell_metrikak (
    modell_nev VARCHAR(50) PRIMARY KEY,
    mae_mp DOUBLE PRECISION,
    rmse_mp DOUBLE PRECISION,
    r2_score DOUBLE PRECISION,
    cv_folds INTEGER DEFAULT 5,
    tanito_sorok INTEGER,
    teszt_sorok INTEGER,
    futas_idopont TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dwh.fact_elorejelzes (
    elorejelzes_id SERIAL PRIMARY KEY,
    elorejelzes_idopont TIMESTAMP NOT NULL,
    datum DATE NOT NULL,
    ora INTEGER NOT NULL,
    munkanap_e BOOLEAN NOT NULL,
    csucsido_kategoria VARCHAR(30) NOT NULL,
    jarat_id INTEGER REFERENCES dwh.dim_jarat(jarat_id),
    kerulet VARCHAR(10) NOT NULL,
    homerseklet_c DOUBLE PRECISION,
    csapadek_mm DOUBLE PRECISION,
    szel_kmh DOUBLE PRECISION,
    latotavolsag_m DOUBLE PRECISION,
    homerseklet_sav VARCHAR(30),
    csapadek_kategoria VARCHAR(40),
    szel_erosseg VARCHAR(30),
    latotavolsag_kategoria VARCHAR(40),
    varhato_keses_mp DOUBLE PRECISION NOT NULL,
    varhato_keses_kategoria VARCHAR(30) NOT NULL,
    ajanlott_tartalekido_mp INTEGER NOT NULL,
    kockazati_szint VARCHAR(20) NOT NULL,
    modell_nev VARCHAR(50) NOT NULL,
    futas_idopont TIMESTAMP NOT NULL DEFAULT NOW()
);

-- 7. Indexes (Staging, DWH Star Schema, SCD Unique Keys, PostGIS GIST & ML Tables)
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
CREATE UNIQUE INDEX IF NOT EXISTS uq_fact_trip_stop_sched
    ON dwh.fact_jarat_teljesitmeny (trip_id, megallo_id, tervezett_erkezes);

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

CREATE INDEX IF NOT EXISTS idx_pred_fact_id ON dwh.fact_predikcio (fact_id);
CREATE INDEX IF NOT EXISTS idx_pred_datum_id ON dwh.fact_predikcio (datum_id);
CREATE INDEX IF NOT EXISTS idx_pred_jarat_id ON dwh.fact_predikcio (jarat_id);
CREATE INDEX IF NOT EXISTS idx_pred_megallo_id ON dwh.fact_predikcio (megallo_id);
CREATE INDEX IF NOT EXISTS idx_pred_idojaras_id ON dwh.fact_predikcio (idojaras_id);
CREATE INDEX IF NOT EXISTS idx_pred_anomalia ON dwh.fact_predikcio (anomalia_flag);

CREATE INDEX IF NOT EXISTS idx_elorejelzes_idopont ON dwh.fact_elorejelzes (elorejelzes_idopont);
CREATE INDEX IF NOT EXISTS idx_elorejelzes_jarat_id ON dwh.fact_elorejelzes (jarat_id);
CREATE INDEX IF NOT EXISTS idx_elorejelzes_kerulet ON dwh.fact_elorejelzes (kerulet);
CREATE INDEX IF NOT EXISTS idx_elorejelzes_kockazat ON dwh.fact_elorejelzes (kockazati_szint);