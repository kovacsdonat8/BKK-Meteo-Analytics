import os
import sys
import math
import argparse
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import numpy as np
import pandas as pd
import psycopg2
import requests
from psycopg2.extras import execute_values
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import KFold, cross_val_predict
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
BASE_DIR = os.path.dirname(SCRIPT_DIR)
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from collect_data import load_env_file, get_db_config
from run_etl_and_tests import (
    get_peak_category,
    get_temp_band,
    get_precip_band,
    get_wind_band,
    get_visibility_band,
    get_delay_category,
)

DISTRICTS_CSV = os.path.join(BASE_DIR, "raw_data", "budapest_keruletek.csv")
BP_TZ = ZoneInfo("Europe/Budapest")
ANOMALY_THRESHOLD_SEC = 300  # >5 min unexpected out-of-fold deviation = anomaly

NUM_FEATURES = ["ora", "munkanap_int", "buszsav_int", "forgalmi_suly"]
CAT_FEATURES = [
    "csucsido_kategoria",
    "jarmutipus",
    "viszonylat_jelzes",
    "kerulet",
    "homerseklet_sav",
    "csapadek_kategoria",
    "szel_erosseg",
    "latotavolsag_kategoria",
]


def get_risk_level(delay_sec):
    if delay_sec > 300:
        return "Magas"
    if delay_sec >= 120:
        return "Közepes"
    return "Alacsony"


def ensure_ml_tables(cur):
    cur.execute("""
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

        ALTER TABLE dwh.fact_predikcio
            ADD COLUMN IF NOT EXISTS z_score DOUBLE PRECISION;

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

        ALTER TABLE dwh.ml_modell_metrikak
            ADD COLUMN IF NOT EXISTS cv_folds INTEGER DEFAULT 5;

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
    """)


def fetch_forecast_weather(cur, forecast_hours=24):
    """Fetch next N hours of Open-Meteo weather forecasts for all Budapest districts."""
    cur.execute("SELECT kerulet, center_lat, center_lon FROM staging.ksh_keruletek ORDER BY kerulet;")
    dist_rows = cur.fetchall()
    if dist_rows:
        df_dist = pd.DataFrame(dist_rows, columns=["kerulet", "center_lat", "center_lon"])
    elif os.path.exists(DISTRICTS_CSV):
        df_dist = pd.read_csv(DISTRICTS_CSV)[["kerulet", "center_lat", "center_lon"]]
    else:
        raise FileNotFoundError("No district coordinates found in staging.ksh_keruletek or raw_data/budapest_keruletek.csv.")

    lats = ",".join(df_dist["center_lat"].astype(str).tolist())
    lons = ",".join(df_dist["center_lon"].astype(str).tolist())
    forecast_days = max(2, math.ceil((forecast_hours + 24) / 24.0))

    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lats,
        "longitude": lons,
        "hourly": "temperature_2m,precipitation,rain,snowfall,weather_code,wind_speed_10m,visibility",
        "timezone": "Europe/Budapest",
        "forecast_days": forecast_days,
    }
    resp = requests.get(url, params=params, timeout=35)
    resp.raise_for_status()
    w_json = resp.json()
    if not isinstance(w_json, list):
        w_json = [w_json]

    now_bp = datetime.now(tz=BP_TZ).replace(minute=0, second=0, microsecond=0)
    start_dt = now_bp + timedelta(hours=1)
    end_dt = now_bp + timedelta(hours=forecast_hours)
    start_str = start_dt.strftime("%Y-%m-%dT%H:00")
    end_str = end_dt.strftime("%Y-%m-%dT%H:00")

    forecast_map = {}
    forecast_dts = set()
    for idx, d_resp in enumerate(w_json):
        district = str(df_dist.iloc[idx]["kerulet"])
        hourly = d_resp.get("hourly", {})
        times = hourly.get("time", [])
        for h_idx, t_str in enumerate(times):
            if start_str <= t_str <= end_str:
                dt_naive = datetime.strptime(t_str, "%Y-%m-%dT%H:%M")
                forecast_dts.add(dt_naive)
                temp_val = hourly["temperature_2m"][h_idx]
                prec_val = hourly["precipitation"][h_idx]
                rain_val = hourly.get("rain", [0.0] * len(times))[h_idx]
                snow_val = hourly.get("snowfall", [0.0] * len(times))[h_idx]
                wcode_val = hourly.get("weather_code", [0] * len(times))[h_idx]
                wind_val = hourly["wind_speed_10m"][h_idx]
                vis_val = hourly["visibility"][h_idx]
                forecast_map[(dt_naive, district)] = (
                    float(temp_val) if temp_val is not None else 0.0,
                    float(prec_val) if prec_val is not None else 0.0,
                    float(rain_val) if rain_val is not None else 0.0,
                    float(snow_val) if snow_val is not None else 0.0,
                    int(wcode_val) if wcode_val is not None else 0,
                    float(wind_val) if wind_val is not None else 0.0,
                    float(vis_val) if vis_val is not None else 10000.0,
                )

    return forecast_map, sorted(forecast_dts)


def generate_future_forecast(cur, fitted_pipeline, model_name, forecast_hours=24):
    """Predict expected delays for active routes x districts over the next N hours of forecast weather."""
    print(f"\n4. Generating {forecast_hours}-hour weather-forecast delay predictions...")
    forecast_map, forecast_dts = fetch_forecast_weather(cur, forecast_hours=forecast_hours)
    if not forecast_dts:
        print("   [WARN] Open-Meteo returned no future hours in requested window; skipping forecast table.")
        return 0

    # Active route x district combinations observed in DWH
    cur.execute("""
        SELECT
            j.jarat_id,
            j.viszonylat_jelzes,
            j.jarmutipus,
            COALESCE(j.buszsav_e, FALSE) AS buszsav_e,
            m.kerulet,
            AVG(m.forgalmi_suly) AS avg_forgalmi_suly
        FROM dwh.fact_jarat_teljesitmeny f
        JOIN dwh.dim_jarat j ON f.jarat_id = j.jarat_id
        JOIN dwh.dim_megallo m ON f.megallo_id = m.megallo_id
        WHERE j.is_current = TRUE
          AND m.kerulet IS NOT NULL
        GROUP BY j.jarat_id, j.viszonylat_jelzes, j.jarmutipus, j.buszsav_e, m.kerulet;
    """)
    route_districts = cur.fetchall()
    if not route_districts:
        print("   [WARN] No active route-district pairs found in DWH; skipping forecast.")
        return 0

    records = []
    for dt_naive in forecast_dts:
        ora = dt_naive.hour
        munkanap_e = dt_naive.weekday() < 5
        csucsido = get_peak_category(ora)
        for jarat_id, viszonylat, jarmutipus, buszsav_e, kerulet, avg_suly in route_districts:
            w_vals = forecast_map.get((dt_naive, kerulet))
            if w_vals is None:
                continue
            temp_c, prec_mm, rain_mm, snow_cm, wcode, wind_kmh, vis_m = w_vals
            records.append({
                "elorejelzes_idopont": dt_naive,
                "datum": dt_naive.date(),
                "ora": ora,
                "munkanap_e": munkanap_e,
                "munkanap_int": int(munkanap_e),
                "csucsido_kategoria": csucsido,
                "jarat_id": int(jarat_id),
                "viszonylat_jelzes": viszonylat,
                "jarmutipus": jarmutipus,
                "buszsav_int": int(bool(buszsav_e)),
                "kerulet": kerulet,
                "forgalmi_suly": float(avg_suly),
                "homerseklet_c": temp_c,
                "csapadek_mm": prec_mm,
                "szel_kmh": wind_kmh,
                "latotavolsag_m": vis_m,
                "homerseklet_sav": get_temp_band(temp_c),
                "csapadek_kategoria": get_precip_band(prec_mm, temp_c, snow_cm, rain_mm, wcode),
                "szel_erosseg": get_wind_band(wind_kmh),
                "latotavolsag_kategoria": get_visibility_band(vis_m),
            })

    if not records:
        print("   [WARN] No forecast records matched active DWH districts.")
        return 0

    df_future = pd.DataFrame(records)
    preds = fitted_pipeline.predict(df_future[NUM_FEATURES + CAT_FEATURES])
    df_future["varhato_keses_mp"] = np.round(preds, 1)

    forecast_rows = []
    for r in df_future.itertuples(index=False):
        delay_sec = float(r.varhato_keses_mp)
        forecast_rows.append((
            r.elorejelzes_idopont,
            r.datum,
            int(r.ora),
            bool(r.munkanap_e),
            r.csucsido_kategoria,
            int(r.jarat_id),
            r.kerulet,
            float(r.homerseklet_c),
            float(r.csapadek_mm),
            float(r.szel_kmh),
            float(r.latotavolsag_m),
            r.homerseklet_sav,
            r.csapadek_kategoria,
            r.szel_erosseg,
            r.latotavolsag_kategoria,
            delay_sec,
            get_delay_category(delay_sec),
            max(0, int(round(delay_sec))),
            get_risk_level(delay_sec),
            model_name,
        ))

    cur.execute("TRUNCATE TABLE dwh.fact_elorejelzes RESTART IDENTITY;")
    execute_values(
        cur,
        """
        INSERT INTO dwh.fact_elorejelzes (
            elorejelzes_idopont, datum, ora, munkanap_e, csucsido_kategoria,
            jarat_id, kerulet, homerseklet_c, csapadek_mm, szel_kmh, latotavolsag_m,
            homerseklet_sav, csapadek_kategoria, szel_erosseg, latotavolsag_kategoria,
            varhato_keses_mp, varhato_keses_kategoria, ajanlott_tartalekido_mp,
            kockazati_szint, modell_nev
        ) VALUES %s
        """,
        forecast_rows,
    )

    top_risks = df_future.sort_values("varhato_keses_mp", ascending=False).head(5)
    print(f"   Saved {len(forecast_rows)} forecast rows ({len(route_districts)} route-districts x {len(forecast_dts)} hours).")
    print("   Top 5 predicted delay hotspots in the next window:")
    for r in top_risks.itertuples(index=False):
        print(
            f"     - {r.elorejelzes_idopont.strftime('%Y-%m-%d %H:00')} | {r.jarmutipus} {r.viszonylat_jelzes} "
            f"(ker. {r.kerulet}, {r.csapadek_kategoria}) -> {r.varhato_keses_mp:.0f} mp "
            f"(ajánlott tartalékidő: +{max(0, int(round(r.varhato_keses_mp)))} mp)"
        )
    return len(forecast_rows)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Train delay regression models with K-Fold CV out-of-fold anomaly detection and 24h weather forecast."
    )
    parser.add_argument(
        "--cv-folds",
        type=int,
        default=5,
        help="Number of K-Fold cross-validation folds for out-of-fold evaluation & anomaly detection (default: 5).",
    )
    parser.add_argument(
        "--forecast-hours",
        type=int,
        default=24,
        help="Number of future hours to predict from Open-Meteo forecast (0 = skip forecast, default: 24).",
    )
    parser.add_argument(
        "--anomaly-threshold",
        type=float,
        default=ANOMALY_THRESHOLD_SEC,
        help="Absolute out-of-fold residual threshold in seconds to flag an anomaly (default: 300).",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    env_file_vars = load_env_file()
    db_config = get_db_config(env_file_vars)

    conn = psycopg2.connect(**db_config)
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            # 1. Ensure ML & forecast output tables exist in dwh
            ensure_ml_tables(cur)

            # 2. Load joined dataset from DWH Star Schema
            print("1. Loading DWH Star Schema data for ML training...")
            query = """
                SELECT
                    f.fact_id,
                    f.datum_id,
                    f.jarat_id,
                    f.megallo_id,
                    f.idojaras_id,
                    f.keses_mp,
                    t.ora,
                    t.munkanap_e,
                    t.csucsido_kategoria,
                    j.jarmutipus,
                    j.viszonylat_jelzes,
                    COALESCE(j.buszsav_e, FALSE) AS buszsav_e,
                    m.kerulet,
                    m.forgalmi_suly,
                    w.homerseklet_sav,
                    w.csapadek_kategoria,
                    w.szel_erosseg,
                    w.latotavolsag_kategoria
                FROM dwh.fact_jarat_teljesitmeny f
                JOIN dwh.dim_idopont t ON f.datum_id = t.datum_id
                JOIN dwh.dim_jarat j ON f.jarat_id = j.jarat_id
                JOIN dwh.dim_megallo m ON f.megallo_id = m.megallo_id
                JOIN dwh.dim_idojaras w ON f.idojaras_id = w.idojaras_id
                WHERE f.keses_mp IS NOT NULL;
            """
            cur.execute(query)
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]
            df = pd.DataFrame(rows, columns=cols)

            if len(df) < 50:
                raise ValueError(f"Not enough rows to train models ({len(df)} found, need at least 50).")

            print(f"   Loaded {len(df)} clean records.")

            # 3. Prepare features & K-Fold CV setup
            df["munkanap_int"] = df["munkanap_e"].astype(int)
            df["buszsav_int"] = df["buszsav_e"].astype(int)

            X = df[NUM_FEATURES + CAT_FEATURES]
            y = df["keses_mp"].astype(float)

            cv_folds = max(2, min(args.cv_folds, len(df) // 10))
            kf = KFold(n_splits=cv_folds, shuffle=True, random_state=42)

            def make_preprocessor():
                return ColumnTransformer(
                    transformers=[
                        ("num", StandardScaler(), NUM_FEATURES),
                        ("cat", OneHotEncoder(handle_unknown="ignore"), CAT_FEATURES),
                    ]
                )

            models = {
                "LinearRegression": Pipeline([
                    ("prep", make_preprocessor()),
                    ("reg", LinearRegression()),
                ]),
                "RandomForest": Pipeline([
                    ("prep", make_preprocessor()),
                    ("reg", RandomForestRegressor(
                        n_estimators=150,
                        max_depth=12,
                        min_samples_leaf=3,
                        random_state=42,
                        n_jobs=-1,
                    )),
                ]),
            }

            # 4. Evaluate models via K-Fold Out-of-Fold Cross-Validation
            print(f"\n2. Evaluating models with {cv_folds}-Fold Cross-Validation (out-of-fold predictions)...")
            metrics_rows = []
            best_name = None
            best_mae = float("inf")
            best_pipeline = None
            best_oof_preds = None

            train_fold_size = int(round(len(df) * (cv_folds - 1) / cv_folds))
            for name, pipe in models.items():
                oof_pred = cross_val_predict(pipe, X, y, cv=kf)
                mae = float(mean_absolute_error(y, oof_pred))
                rmse = float(np.sqrt(mean_squared_error(y, oof_pred)))
                r2 = float(r2_score(y, oof_pred))

                print(f"   [{name}] CV MAE: {mae:.1f} mp ({mae/60:.2f} perc) | CV RMSE: {rmse:.1f} mp | CV R2: {r2:.3f}")
                metrics_rows.append((name, round(mae, 2), round(rmse, 2), round(r2, 4), cv_folds, train_fold_size, len(df)))

                if mae < best_mae:
                    best_mae = mae
                    best_name = name
                    best_pipeline = pipe
                    best_oof_preds = oof_pred

            print(f"\n   -> Best model selected by out-of-fold CV MAE: {best_name} (MAE = {best_mae:.1f} mp)")

            # 5. Out-of-fold anomaly detection (zero in-sample leakage)
            df["prediktalt_keses_mp"] = np.round(best_oof_preds, 1)
            df["hiba_mp"] = np.round(df["keses_mp"] - df["prediktalt_keses_mp"], 1)
            df["abs_hiba_mp"] = np.round(np.abs(df["hiba_mp"]), 1)
            residual_std = float(np.std(df["hiba_mp"]))
            df["z_score"] = np.round(df["hiba_mp"] / residual_std, 2) if residual_std > 0 else 0.0
            df["anomalia_flag"] = df["abs_hiba_mp"] > args.anomaly_threshold

            anomaly_count = int(df["anomalia_flag"].sum())
            print(
                f"3. Out-of-fold anomaly detection (> {args.anomaly_threshold:.0f} mp deviation, std={residual_std:.1f} mp): "
                f"{anomaly_count} anomalies flagged ({(anomaly_count / len(df)) * 100:.2f}%)."
            )

            # 6. Write CV metrics & out-of-fold predictions into PostgreSQL DWH
            cur.execute("TRUNCATE TABLE dwh.fact_predikcio RESTART IDENTITY;")
            cur.execute("TRUNCATE TABLE dwh.ml_modell_metrikak;")

            execute_values(
                cur,
                """
                INSERT INTO dwh.ml_modell_metrikak
                    (modell_nev, mae_mp, rmse_mp, r2_score, cv_folds, tanito_sorok, teszt_sorok)
                VALUES %s
                """,
                metrics_rows,
            )

            pred_rows = [
                (
                    int(r.fact_id),
                    int(r.datum_id),
                    int(r.jarat_id),
                    int(r.megallo_id),
                    int(r.idojaras_id),
                    int(r.keses_mp),
                    float(r.prediktalt_keses_mp),
                    float(r.hiba_mp),
                    float(r.abs_hiba_mp),
                    float(r.z_score),
                    bool(r.anomalia_flag),
                    best_name,
                )
                for r in df.itertuples(index=False)
            ]
            execute_values(
                cur,
                """
                INSERT INTO dwh.fact_predikcio (
                    fact_id, datum_id, jarat_id, megallo_id, idojaras_id,
                    valos_keses_mp, prediktalt_keses_mp, hiba_mp, abs_hiba_mp,
                    z_score, anomalia_flag, modell_nev
                ) VALUES %s
                """,
                pred_rows,
            )

            # 7. Refit winning model on 100% of historical data and predict next 24h weather forecast
            forecast_count = 0
            if args.forecast_hours > 0:
                best_pipeline.fit(X, y)
                try:
                    forecast_count = generate_future_forecast(
                        cur, best_pipeline, best_name, forecast_hours=args.forecast_hours
                    )
                except requests.RequestException as exc:
                    print(f"   [WARN] Open-Meteo forecast fetch failed ({exc}); keeping historical predictions only.")

        conn.commit()
        print(
            f"\nSUCCESS: Saved {len(pred_rows)} out-of-fold predictions to dwh.fact_predikcio, "
            f"CV metrics to dwh.ml_modell_metrikak, and {forecast_count} forecast rows to dwh.fact_elorejelzes!"
        )
    finally:
        conn.close()


if __name__ == "__main__":
    main()