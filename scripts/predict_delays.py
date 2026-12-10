import numpy as np
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "bkk_meteo",
    "user": "bi_user",
    "password": "bi_pass",
}

ANOMALY_THRESHOLD_SEC = 300  # >5 min unexpected deviation = anomaly


def main():
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            # 1. Create ML output tables in dwh if they don't exist yet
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
                    anomalia_flag BOOLEAN,
                    modell_nev VARCHAR(50)
                );

                CREATE TABLE IF NOT EXISTS dwh.ml_modell_metrikak (
                    modell_nev VARCHAR(50) PRIMARY KEY,
                    mae_mp DOUBLE PRECISION,
                    rmse_mp DOUBLE PRECISION,
                    r2_score DOUBLE PRECISION,
                    tanito_sorok INTEGER,
                    teszt_sorok INTEGER,
                    futas_idopont TIMESTAMP DEFAULT NOW()
                );

                CREATE INDEX IF NOT EXISTS idx_pred_fact_id ON dwh.fact_predikcio (fact_id);
                CREATE INDEX IF NOT EXISTS idx_pred_datum_id ON dwh.fact_predikcio (datum_id);
                CREATE INDEX IF NOT EXISTS idx_pred_jarat_id ON dwh.fact_predikcio (jarat_id);
                CREATE INDEX IF NOT EXISTS idx_pred_megallo_id ON dwh.fact_predikcio (megallo_id);
                CREATE INDEX IF NOT EXISTS idx_pred_idojaras_id ON dwh.fact_predikcio (idojaras_id);
                CREATE INDEX IF NOT EXISTS idx_pred_anomalia ON dwh.fact_predikcio (anomalia_flag);
            """)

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

            # 3. Prepare features and train/test split
            df["munkanap_int"] = df["munkanap_e"].astype(int)
            df["buszsav_int"] = df["buszsav_e"].astype(int)
            num_features = ["ora", "munkanap_int", "buszsav_int", "forgalmi_suly"]
            cat_features = [
                "csucsido_kategoria",
                "jarmutipus",
                "viszonylat_jelzes",
                "kerulet",
                "homerseklet_sav",
                "csapadek_kategoria",
                "szel_erosseg",
                "latotavolsag_kategoria",
            ]

            X = df[num_features + cat_features]
            y = df["keses_mp"].astype(float)

            X_train, X_test, y_train, y_test = train_test_split(
                X, y, test_size=0.2, random_state=42
            )

            preprocessor = ColumnTransformer(
                transformers=[
                    ("num", StandardScaler(), num_features),
                    ("cat", OneHotEncoder(handle_unknown="ignore"), cat_features),
                ]
            )

            models = {
                "LinearRegression": Pipeline([
                    ("prep", preprocessor),
                    ("reg", LinearRegression()),
                ]),
                "RandomForest": Pipeline([
                    ("prep", preprocessor),
                    ("reg", RandomForestRegressor(
                        n_estimators=150,
                        max_depth=12,
                        min_samples_leaf=3,
                        random_state=42,
                        n_jobs=-1,
                    )),
                ]),
            }

            # 4. Train, evaluate, and compare models
            print("\n2. Training & evaluating models (80/20 split)...")
            metrics_rows = []
            best_name = None
            best_mae = float("inf")
            best_pipeline = None

            for name, pipe in models.items():
                pipe.fit(X_train, y_train)
                y_pred_test = pipe.predict(X_test)

                mae = float(mean_absolute_error(y_test, y_pred_test))
                rmse = float(np.sqrt(mean_squared_error(y_test, y_pred_test)))
                r2 = float(r2_score(y_test, y_pred_test))

                print(f"   [{name}] MAE: {mae:.1f} mp ({mae/60:.2f} perc) | RMSE: {rmse:.1f} mp | R2: {r2:.3f}")
                metrics_rows.append((name, round(mae, 2), round(rmse, 2), round(r2, 4), len(X_train), len(X_test)))

                if mae < best_mae:
                    best_mae = mae
                    best_name = name
                    best_pipeline = pipe

            print(f"\n   -> Best model selected: {best_name} (MAE = {best_mae:.1f} mp)")

            # 5. Generate predictions & anomaly flags across all DWH rows
            all_preds = best_pipeline.predict(X)
            df["prediktalt_keses_mp"] = np.round(all_preds, 1)
            df["hiba_mp"] = np.round(df["keses_mp"] - df["prediktalt_keses_mp"], 1)
            df["abs_hiba_mp"] = np.round(np.abs(df["hiba_mp"]), 1)
            df["anomalia_flag"] = df["abs_hiba_mp"] > ANOMALY_THRESHOLD_SEC

            anomaly_count = int(df["anomalia_flag"].sum())
            print(f"3. Anomaly detection (> {ANOMALY_THRESHOLD_SEC} mp deviation): {anomaly_count} anomalies flagged.")

            # 6. Write metrics & predictions into PostgreSQL DWH
            cur.execute("TRUNCATE TABLE dwh.fact_predikcio RESTART IDENTITY;")
            cur.execute("TRUNCATE TABLE dwh.ml_modell_metrikak;")

            execute_values(
                cur,
                """
                INSERT INTO dwh.ml_modell_metrikak
                    (modell_nev, mae_mp, rmse_mp, r2_score, tanito_sorok, teszt_sorok)
                VALUES %s
                """,
                metrics_rows,
            )

            pred_rows = [
                (
                    int(r["fact_id"]),
                    int(r["datum_id"]),
                    int(r["jarat_id"]),
                    int(r["megallo_id"]),
                    int(r["idojaras_id"]),
                    int(r["keses_mp"]),
                    float(r["prediktalt_keses_mp"]),
                    float(r["hiba_mp"]),
                    float(r["abs_hiba_mp"]),
                    bool(r["anomalia_flag"]),
                    best_name,
                )
                for _, r in df.iterrows()
            ]
            execute_values(
                cur,
                """
                INSERT INTO dwh.fact_predikcio (
                    fact_id, datum_id, jarat_id, megallo_id, idojaras_id,
                    valos_keses_mp, prediktalt_keses_mp, hiba_mp, abs_hiba_mp,
                    anomalia_flag, modell_nev
                ) VALUES %s
                """,
                pred_rows,
            )

        conn.commit()
        print(f"\nSUCCESS: Saved {len(pred_rows)} predictions to dwh.fact_predikcio and metrics to dwh.ml_modell_metrikak!")
    finally:
        conn.close()


if __name__ == "__main__":
    main()