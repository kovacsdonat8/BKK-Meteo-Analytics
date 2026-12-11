# BKK-Meteo-Analytics

Teljes körű Business Intelligence (BI), adattárház- (DWH) és gépi tanulási (ML) platform, amely azt vizsgálja, hogyan befolyásolják a budapesti időjárási viszonyok a BKK közösségi közlekedésének késéseit és pontossági arányát (OTP – On-Time Performance) az `Autóbusz`, `Villamos`, `Trolibusz` és `HÉV` járműtípusokon.

**Technológiai stack:** Python, PostgreSQL + PostGIS (`postgis/postgis:16-3.4`), BKK FUTÁR OTP API & Statikus GTFS, Open-Meteo Weather & Forecast API, scikit-learn és Power BI.

---

## Dashboard bemutató

### 1. Vezetői áttekintő és járatonkénti teljesítmény

![Vezetői áttekintő és járatonkénti teljesítmény](docs/images/screenshot1.png)

- **Fő KPI mutatók:** Összesített forgalmi mutatók (**2,13 perc** átlagos késés, **1,10 perc** medián késés, **65,48%** pontossági arány **81 395** összes / **79 958** érvényes mérés alapján).
- **Járműtípus-összehasonlítás és járatrangsor:** Az átlagos késés összehasonlítása `Autóbusz`, `Villamos`, `Trolibusz` és `HÉV` bontásban, valamint görgethető, viszonylatszintű késési rangsor.
- **Interaktív szűrők:** Dinamikus szűrés járműtípus (`jarmutipus`), napszak/csúcsidő (`csucsido_kategoria`) és csapadékkategória (`csapadek_kategoria`) szerint.

### 2. Időjárási hatásmátrix

![Időjárási hatásmátrix](docs/images/screenshot2.png)

- **Csapadékkategóriás kereszttábla:** Az átlagos késés (perc) és a pontossági arány (OTP %) részletes bontása időjárási kategóriák (`Gyenge eső (<3 mm/h)`, `Havazás`, `Intenzív eső (>3 mm/h)`, `Száraz`) és járműtípusok szerint.
- **Csúcsidőszaki szűrés:** Interaktív `csucsido_kategoria` választó, amely jól mutatja, hogyan rontja az eső és a havazás a felszíni járművek (`Autóbusz`, `Villamos`, `Trolibusz`) pontosságát, miközben a külön pályán közlekedő `HÉV` járatok többségében **>92%** feletti OTP értéket tartanak.

### 3. Térinformatikai (geospatiális) megállószintű késéselemzés

![Térinformatikai megállószintű késéselemzés](docs/images/screenshot3.png)

- **Budapesti hálózati térkép:** A megállók koordinátáit (`lat`, `lon`) jeleníti meg járműtípus szerinti színkódolással (`Autóbusz`, `Villamos`, `Trolibusz`, `HÉV`) Budapest és a külső HÉV-vonalak térségében.
- **Legnagyobb késésű gócok táblája:** Rendezhető lista a legmagasabb átlagos késést (percben) mutató viszonylat–megálló párosokról és kerületekről (`viszonylat_jelzes`, `megallo_nev`, `kerulet`).

### 4. ML késés-előrejelzés és anomáliadetektálás

![ML késés-előrejelzés és anomáliadetektálás](docs/images/screenshot4.png)

- **Modellkiértékelés (`ml_modell_metrikak`):** A `LinearRegression` (MAE **123,93 mp**, RMSE **203,88 mp**, R² **0,16**) és a `RandomForest` (MAE **112,83 mp**, RMSE **184,72 mp**, R² **0,31**) modellek teljesítményének összehasonlítása.
- **Valós vs. prediktált késés:** A tényleges és a becsült átlagos késés összevetése járműtípusonként, kiegészítve az azonosított anomáliák számával (~5 ezer rekord az `anomalia_flag` jelző alapján).
- **Anomáliavizsgáló táblázat:** Egyedi kiugró események részletes listája viszonylat, megálló és kerület szerint, a valós késés (`valos_keses_mp`), a prediktált késés (`prediktalt_keses_mp`) és a hiba (`hiba_mp`) feltüntetésével.

---

## Architektúra és adatfolyam (Pipeline)

1. **Adatgyűjtés (Ingestion)**
   - `scripts/setup_static_data.py`: Letölti és kicsomagolja a BKK statikus GTFS állományát (`routes.txt`, `stops.txt`, `trips.txt`, `stop_times.txt`), valamint előállítja a KSH 23 kerületi népsűrűségi és forgalmi súly referenciafájlt (`raw_data/budapest_keruletek.csv`).
   - `scripts/collect_data.py`: Paraméterezhető adatgyűjtő, amely lekéri a valós idejű BKK FUTÁR járatkéséseket (`staging.raw_futar`) és az Open-Meteo órás/historikus kerületi időjárási adatokat (`staging.raw_weather`), valamint archiválja a nyers `.json.gz` mentéseket a `raw_data/` mappába.
   - `scripts/import_snow_data.py`: Korábbi havazási események közlekedési és Open-Meteo meteorológiai adatainak visszatöltése (`snow_futar.csv`, `snow_weather.csv`).
2. **PostgreSQL / PostGIS adattárház**
   - `docker-compose.yml` és `sql/init.sql`: Felépíti a PostgreSQL 16 + PostGIS 3.4 adatbázist a `staging` és `dwh` sémákkal, valamint GIST térinformatikai indexekkel.
3. **Inkrementális ETL és adatminőség-ellenőrzés (DQ)**
   - `scripts/run_etl_and_tests.py`: Vízjel-alapú (`dwh.etl_watermark`) inkrementális ténytábla-betöltést végez, SCD Type 2 verziózást alkalmaz a `dwh.dim_jarat` táblán, SCD Type 1 frissítést a `dwh.dim_megallo` táblán, naplózza a futásokat a `dwh.etl_run_log` táblába, és lefuttatja az automatizált adatminőségi (DQ) teszteket.
4. **Prediktív modellezés és 24 órás előrejelzés**
   - `scripts/predict_delays.py`: 5-szörös keresztvalidációval (K-Fold CV) tanítja a `LinearRegression` és `RandomForestRegressor` modelleket, az out-of-fold predikciókat és a >300 mp eltérésű anomáliákat a `dwh.fact_predikcio` táblába menti (a metrikákat pedig a `dwh.ml_modell_metrikak` táblába), valamint 24 órás Open-Meteo időjárás-alapú késési kockázati előrejelzést készít a `dwh.fact_elorejelzes` táblába.

---

## Adattárház séma (Data Warehouse Schema)

```mermaid
erDiagram
    dim_idopont ||--o{ fact_jarat_teljesitmeny : "datum_id"
    dim_jarat ||--o{ fact_jarat_teljesitmeny : "jarat_id"
    dim_megallo ||--o{ fact_jarat_teljesitmeny : "megallo_id"
    dim_idojaras ||--o{ fact_jarat_teljesitmeny : "idojaras_id"

    fact_jarat_teljesitmeny ||--o| fact_predikcio : "fact_id"
    dim_idopont ||--o{ fact_predikcio : "datum_id"
    dim_jarat ||--o{ fact_predikcio : "jarat_id"
    dim_megallo ||--o{ fact_predikcio : "megallo_id"
    dim_idojaras ||--o{ fact_predikcio : "idojaras_id"

    dim_idopont {
        int datum_id PK
        date datum
        int ev
        int honap
        varchar nap_neve
        int ora
        boolean munkanap_e
        varchar csucsido_kategoria
    }

    dim_jarat {
        int jarat_id PK
        varchar bkk_route_id UK
        varchar viszonylat_jelzes
        varchar jarmutipus
        varchar uzemelteto
    }

    dim_megallo {
        int megallo_id PK
        varchar bkk_stop_id UK
        varchar megallo_nev
        float lat
        float lon
        varchar kerulet
        float forgalmi_suly
        boolean vegallomas_e
    }

    dim_idojaras {
        int idojaras_id PK
        varchar homerseklet_sav
        varchar csapadek_kategoria
        varchar szel_erosseg
    }

    fact_jarat_teljesitmeny {
        bigint fact_id PK
        int datum_id FK
        int jarat_id FK
        int megallo_id FK
        int idojaras_id FK
        timestamp tervezett_erkezes
        timestamp tenyleges_erkezes
        int keses_mp
        boolean kimaradt_jarat_flag
        varchar keses_kategoria
    }

    fact_predikcio {
        bigint pred_id PK
        bigint fact_id FK
        int datum_id FK
        int jarat_id FK
        int megallo_id FK
        int idojaras_id FK
        varchar modell_nev
        float valos_keses_mp
        float prediktalt_keses_mp
        float hiba_mp
        float abs_hiba_mp
        boolean anomalia_flag
    }

    ml_modell_metrikak {
        varchar modell_nev PK
        timestamp futas_idopont
        float mae_mp
        float rmse_mp
        float r2_score
        int tanito_sorok
        int teszt_sorok
    }
```

- A fenti fő csillagséma-entitások mellett az [sql/init.sql](sql/init.sql) kezeli az SCD Type 2/1 metaadat-oszlopokat (`dim_jarat.valid_from`, `valid_to`, `is_current`, `buszsav_e`; `dim_megallo.geom`, `nepsuruseg`, `updated_at`), a látótávolsági kategóriákat (`dim_idojaras.latotavolsag_kategoria`), a 24 órás időjárás-alapú előrejelzéseket (`dwh.fact_elorejelzes`), valamint az ETL vezérlőtáblákat (`dwh.etl_watermark`, `dwh.etl_run_log`).

---

## Projektstruktúra

```text
BKK-Meteo-Analytics/
├── docs/
│   └── images/
│       ├── screenshot1.png
│       ├── screenshot2.png
│       ├── screenshot3.png
│       └── screenshot4.png
├── raw_data/
│   ├── futar/
│   ├── gtfs/
│   ├── weather/
│   ├── budapest_keruletek.csv
│   ├── snow_futar.csv
│   └── snow_weather.csv
├── scheduling/
│   ├── crontab.example
│   ├── install_cron.sh
│   └── register_windows_tasks.ps1
├── scripts/
│   ├── collect_data.py
│   ├── import_snow_data.py
│   ├── predict_delays.py
│   ├── run_etl_and_tests.py
│   └── setup_static_data.py
├── sql/
│   └── init.sql
├── .env.example
└── docker-compose.yml
```

---

## Gyors indítás (Quick Start)

### Előfeltételek

- Docker és Docker Compose
- Python 3.10+
- BKK FUTÁR OpenTripPlanner API kulcs

### Telepítés és futtatás

1. **Környezeti változók beállítása:**
   Másold le a `.env.example` fájlt `.env` néven, majd add meg a `BKK_API_KEY` értéket (és igény szerint az adatbázis-beállításokat):
   ```bash
   cp .env.example .env
   ```

2. **PostgreSQL / PostGIS elindítása:**
   ```bash
   docker compose up -d
   ```
   Ez létrehozza és inicializálja a `bkk_meteo` adatbázist az `sql/init.sql` alapján.

3. **Statikus GTFS és kerületi referenciaadatok letöltése:**
   ```bash
   python scripts/setup_static_data.py
   ```

4. **Élő közlekedési és időjárási adatok gyűjtése:**
   ```bash
   python scripts/collect_data.py
   ```
   Opcionális kapcsolók: `--mode futar|weather|all`, `--bbox`, `--districts`, `--past-hours`.

5. **Inkrementális ETL és adatminőségi tesztek futtatása:**
   ```bash
   python scripts/run_etl_and_tests.py
   ```
   Opcionális kapcsolók: `--skip-static`, `--full-refresh`.

6. **ML modellek tanítása, anomáliadetektálás és 24 órás előrejelzés:**
   ```bash
   python scripts/predict_delays.py
   ```
   Opcionális kapcsolók: `--cv-folds`, `--forecast-hours`, `--anomaly-threshold`.

---

## Ütemezés

Az automatizált futtatáshoz kész sablonok találhatók a `scheduling/` könyvtárban:

- **Linux / macOS (cron):** `scheduling/crontab.example` és `scheduling/install_cron.sh`
- **Windows (Feladatütemező / Task Scheduler):** `scheduling/register_windows_tasks.ps1`
