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
