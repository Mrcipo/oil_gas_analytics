# Oil & Gas Analytics — Per-Well Production Monitoring and Forecast

🌐 **English** · [Español](README.es.md)

[![CI](https://github.com/Mrcipo/oil_gas_analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/Mrcipo/oil_gas_analytics/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white)
![XGBoost](https://img.shields.io/badge/XGBoost-forecast-EB5E28)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

## Executive summary

An operator with hundreds of wells needs to know which ones are still worth running, how efficiently each field operates and how much each well will produce next month. This project loads Argentina's public well-level production data into a PostgreSQL star schema, exposes the operational KPIs as SQL views (uptime, water cut, Pareto by basin, gas-oil ratio), and forecasts monthly oil per well with XGBoost. The forecast is only shown for wells that are still active, and a Streamlit dashboard flags wells below break-even for a given barrel price.

## Architecture and data flow

```mermaid
flowchart LR
    A[datos.energia.gob.ar<br/>yearly CSV per well] --> B[ETL in Python<br/>src/extraction · src/transformation]
    B --> V[Validation<br/>src/validation/data_quality.py]
    V --> C[(PostgreSQL 15<br/>star schema)]
    C --> D[7 business views<br/>sql/business_metrics.sql]
    C --> F[Temporal features<br/>lags · rolling · zero streak]
    F --> M[XGBoost per-well forecast<br/>+ operating-status rules]
    D --> S[Streamlit dashboard]
    M --> S
    D --> API[FastAPI]
    M --> API
```

- **Source:** yearly production files from the Energy Secretariat open-data portal (`src/extraction/extract_data.py`, CKAN API).
- **Ingestion and cleaning:** `src/main.py` runs extraction, transformation and validation, then loads PostgreSQL (`src/database/`).
- **Storage:** star schema with `fact_produccion` and `dim_empresa`, `dim_geografia`, `dim_pozo`, `dim_tiempo` (`sql/002_star_schema.sql`).
- **Transformation:** SQL views for business KPIs; Python features in `src/features/temporal_features.py`.
- **Model and consumption:** XGBoost model saved at `notebooks/models/xgboost_declinacion_v1.json`, served by FastAPI (`api/main.py`) and Streamlit (`app.py`).

## Key technical decisions

- **No data leakage in features or validation.** Lags are computed per well (`groupby(id_pozo).shift(n)`) and rolling statistics use `shift(1)` before the window, so month *t* never sees its own value. The model is validated with `TimeSeriesSplit` (5 folds) on data sorted by date, not with a random split.
- **Operating status separated from the forecast.** A well with zero production now and in lags 1 and 3 is marked `Inactivo` (`src/domain/operational_rules.py`). The raw model output is kept, but the final forecast is hidden and the reason is shown, instead of predicting oil from a shut-in well.
- **Star schema in PostgreSQL** so the same facts can be sliced by basin, province, field, company, well and month from SQL, BI or the API.
- **Data-quality gate before loading.** Negative `prod_pet` values and duplicate `(id_pozo, fecha)` rows are rejected.
- **Containerized and safe by default.** Docker Compose runs PostgreSQL, FastAPI, JupyterLab and Streamlit; the ETL sits behind the `etl` profile so it never reloads data by accident. The SQL in `sql/` runs automatically when the database is created.
- **Tests in CI.** 8 pytest tests cover lag generation without mixing wells, the zero-streak counter, the inactive-well rule and the validation checks.

## Results / business insights

What the project delivers once the data is loaded:

| Question | Delivered by |
|---|---|
| Which wells concentrate production in each basin? | `vw_pareto_pozos_cuenca_detalle`, `vw_pareto_pozos_cuenca_resumen` |
| How efficiently does each company operate each field? | `vw_uptime_mensual_empresa_yacimiento` (effective days / available days) |
| Which wells are maturing? | `vw_water_cut_mensual_pozo` (water / (water + oil)) |
| How do secondary recovery, GOR and yearly profitability evolve? | `vw_recuperacion_secundaria_mensual`, `vw_gor_empresa_anual`, `vw_rentabilidad_cuenca_anual` |
| How much will an active well produce next month? | `GET /predict/{pozo_id}` and the Real vs Predicted chart |
| Which wells are below break-even? | Streamlit sidebar: barrel price and fixed OPEX → threshold in bbl and estimated margin per well |

> **Note:** the notebooks in the repo are saved without outputs, so no model metrics (RMSE, MAE, R²) are published here yet. Run `notebooks/03_forecasting_declinacion.ipynb` to get the cross-validation results per fold.

## Run it locally

Prerequisites: Docker Desktop.

```bash
git clone https://github.com/Mrcipo/oil_gas_analytics.git
cd oil_gas_analytics
cp config/.env.example config/.env

# Database, API, JupyterLab and dashboard
docker compose up -d --build db api_service notebook streamlit

# Load the data (explicit, under the "etl" profile)
docker compose --profile etl up etl_service

# Tests
docker compose exec -T streamlit python -m pytest /workspace/tests -v
```

| Service | URL |
|---|---|
| Streamlit dashboard | http://localhost:8501 |
| FastAPI (`/health`, `/runs`, `/metrics/{cuenca}`, `/predict/{pozo_id}`) | http://localhost:8000 |
| JupyterLab | http://localhost:8888 |
| PostgreSQL | localhost:5437 |

Example: `curl http://localhost:8000/metrics/Neuquina`

## Dashboard

[INSERTAR CAPTURA/GIF DEL DASHBOARD AQUÍ]

## License

[MIT](LICENSE)
