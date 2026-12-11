# Oil & Gas Analytics — Monitoreo y pronóstico de producción por pozo

🌐 [English](README.md) · **Español**

[![CI](https://github.com/Mrcipo/oil_gas_analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/Mrcipo/oil_gas_analytics/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white)
![XGBoost](https://img.shields.io/badge/XGBoost-forecast-EB5E28)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

## Resumen ejecutivo

Una operadora con cientos de pozos necesita saber cuáles conviene seguir operando, qué tan eficiente es cada yacimiento y cuánto va a producir cada pozo el mes que viene. Este proyecto carga los datos públicos de producción por pozo de Argentina en un esquema estrella en PostgreSQL, expone los KPIs operativos como vistas SQL (uptime, water cut, Pareto por cuenca, relación gas-petróleo) y pronostica la producción mensual de petróleo por pozo con XGBoost. El pronóstico solo se muestra para pozos que siguen activos, y un dashboard en Streamlit marca los pozos por debajo del punto de equilibrio para un precio de barril dado.

## Arquitectura y flujo de datos

```mermaid
flowchart LR
    A[datos.energia.gob.ar<br/>CSV anual por pozo] --> B[ETL en Python<br/>src/extraction · src/transformation]
    B --> V[Validación<br/>src/validation/data_quality.py]
    V --> C[(PostgreSQL 15<br/>esquema estrella)]
    C --> D[7 vistas de negocio<br/>sql/business_metrics.sql]
    C --> F[Features temporales<br/>lags · rolling · racha de ceros]
    F --> M[Forecast XGBoost por pozo<br/>+ reglas de estado operativo]
    D --> S[Dashboard Streamlit]
    M --> S
    D --> API[FastAPI]
    M --> API
```

- **Fuente:** archivos anuales de producción del portal de datos abiertos de la Secretaría de Energía (`src/extraction/extract_data.py`, API CKAN).
- **Ingesta y limpieza:** `src/main.py` ejecuta extracción, transformación y validación, y carga PostgreSQL (`src/database/`).
- **Almacenamiento:** esquema estrella con `fact_produccion` y `dim_empresa`, `dim_geografia`, `dim_pozo`, `dim_tiempo` (`sql/002_star_schema.sql`).
- **Transformación:** vistas SQL para los KPIs de negocio; features en Python en `src/features/temporal_features.py`.
- **Modelo y consumo:** modelo XGBoost guardado en `notebooks/models/xgboost_declinacion_v1.json`, servido por FastAPI (`api/main.py`) y Streamlit (`app.py`).

## Decisiones técnicas clave

- **Sin data leakage en features ni en validación.** Los lags se calculan por pozo (`groupby(id_pozo).shift(n)`) y las estadísticas móviles aplican `shift(1)` antes de la ventana, así el mes *t* nunca ve su propio valor. El modelo se valida con `TimeSeriesSplit` (5 folds) sobre datos ordenados por fecha, no con un split aleatorio.
- **Estado operativo separado del pronóstico.** Un pozo con producción cero hoy y en los lags 1 y 3 se marca `Inactivo` (`src/domain/operational_rules.py`). La salida cruda del modelo se conserva, pero el pronóstico final se oculta y se muestra el motivo, en lugar de predecir petróleo para un pozo cerrado.
- **Esquema estrella en PostgreSQL** para cortar los mismos hechos por cuenca, provincia, yacimiento, empresa, pozo y mes desde SQL, BI o la API.
- **Control de calidad antes de cargar.** Se rechazan valores negativos de `prod_pet` y filas duplicadas por `(id_pozo, fecha)`.
- **Contenedorizado y seguro por defecto.** Docker Compose levanta PostgreSQL, FastAPI, JupyterLab y Streamlit; el ETL está detrás del perfil `etl` para no recargar datos por accidente. El SQL de `sql/` se ejecuta solo al crear la base.
- **Tests en CI.** 8 tests de pytest cubren la generación de lags sin mezclar pozos, el contador de racha de ceros, la regla de pozo inactivo y las validaciones.

## Resultados / insights de negocio

Qué entrega el proyecto una vez cargados los datos:

| Pregunta | La responde |
|---|---|
| ¿Qué pozos concentran la producción en cada cuenca? | `vw_pareto_pozos_cuenca_detalle`, `vw_pareto_pozos_cuenca_resumen` |
| ¿Qué tan eficiente opera cada empresa cada yacimiento? | `vw_uptime_mensual_empresa_yacimiento` (días efectivos / días disponibles) |
| ¿Qué pozos están madurando? | `vw_water_cut_mensual_pozo` (agua / (agua + petróleo)) |
| ¿Cómo evolucionan la recuperación secundaria, el GOR y la rentabilidad anual? | `vw_recuperacion_secundaria_mensual`, `vw_gor_empresa_anual`, `vw_rentabilidad_cuenca_anual` |
| ¿Cuánto va a producir un pozo activo el mes que viene? | `GET /predict/{pozo_id}` y el gráfico Real vs Predicho |
| ¿Qué pozos están por debajo del punto de equilibrio? | Barra lateral de Streamlit: precio del barril y OPEX fijo → umbral en bbl y margen estimado por pozo |

> **Nota:** los notebooks del repo están guardados sin salidas, así que todavía no se publican métricas del modelo (RMSE, MAE, R²). Ejecutá `notebooks/03_forecasting_declinacion.ipynb` para obtener los resultados de validación cruzada por fold.

## Cómo ejecutarlo localmente

Requisito: Docker Desktop.

```bash
git clone https://github.com/Mrcipo/oil_gas_analytics.git
cd oil_gas_analytics
cp config/.env.example config/.env

# Base de datos, API, JupyterLab y dashboard
docker compose up -d --build db api_service notebook streamlit

# Cargar los datos (explícito, con el perfil "etl")
docker compose --profile etl up etl_service

# Tests
docker compose exec -T streamlit python -m pytest /workspace/tests -v
```

| Servicio | URL |
|---|---|
| Dashboard Streamlit | http://localhost:8501 |
| FastAPI (`/health`, `/runs`, `/metrics/{cuenca}`, `/predict/{pozo_id}`) | http://localhost:8000 |
| JupyterLab | http://localhost:8888 |
| PostgreSQL | localhost:5437 |

Ejemplo: `curl http://localhost:8000/metrics/Neuquina`

## Dashboard

[INSERTAR CAPTURA/GIF DEL DASHBOARD AQUÍ]

## Licencia

[MIT](LICENSE)
