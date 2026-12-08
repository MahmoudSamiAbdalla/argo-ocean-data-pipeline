# ARGO Ocean Data Pipeline

An end-to-end pipeline that turns Argo float NetCDF profiles into a queryable star schema in SQL Server, orchestrated by Airflow, transformed by dbt and explored in a Streamlit dashboard.

## Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Pipeline stages](#pipeline-stages)
- [Airflow DAG](#airflow-dag)
- [dbt transformation](#dbt-transformation)
- [Repository layout](#repository-layout)
- [Data included in the repository](#data-included-in-the-repository)
- [Quick start with Docker](#quick-start-with-docker)
- [Running without Docker](#running-without-docker)
- [Configuration](#configuration)
- [Dashboard](#dashboard)
- [Data model](#data-model)
- [What is not in this repository](#what-is-not-in-this-repository)
- [Team](#team)

## Overview

Argo floats publish temperature, salinity and pressure profiles as NetCDF files, one file per float, on the Ifremer GDAC. Each file holds a profile-by-level array plus a quality flag for every single measurement. Answering even a narrow question, such as the average temperature of a depth layer per year, means downloading files, flattening a two-dimensional array into rows, filtering on the quality flags and reshaping the result into something a BI tool can query. Doing that by hand for a handful of floats takes days and cannot be repeated.

This project does it once, in code, and keeps the output in a dimensional model:

- **Phase 1** (`argo_phase1.py`) downloads Argo profiles from the Ifremer GDAC with an on-disk cache, decodes the NetCDF variables, prefers the calibrated `*_ADJUSTED` values when they are present, keeps only measurements whose quality flag is `1` (good) or `2` (probably good), and writes one flat row per measurement to `data/processed/readings_clean.csv`. When profile files are already present in `data/floats/`, they are used instead of a download, which is how the repository runs without network access.
- **Phase 2** (`argo_phase2.py`) builds a star schema in pandas, four dimensions and one fact table, and bulk loads it into SQL Server with `fast_executemany`, or into a local SQLite file for testing. It then runs verification queries against the loaded warehouse.
- **dbt** (`dbt_ocean/`) holds the business summary as versioned, tested SQL: `mart_layer_year_summary`, a view with the averages per depth layer and year.
- **Airflow** (`airflow/dags/argo_pipeline_dag.py`) runs extract, load, dbt and a quality gate in order, weekly, with retries.
- **Phase 3** (`argo_dashboard.py`) serves a Streamlit dashboard with float tracks on a Folium map, a temperature-versus-depth curve and a per-layer summary table.

## Architecture

```mermaid
flowchart LR
  subgraph sources["Data sources"]
    GDAC["Ifremer GDAC<br/>data-argo.ifremer.fr/dac"]
    LOCAL["Local profiles<br/>data/floats/*_prof.nc"]
  end

  subgraph pipeline["Pipeline image (python:3.11-slim + ODBC Driver 18)"]
    P1["argo_phase1.py<br/>extract + clean"]
    CSV[("data/processed/<br/>readings_clean.csv")]
    P2["argo_phase2.py<br/>star schema + bulk load"]
    DBT["dbt_ocean<br/>dbt run + dbt test"]
  end

  subgraph warehouse["SQL Server 2022 container"]
    SQL[("OceanDB<br/>4 dimensions + FactOceanReadings")]
  end

  subgraph serving["Serving"]
    DASH["argo_dashboard.py<br/>Streamlit, port 8501"]
  end

  subgraph orchestration["Orchestration (Airflow, run separately)"]
    WS["Airflow webserver<br/>port 8080"]
    SCHED["Airflow scheduler"]
    DAG["DAG argo_ocean_pipeline<br/>schedule: weekly"]
  end

  GDAC --> P1
  LOCAL --> P1
  P1 --> CSV
  P1 -->|"load_all() in process"| P2
  P2 -->|"bulk load"| SQL
  DBT -->|"reads the sources, creates the mart view"| SQL
  SQL --> DASH
  WS --> DAG
  SCHED --> DAG
  DAG -->|"triggers the pipeline tasks"| pipeline
```

`docker-compose.yml` defines three services: `sqlserver` (`mcr.microsoft.com/mssql/server:2022-latest`, host port bound to `127.0.0.1:1433` only), `pipeline` (a one-shot run of `argo_phase2.py`, behind the `jobs` profile, mounting `./data`) and `dashboard` (Streamlit on port `8501`). The pipeline and the dashboard share one image built from the `Dockerfile`, which installs the Microsoft ODBC Driver 18 so `pyodbc` can reach SQL Server. Airflow is not part of the compose file: it runs on the host or in its own container, reads the project folder through `ARGO_HOME` and triggers the same scripts.

## Pipeline stages

```mermaid
flowchart TD
  A["Argo profile NetCDF<br/>one file per float"] --> B

  subgraph phase1["Phase 1: extract + clean (argo_phase1.py)"]
    B["Download with cache<br/>data/raw/WMO_prof.nc"]
    C["Decode with xarray<br/>prefer TEMP_ADJUSTED, PSAL_ADJUSTED, PRES_ADJUSTED"]
    D["Vectorised flatten<br/>profile x level to one row per measurement"]
    E["QC filter<br/>keep flags 1 and 2, null out bad temperature or salinity"]
    B --> C --> D --> E
  end

  E --> F["Flat readings<br/>float_id, cycle_number, profile_time, latitude, longitude,<br/>pressure_dbar, temperature_c, salinity_psu, year"]
  E --> G[("data/processed/readings_clean.csv")]

  F --> H

  subgraph phase2["Phase 2: star schema + load (argo_phase2.py)"]
    H["build_star<br/>split readings into dimensions and fact"]
    I["Create OceanDB if missing"]
    J["Drop and recreate 5 tables"]
    K["Bulk load with to_sql<br/>fast_executemany, chunksize 50000"]
    L["Verification queries<br/>row counts, averages, orphan check"]
    H --> I --> J --> K --> L
  end

  K --> M[("SQL Server OceanDB<br/>DimFloat, DimTime, DimLocation, DimDepthLayer, FactOceanReadings")]
  M --> N["dbt mart_layer_year_summary<br/>view: averages per depth layer and year"]
  M --> O["argo_dashboard.py<br/>Streamlit + Folium"]
```

Phase 1 never writes into the warehouse and Phase 2 never touches NetCDF beyond calling `argo_phase1.load_all()` in process, so each stage can be run and checked on its own. A file that fails to parse is logged and skipped instead of stopping the run; an empty result is raised as an error.

## Airflow DAG

```mermaid
flowchart LR
  T1["extract_and_clean<br/>PythonOperator"] --> T2["build_and_load_star_schema<br/>PythonOperator"]
  T2 --> T3["dbt_run_and_test<br/>PythonOperator"]
  T3 --> T4["quality_check<br/>PythonOperator<br/>trigger_rule: NONE_FAILED"]
```

`dag_id` is `argo_ocean_pipeline`, `schedule` is `@weekly`, `catchup` is off and the start date is 2026-01-01. Default arguments set two retries with a five minute delay.

- `extract_and_clean` calls `argo_phase1.main()`, which downloads or reuses the cached files and writes `data/processed/readings_clean.csv`.
- `build_and_load_star_schema` calls `argo_phase1.load_all()`, creates the database if it is missing, builds the star schema and loads it. On SQL Server this drops and recreates the five tables, so the worker needs `ARGO_OVERWRITE=1`.
- `dbt_run_and_test` runs `dbt run --profiles-dir .` and `dbt test --profiles-dir .` inside `dbt_ocean/`. With `ARGO_SKIP_DBT=1` the task ends in the skipped state rather than reporting a false success, which is how a SQLite test run avoids dbt.
- `quality_check` fails the DAG when the fact table is empty or when the orphan check returns a non-zero count. It uses `NONE_FAILED`, so the checks still run when dbt was skipped but never after a failure.

The DAG imports `argo_phase1` and `argo_phase2` from `ARGO_HOME` (default `/opt/argo`), so the project folder has to be mounted at that path, or the variable set to wherever it lives.

## dbt transformation

```mermaid
flowchart LR
  subgraph src["dbt sources: ocean (schema dbo)"]
    F["FactOceanReadings"]
    DL["DimDepthLayer"]
    DT["DimTime"]
    DF["DimFloat<br/>declared, not joined"]
    DC["DimLocation<br/>declared, not joined"]
  end

  F --> MART
  DL --> MART
  DT --> MART

  MART["mart_layer_year_summary<br/>materialized: view<br/>LayerName, DepthLayerKey, Year,<br/>AvgTempC, AvgSalinity, Readings"]

  MART --> OUT["dbt tests<br/>LayerName not_null<br/>Readings not_null"]
```

The project is `dbt_ocean` with profile `dbt_ocean`. All five warehouse tables are declared as sources under the `ocean` source, schema `dbo`. The single mart is materialised as a view, so the numbers are always computed from the current fact table, and `schema.yml` tests that `LayerName` and `Readings` are never null. The connection comes from `profiles.yml`: type `sqlserver`, database `OceanDB`, schema `dbo`, server `DBT_SERVER` (default `localhost`), user `DBT_USER` (default `sa`) and password from `DBT_PASSWORD`, with `trust_cert` enabled.

## Repository layout

```
.
├── argo_phase1.py                          # extract + clean NetCDF to a flat frame and CSV
├── argo_phase2.py                          # star schema build, bulk load, verification queries
├── argo_dashboard.py                       # Streamlit + Folium dashboard
├── data/
│   ├── floats/                             # 18 Argo profile files, shipped with the repository
│   │   └── *_prof.nc
│   └── processed/
│       └── readings_clean.csv.gz           # processed dataset, gzip of readings_clean.csv
├── airflow/
│   └── dags/
│       └── argo_pipeline_dag.py            # DAG argo_ocean_pipeline
├── dbt_ocean/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── sources.yml
│       └── marts/
│           ├── mart_layer_year_summary.sql
│           └── schema.yml
├── Dockerfile                              # python:3.11-slim + ODBC Driver 18, dashboard by default
├── docker-compose.yml                      # sqlserver, pipeline (jobs profile), dashboard
├── requirements.txt
└── .gitignore
```

## Data included in the repository

So that a clone runs without downloading anything first, the repository carries both the inputs and the processed output.

- **`data/floats/`** holds the 18 Argo profile files, `1901560_prof.nc` through `6902746_prof.nc`, 70,670,308 bytes in total, the largest one 17,299,836 bytes. `argo_phase1.py` uses any `*_prof.nc` found in that folder instead of downloading from the Ifremer GDAC.
- **`data/processed/readings_clean.csv.gz`** is the processed dataset, a plain gzip of `readings_clean.csv` at 9,706,845 bytes. It contains 1,322,206 readings from those 18 floats, covering 2006 to 2026, with the columns `float_id`, `cycle_number`, `profile_time`, `latitude`, `longitude`, `pressure_dbar`, `temperature_c`, `salinity_psu` and `year`.

```bash
gunzip -k data/processed/readings_clean.csv.gz   # restores data/processed/readings_clean.csv (108,263,142 bytes)
```

The pipeline itself does not read the compressed file: `argo_phase1.py` rebuilds `readings_clean.csv` from the NetCDF files in `data/floats/`, and `argo_phase2.py` loads the warehouse from that same in-memory frame. The gzip is there so the processed dataset can be inspected, or loaded into another tool, without running the pipeline again.

## Quick start with Docker

SQL Server refuses to start without an SA password, so the compose file requires one from the environment:

```bash
# Linux / macOS
export MSSQL_SA_PASSWORD='<a strong password>'

# Windows (cmd)
set MSSQL_SA_PASSWORD=<a strong password>
```

Alternatively put `MSSQL_SA_PASSWORD=<a strong password>` in a `.env` file next to `docker-compose.yml`. If the variable is missing, `docker compose` stops with a message instead of starting a broken stack.

```bash
docker compose up -d sqlserver      # warehouse on 127.0.0.1:1433
docker compose run --rm pipeline    # extract, clean, build the star schema, load
docker compose up dashboard         # http://localhost:8501
```

The `pipeline` service runs `python argo_phase2.py --overwrite`, because the database inside the container is disposable and there is no terminal to confirm the drop interactively.

## Running without Docker

```bash
pip install -r requirements.txt
python argo_phase1.py                 # writes data/processed/readings_clean.csv
python argo_phase2.py                 # loads OceanDB, asks you to type the database name first
python argo_phase2.py --overwrite     # same, without the confirmation prompt
python argo_phase2.py --sqlite        # local test: ocean_test.db, no SQL Server needed
streamlit run argo_dashboard.py       # dashboard on http://localhost:8501
```

Without Docker you also need the Microsoft ODBC Driver 18 for SQL Server installed for `pyodbc`. If the driver is missing, or the login fails, or the server is unreachable, `argo_phase2.py` reports which step failed and the likely cause instead of a raw traceback.

For a dashboard over the SQLite test file:

```bash
set ARGO_USE_SQLITE=1
streamlit run argo_dashboard.py
```

### Flags and the destructive reload

`argo_phase2.py` performs a full refresh. It **drops and recreates** `DimFloat`, `DimTime`, `DimLocation`, `DimDepthLayer` and `FactOceanReadings`, then reloads them. All existing rows in those five tables are deleted.

- On SQL Server the script prints the database name and the table list, then requires you to type the database name to continue.
- `--overwrite` (or `ARGO_OVERWRITE=1`) skips the prompt. This is what the compose `pipeline` service and the Airflow worker use.
- With `--sqlite` there is no prompt, because the target is a throwaway test file.
- When the script runs without a terminal and without `--overwrite`, it refuses to continue rather than waiting forever.

Take a backup before pointing it at a database that holds anything you care about.

## Configuration

| Variable | Used by | Purpose |
| --- | --- | --- |
| `MSSQL_SA_PASSWORD` | `docker-compose.yml` | Required by the SQL Server container and by the connection string it builds. No password is stored in the repository. |
| `ARGO_DB_URL` | `argo_phase2.py`, `argo_dashboard.py` | Full SQLAlchemy URL, for example a SQL login. When unset, a Windows trusted connection to `ARGO_SERVER` is used. |
| `ARGO_SERVER` | `argo_phase2.py` | SQL Server host, default `localhost`. |
| `ARGO_ODBC_DRIVER` | `argo_phase2.py` | ODBC driver name, default `ODBC Driver 18 for SQL Server`. |
| `ARGO_OVERWRITE` | `argo_phase2.py`, DAG | `1` skips the destructive reload confirmation. |
| `ARGO_USE_SQLITE` | `argo_dashboard.py` | `1` makes the dashboard read the local `ocean_test.db`. |
| `ARGO_HOME` | DAG | Project folder the DAG imports from, default `/opt/argo`. |
| `ARGO_SKIP_DBT` | DAG | `1` marks the dbt task as skipped instead of failing on a SQLite-only run. |
| `DBT_SERVER`, `DBT_USER`, `DBT_PASSWORD` | `dbt_ocean/profiles.yml` | dbt connection: server (default `localhost`), user (default `sa`) and the password, which has no default. |

## Dashboard

`argo_dashboard.py` reads the warehouse through SQLAlchemy and aggregates in the database, so the browser only receives small result sets. Two sidebar filters, float ID and year, drive every panel.

- **KPI row:** total readings, number of floats, number of profiles, average temperature and average salinity. The averages are weighted by the non-null counts, so missing salinity does not skew them.
- **Float trajectories:** a Folium map with one coloured track per float. Lines are split at the dateline, and longitudes are unwrapped around their median before the view is fitted, so a float crossing 180 degrees is not drawn across the world. Profiles without a usable position, including `0, 0` placeholders, are dropped from the map and counted in a sidebar caption. When the selection spans more than one basin the map shows a world view and asks you to pick a single float instead of zooming to a band.
- **Temperature versus depth:** a Plotly line chart with the depth axis reversed, so the surface is at the top.
- **Average by depth layer and year:** a table of `AvgTempC`, `AvgSalinity` and `Readings` per layer and year, sorted by year and layer key.

If the warehouse is unreachable, the page shows a message asking whether `argo_phase2.py` has been run, instead of a stack trace.

## Data model

A star schema: descriptive attributes live once in the dimensions, and the fact table keeps keys plus measures.

| Table | Grain | Columns |
| --- | --- | --- |
| `DimFloat` | one row per float | `FloatKey`, `FloatId` |
| `DimTime` | one row per profile date | `TimeKey` (`yyyymmdd`), `FullDate`, `Year`, `Quarter`, `Month`, `MonthName`, `Day` |
| `DimLocation` | one row per rounded position | `LocationKey`, `Latitude`, `Longitude`, `Hemisphere` |
| `DimDepthLayer` | fixed list of four layers | `DepthLayerKey`, `LayerName`, `MinPressureDbar`, `MaxPressureDbar` |
| `FactOceanReadings` | one row per measurement | `ReadingKey`, `FloatKey`, `TimeKey`, `LocationKey`, `DepthLayerKey`, `CycleNumber`, `ProfileTime`, `PressureDbar`, `TemperatureC`, `SalinityPsu` |

Depth layers are assigned by pressure, where 1 dbar is approximately 1 m: Epipelagic (0 to 200), Mesopelagic (200 to 1000), Bathypelagic (1000 to 4000) and Abyssopelagic (4000 to 12000). Surrogate keys are generated in pandas rather than by identity columns, so the same code loads SQL Server and SQLite. The load order follows the foreign keys: dimensions first, then the fact table. The verification queries at the end of Phase 2 report row counts, averages per depth layer and year, and an orphan count that must be zero.

## What is not in this repository

- `data/raw/`, the download cache that `argo_phase1.py` writes when it fetches from the GDAC.
- The uncompressed `data/processed/readings_clean.csv`, at 108,263,142 bytes. The repository carries the gzip instead.
- Any `*.db` or `*.sqlite` file, so no warehouse dump and no test database.
- Virtual environments, `__pycache__`, `*.pyc`, editor and OS files.
- Secrets: `.env` files, logs and passwords. The SQL Server password is required from the environment and the dbt password from `DBT_PASSWORD`; neither has a value in the repository.

`.gitignore` tracks `data/floats/` and `data/processed/readings_clean.csv.gz` and ignores the rest of `data/`, so a download cache, an uncompressed CSV or a database file cannot be committed by accident.

## Team

Dr. Mahmoud Sami  
Associate Professor of Marine Science,  
Suez Canal University
