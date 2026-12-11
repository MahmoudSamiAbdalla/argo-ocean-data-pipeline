# ===== ARGO Phase 2: Star Schema + Bulk Load (SQL Server) =====
# How to run it (Windows):
# 0) Keep this file next to argo_phase1.py (rename it from .txt to .py)
# 1) pip install pandas xarray netCDF4 requests numpy sqlalchemy pyodbc
# 2) SQL Server must be running, and "ODBC Driver 17 or 18 for SQL Server" installed
# 3) python argo_phase2.py                 -> loads the OceanDB database into SQL Server
#    if the server name is not localhost:  set ARGO_SERVER=localhost\SQLEXPRESS
#    if you have a user/password (or Docker): set ARGO_DB_URL=mssql+pyodbc://sa:PASS@host:1433/OceanDB?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes
#    to try it without SQL Server:         python argo_phase2.py --sqlite
#    Warning: the load drops and recreates 5 tables. On SQL Server you must confirm (type the database name) or run with --overwrite.
# Result: 4 dimensions + FactOceanReadings, then it prints join queries to verify the load.
import os
import sys
import logging
import urllib.parse
from contextlib import contextmanager

import numpy as np
import pandas as pd
from sqlalchemy import (BigInteger, Column, Float, ForeignKey, Integer, MetaData,
                        SmallInteger, String, Table, DateTime, Date, create_engine, text)

import argo_phase1 as p1  # extract + clean from phase 1

DB_NAME = "OceanDB"
SERVER = os.environ.get("ARGO_SERVER", "localhost")
DRIVER = os.environ.get("ARGO_ODBC_DRIVER", "ODBC Driver 18 for SQL Server")

# ---------------------------------------------------------------- schema
# Why: defining the star schema once in SQLAlchemy lets the same code create it on
# SQL Server (production) and SQLite (quick local test).
md = MetaData()
_nopk = dict(autoincrement=False)  # surrogate keys are generated in pandas, not by IDENTITY

DimFloat = Table("DimFloat", md,
    Column("FloatKey", Integer, primary_key=True, **_nopk),
    Column("FloatId", String(20), nullable=False, unique=True))

DimTime = Table("DimTime", md,
    Column("TimeKey", Integer, primary_key=True, **_nopk),  # yyyymmdd
    Column("FullDate", Date, nullable=False),
    Column("Year", SmallInteger, nullable=False),
    Column("Quarter", SmallInteger, nullable=False),
    Column("Month", SmallInteger, nullable=False),
    Column("MonthName", String(12), nullable=False),
    Column("Day", SmallInteger, nullable=False))

DimLocation = Table("DimLocation", md,
    Column("LocationKey", Integer, primary_key=True, **_nopk),
    Column("Latitude", Float, nullable=False),
    Column("Longitude", Float, nullable=False),
    Column("Hemisphere", String(10), nullable=False))

DimDepthLayer = Table("DimDepthLayer", md,
    Column("DepthLayerKey", Integer, primary_key=True, **_nopk),
    Column("LayerName", String(30), nullable=False),
    Column("MinPressureDbar", Float, nullable=False),
    Column("MaxPressureDbar", Float, nullable=False))

FactOceanReadings = Table("FactOceanReadings", md,
    Column("ReadingKey", BigInteger, primary_key=True, **_nopk),
    Column("FloatKey", Integer, ForeignKey("DimFloat.FloatKey"), nullable=False),
    Column("TimeKey", Integer, ForeignKey("DimTime.TimeKey"), nullable=False),
    Column("LocationKey", Integer, ForeignKey("DimLocation.LocationKey"), nullable=False),
    Column("DepthLayerKey", Integer, ForeignKey("DimDepthLayer.DepthLayerKey"), nullable=False),
    Column("CycleNumber", Integer, nullable=False),
    Column("ProfileTime", DateTime, nullable=False),
    Column("PressureDbar", Float, nullable=False),
    Column("TemperatureC", Float),
    Column("SalinityPsu", Float))

# Depth layers by pressure (1 dbar ~ 1 m). Static, so built from a list.
LAYERS = [(1, "Epipelagic", 0, 200), (2, "Mesopelagic", 200, 1000),
          (3, "Bathypelagic", 1000, 4000), (4, "Abyssopelagic", 4000, 12000)]


# ------------------------------------------------------------ transform
def build_star(df: pd.DataFrame) -> dict:
    """Split the flat readings frame into 4 dimensions + 1 fact (vectorised, no loops).

    Why: dimensions hold descriptive attributes once; the fact keeps only keys and
    measures. That is what makes joins/aggregations fast and storage small.
    """
    d = df.copy()
    d["lat_r"] = d["latitude"].round(3)
    d["lon_r"] = d["longitude"].round(3)
    d["date"] = d["profile_time"].dt.normalize()

    dim_float = pd.DataFrame({"FloatId": sorted(d["float_id"].unique())})
    dim_float.insert(0, "FloatKey", np.arange(1, len(dim_float) + 1))

    dates = pd.DataFrame({"FullDate": sorted(d["date"].unique())})
    dim_time = pd.DataFrame({
        "TimeKey": dates["FullDate"].dt.strftime("%Y%m%d").astype(int),
        "FullDate": dates["FullDate"].dt.date,
        "Year": dates["FullDate"].dt.year, "Quarter": dates["FullDate"].dt.quarter,
        "Month": dates["FullDate"].dt.month, "MonthName": dates["FullDate"].dt.month_name(),
        "Day": dates["FullDate"].dt.day})

    loc = d[["lat_r", "lon_r"]].drop_duplicates().sort_values(["lat_r", "lon_r"]).reset_index(drop=True)
    dim_loc = pd.DataFrame({"LocationKey": np.arange(1, len(loc) + 1),
                            "Latitude": loc["lat_r"], "Longitude": loc["lon_r"],
                            "Hemisphere": np.where(loc["lat_r"] >= 0, "North", "South")})

    dim_layer = pd.DataFrame(LAYERS, columns=["DepthLayerKey", "LayerName",
                                              "MinPressureDbar", "MaxPressureDbar"])

    # Lookups via merge (hash joins) instead of per-row Python lookups.
    d = d.merge(dim_float.rename(columns={"FloatId": "float_id"}), on="float_id")
    d = d.merge(dim_loc.rename(columns={"Latitude": "lat_r", "Longitude": "lon_r"})
                [["LocationKey", "lat_r", "lon_r"]], on=["lat_r", "lon_r"])
    d["TimeKey"] = d["profile_time"].dt.strftime("%Y%m%d").astype(int)
    edges = [0] + [l[3] for l in LAYERS]
    d["DepthLayerKey"] = pd.cut(d["pressure_dbar"].clip(lower=0), bins=edges,
                                labels=[l[0] for l in LAYERS], include_lowest=True,
                                right=False).astype("Int64")
    d = d.dropna(subset=["DepthLayerKey"])
    fact = pd.DataFrame({
        "ReadingKey": np.arange(1, len(d) + 1, dtype="int64"),
        "FloatKey": d["FloatKey"].values, "TimeKey": d["TimeKey"].values,
        "LocationKey": d["LocationKey"].values,
        "DepthLayerKey": d["DepthLayerKey"].astype(int).values,
        "CycleNumber": d["cycle_number"].values, "ProfileTime": d["profile_time"].values,
        "PressureDbar": d["pressure_dbar"].values,
        "TemperatureC": d["temperature_c"].values, "SalinityPsu": d["salinity_psu"].values})
    return {"DimFloat": dim_float, "DimTime": dim_time, "DimLocation": dim_loc,
            "DimDepthLayer": dim_layer, "FactOceanReadings": fact}


# ----------------------------------------------------------------- errors
# Why: one failing step must stop the run with a message that says WHICH step broke and
# the likely cause (missing ODBC driver, login failed, database missing, server down),
# instead of a raw pyodbc traceback. Nothing is swallowed: every failure is logged and re-raised.
class StepError(RuntimeError):
    """A pipeline step failed. .step is the step name, .cause is the human explanation."""

    def __init__(self, step_name, cause):
        self.step = step_name
        self.cause = cause
        super().__init__(f"[{step_name}] {cause}")


def _hint(e):
    """Translate the usual SQL Server / driver errors into an actionable message."""
    msg = str(e)
    low = msg.lower()
    if "pyodbc" in low and ("modulenotfound" in low or "no module" in low):
        return f"pyodbc is not installed: pip install pyodbc. Original error: {msg}"
    if ("data source name not found" in low or "can't open lib" in low
            or ("driver" in low and "not found" in low) or "im002" in low):
        return ("ODBC driver missing: install 'ODBC Driver 18 for SQL Server' (or 17) "
                f"and/or set ARGO_ODBC_DRIVER. Original error: {msg}")
    if "login failed" in low or "18456" in msg:
        return f"login failed: check the SQL user/password in ARGO_DB_URL. Original error: {msg}"
    if "cannot open database" in low or "4060" in msg:
        return (f"database '{DB_NAME}' is missing or not accessible: let this script create it "
                f"(run without --sqlite) or create it in SSMS. Original error: {msg}")
    if ("could not connect" in low or "connection refused" in low or "timed out" in low
            or "timeout" in low or "08001" in msg or "operationalerror" in low and "server" in low):
        return (f"cannot reach SQL Server at '{SERVER}': is the service running, TCP/IP enabled "
                f"and the port open? Original error: {msg}")
    if "no such table" in low:
        return f"a warehouse table is missing: run the load step first. Original error: {msg}"
    return msg


@contextmanager
def step(name):
    """Log the start/end of a step; on failure log the step name and raise a clear StepError."""
    logging.info("STEP start: %s", name)
    try:
        yield
    except StepError:
        raise
    except Exception as e:  # anything else: wrap with the step name, never swallow
        cause = _hint(e)
        logging.error("STEP failed: %s -> %s", name, cause)
        raise StepError(name, cause) from e
    logging.info("STEP done: %s", name)


# ----------------------------------------------------------------- load
def get_engine(use_sqlite=False):
    """Build the SQLAlchemy engine (SQL Server, or a local SQLite file for testing)."""
    if use_sqlite:
        logging.info("engine: SQLite file ocean_test.db")
        return create_engine("sqlite:///ocean_test.db")
    url = os.environ.get("ARGO_DB_URL")
    if not url:
        odbc = (f"DRIVER={{{DRIVER}}};SERVER={SERVER};DATABASE={DB_NAME};"
                "Trusted_Connection=yes;TrustServerCertificate=yes;")
        url = "mssql+pyodbc:///?odbc_connect=" + urllib.parse.quote_plus(odbc)
    logging.info("engine: %s", f"SQL Server {SERVER} / database {DB_NAME}"
                 if url.startswith("mssql") else url.split("://", 1)[0])
    try:
        # fast_executemany sends rows in big batches -> orders of magnitude faster than row loops
        # (only valid for SQL Server; SQLite and other databases reject the option)
        return create_engine(url, fast_executemany=True) if url.startswith("mssql") else create_engine(url)
    except Exception as e:  # bad URL, missing pyodbc / dialect plugin
        raise StepError("create the database engine", _hint(e)) from e


def ensure_database():
    """Create OceanDB if missing (connects to master with autocommit).

    Uses ARGO_DB_URL when set (Docker / SQL login), else Windows trusted connection."""
    url = os.environ.get("ARGO_DB_URL")
    if url and not url.startswith("mssql"):
        return  # SQLite etc.: the database file is created on connect
    if url:
        from sqlalchemy.engine import make_url
        master_url = make_url(url).set(database="master")
        eng = create_engine(master_url, isolation_level="AUTOCOMMIT")
    else:
        odbc = (f"DRIVER={{{DRIVER}}};SERVER={SERVER};DATABASE=master;"
                "Trusted_Connection=yes;TrustServerCertificate=yes;")
        eng = create_engine("mssql+pyodbc:///?odbc_connect=" + urllib.parse.quote_plus(odbc),
                            isolation_level="AUTOCOMMIT")
    with eng.connect() as c:
        c.execute(text(f"IF DB_ID('{DB_NAME}') IS NULL CREATE DATABASE {DB_NAME}"))


TABLES = ["DimFloat", "DimTime", "DimLocation", "DimDepthLayer", "FactOceanReadings"]


def confirm_overwrite(engine, overwrite=False):
    """The load DROPS and recreates the 5 tables. On SQL Server require an explicit confirmation.

    SQLite (test file) needs none. Otherwise pass overwrite=True (--overwrite flag or
    ARGO_OVERWRITE=1 for Docker/Airflow), or type the database name when asked."""
    if engine.dialect.name == "sqlite":
        return
    db = engine.url.database or DB_NAME
    host = engine.url.host or SERVER
    print("\n" + "!" * 70)
    print(f"WARNING: this will DROP and RECREATE these tables in database '{db}' on '{host}':")
    print("  " + ", ".join(TABLES))
    print("All existing data in them will be deleted and reloaded.")
    print("!" * 70)
    if overwrite:
        print("--overwrite given: continuing.")
        return
    if not sys.stdin.isatty():
        raise SystemExit("Refusing to overwrite without confirmation. Re-run with --overwrite "
                         "(or set ARGO_OVERWRITE=1) if you are sure.")
    if input(f"Type the database name ({db}) to continue: ").strip() != db:
        raise SystemExit("Cancelled. Nothing was changed.")


def load(engine, star: dict, overwrite=False):
    """Full refresh: drop + create tables, load dims first, then the fact (FK order)."""
    confirm_overwrite(engine, overwrite)
    with step("drop and recreate the 5 warehouse tables"):
        md.drop_all(engine)
        md.create_all(engine)
    for name in TABLES:
        # chunksize keeps memory bounded; to_sql uses executemany (bulk), not a Python loop.
        # Wrapped per table, so the log names the table that failed (e.g. a bad key or a lock).
        with step(f"load {name}"):
            star[name].to_sql(name, engine, if_exists="append", index=False, chunksize=50_000)
        logging.info("loaded %-18s %9d rows", name, len(star[name]))


# --------------------------------------------------------------- verify
CHECKS = {
    "Row counts": """SELECT 'Fact' AS tbl, COUNT(*) AS n FROM FactOceanReadings""",
    "Avg temp & salinity by depth layer and year (Fact JOIN DimDepthLayer JOIN DimTime)": """
        SELECT l.LayerName, t.Year, ROUND(AVG(f.TemperatureC), 2) AS AvgTempC,
               ROUND(AVG(f.SalinityPsu), 2) AS AvgSalinity, COUNT(*) AS Readings
        FROM FactOceanReadings f
        JOIN DimDepthLayer l ON l.DepthLayerKey = f.DepthLayerKey
        JOIN DimTime t ON t.TimeKey = f.TimeKey
        GROUP BY l.LayerName, l.DepthLayerKey, t.Year
        ORDER BY t.Year, l.DepthLayerKey""",
    "Orphan check (must be 0)": """
        SELECT COUNT(*) AS orphans FROM FactOceanReadings f
        LEFT JOIN DimFloat d ON d.FloatKey = f.FloatKey
        LEFT JOIN DimLocation x ON x.LocationKey = f.LocationKey
        WHERE d.FloatKey IS NULL OR x.LocationKey IS NULL""",
}


def verify(engine):
    with step("run the verification queries"):
        with engine.connect() as c:
            for title, sql in CHECKS.items():
                logging.info("verification query: %s", title)
                print(f"\n== {title}")
                print(pd.read_sql(text(sql), c).to_string(index=False))


def main(use_sqlite=False, overwrite=False):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    overwrite = overwrite or os.environ.get("ARGO_OVERWRITE") == "1"
    target = "SQLite (ocean_test.db)" if use_sqlite else f"SQL Server {SERVER} / {DB_NAME}"
    logging.info("ARGO phase 2 start: star schema + bulk load into %s", target)
    try:
        if not use_sqlite:
            with step(f"create database {DB_NAME} if missing"):
                ensure_database()
        with step("create the database engine"):
            engine = get_engine(use_sqlite)
        with step("connect to the database"):
            with engine.connect():
                pass
        confirm_overwrite(engine, overwrite)  # ask first, before the slow extract step
        with step("extract + clean (phase 1)"):
            flat = p1.load_all()
        with step("build the star schema (pandas)"):
            star = build_star(flat)
        load(engine, star, overwrite=True)  # already confirmed above
        verify(engine)
    except StepError as e:
        logging.error("ARGO phase 2 FAILED at step '%s': %s", e.step, e.cause)
        raise
    logging.info("ARGO phase 2 done: " + ", ".join(f"{k}={len(v):,}" for k, v in star.items()))
    return star


if __name__ == "__main__":
    main(use_sqlite="--sqlite" in sys.argv, overwrite="--overwrite" in sys.argv)
