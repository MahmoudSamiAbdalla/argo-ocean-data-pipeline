# ===== ARGO Phase 1: Extract + Clean (single file) =====
# طريقة التشغيل (ويندوز):
# 1) غيّر اسم الملف من argo_phase1.txt الى argo_phase1.py
# 2) ثبّت Python 3.10+ (علّم Add to PATH)، وافتح CMD في نفس الفولدر
# 3) pip install pandas xarray netCDF4 requests numpy
# 4) python argo_phase1.py
# النتيجة: فولدر data جنب الملف فيه الملف الخام وreadings_clean.csv
# لو ظهر خطأ SSL: ماتقفلش التحقق من الشهادة. الأفضل تحط ملفات *_prof.nc في data/floats (من غير نت)،
#   او تصلّح الثقة في الشهادة (حدّث Windows/certifi، او اضبط REQUESTS_CA_BUNDLE على شهادة الشركة/البروكسي).
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import requests
import xarray as xr

# ---- config (one place for settings) ----
ROOT = Path(__file__).resolve().parent
RAW_DIR = ROOT / "data" / "raw"
PROCESSED_DIR = ROOT / "data" / "processed"
GDAC_BASE = "https://data-argo.ifremer.fr/dac"
FLOATS = [("coriolis", "6902746")]  # add more (dac, wmo) pairs to scale up
# If you already have Argo files, put them in data/floats/ (any *_prof.nc) and they are
# used INSTEAD of downloading. Why: re-runs are offline, fast and reproducible.
LOCAL_DIR = ROOT / "data" / "floats"
GOOD_QC = {"1", "2"}  # Argo QC: 1 good, 2 probably good
REQUEST_TIMEOUT = 120


# ---- extract: download + cache (re-runs do not hit the server) ----
def download_float(dac, wmo, force=False):
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    dest = RAW_DIR / f"{wmo}_prof.nc"
    if dest.exists() and dest.stat().st_size > 0 and not force:
        logging.info("cache hit: %s", dest.name)
        return dest
    url = f"{GDAC_BASE}/{dac}/{wmo}/{wmo}_prof.nc"
    logging.info("downloading %s", url)
    with requests.get(url, stream=True, timeout=REQUEST_TIMEOUT) as r:  # TLS verification stays ON
        r.raise_for_status()
        tmp = dest.with_suffix(".part")
        with open(tmp, "wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    tmp.replace(dest)  # atomic rename: no half-written files
    return dest


# ---- transform: flatten NetCDF (profile x level) into one row per measurement ----
def _decode(a):
    arr = np.asarray(a)
    return np.array([x.decode().strip() if isinstance(x, bytes) else str(x).strip()
                     for x in arr.ravel()]).reshape(arr.shape)


def _pick(ds, name):
    """Prefer calibrated *_ADJUSTED values when present, else raw."""
    adj = f"{name}_ADJUSTED"
    if adj in ds and np.isfinite(ds[adj].values).any():
        return ds[adj].values, _decode(ds[f"{adj}_QC"].values)
    return ds[name].values, _decode(ds[f"{name}_QC"].values)


def profiles_to_frame(path):
    ds = xr.open_dataset(path, decode_times=True, mask_and_scale=True)
    try:
        n_prof, n_lev = ds.sizes["N_PROF"], ds.sizes["N_LEVELS"]
        pres, pres_qc = _pick(ds, "PRES")
        temp, temp_qc = _pick(ds, "TEMP")
        if "PSAL" in ds:
            psal, psal_qc = _pick(ds, "PSAL")
        else:
            psal, psal_qc = np.full((n_prof, n_lev), np.nan), np.full((n_prof, n_lev), "")
        float_id = _decode(ds["PLATFORM_NUMBER"].values).ravel()
        cycle = ds["CYCLE_NUMBER"].values
        t = pd.to_datetime(ds["JULD"].values)
        idx = np.repeat(np.arange(n_prof), n_lev)  # vectorised, no row loops
        df = pd.DataFrame({
            "float_id": float_id[idx], "cycle_number": cycle[idx], "profile_time": t[idx],
            "latitude": ds["LATITUDE"].values[idx], "longitude": ds["LONGITUDE"].values[idx],
            "pressure_dbar": pres.ravel(), "temperature_c": temp.ravel(),
            "salinity_psu": psal.ravel(),
            "pres_qc": pres_qc.ravel(), "temp_qc": temp_qc.ravel(), "psal_qc": psal_qc.ravel(),
        })
    finally:
        ds.close()
    df = df.dropna(subset=["pressure_dbar", "latitude", "longitude", "profile_time"])
    df = df[df["pres_qc"].isin(GOOD_QC)]
    df.loc[~df["temp_qc"].isin(GOOD_QC), "temperature_c"] = np.nan
    df.loc[~df["psal_qc"].isin(GOOD_QC), "salinity_psu"] = np.nan
    df = df.dropna(subset=["temperature_c", "salinity_psu"], how="all")
    df["cycle_number"] = df["cycle_number"].astype("int32")
    df["year"] = df["profile_time"].dt.year.astype("int16")
    return df.drop(columns=["pres_qc", "temp_qc", "psal_qc"]).reset_index(drop=True)


def input_files():
    """Local *_prof.nc files if present, else the downloaded floats from FLOATS."""
    local = sorted(LOCAL_DIR.glob("*_prof.nc")) if LOCAL_DIR.exists() else []
    if local:
        logging.info("using %d local files from %s", len(local), LOCAL_DIR)
        return local
    return [download_float(dac, wmo) for dac, wmo in FLOATS]


def load_all():
    """Extract + clean every input file into one flat DataFrame."""
    frames = []
    for path in input_files():
        try:
            df = profiles_to_frame(path)
        except Exception as e:  # one bad file must not kill the whole run
            logging.warning("skipped %s: %s", Path(path).name, e)
            continue
        logging.info("%s: %d clean rows", Path(path).name, len(df))
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # Each step logs its own name, and a failure is logged with the step that broke
    # (then re-raised, so Airflow marks the task failed instead of hiding the error).
    step = "extract + clean (read *_prof.nc, decode, QC filter)"
    logging.info("STEP start: %s", step)
    try:
        out = load_all()
        if out.empty:
            raise RuntimeError("no clean rows: every input file was skipped or filtered out")
        logging.info("STEP done: %s -> %d clean rows from %d floats", step,
                     len(out), out["float_id"].nunique())
        step = "write data/processed/readings_clean.csv"
        logging.info("STEP start: %s", step)
        PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
        target = PROCESSED_DIR / "readings_clean.csv"
        out.to_csv(target, index=False)
        logging.info("STEP done: %s -> %d rows", step, len(out))
    except Exception as e:
        logging.error("STEP failed: %s -> %s", step, e)
        raise
    logging.info("total rows: %d | floats: %d | years: %s", len(out),
                 out["float_id"].nunique(), sorted(out["year"].unique().tolist()))
    print(out.head(10).to_string())
    return out


if __name__ == "__main__":
    main()
