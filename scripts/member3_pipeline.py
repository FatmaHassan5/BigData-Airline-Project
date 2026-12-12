"""Member 3 - Data Cleaning & Preprocessing pipeline (PySpark).

Project: Airline Flight Delays and Operational Performance (BTS 2025 data).

One code path serves both execution modes:
  * sample : ~N rows per month (default 10,000), full pipeline incl. Parquet + validation
  * full   : every record of the four original datasets

Nothing here collects the full dataset into Python. Only small aggregate
results (counts, quantiles, distributions) are brought to the driver.
"""
from __future__ import annotations

import csv
import functools
import json
import logging
import os
import platform
import re
import sys
import time
import urllib.request
import zipfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

EXPECTED_MONTHS = ["2025_01", "2025_04", "2025_07", "2025_11"]
PROJECT_DIRS = [
    "data/raw_zip", "data/raw_csv", "data/processed", "notebooks",
    "scripts", "reports", "reports/stats", "logs",
]
CORRUPT = "_corrupt_record"
META_COLS = ["source_month", "source_file"]
WINUTILS_BASE = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/"

# --------------------------------------------------------------------------
# Column roles: resolved dynamically from the real CSV headers (priority order)
# --------------------------------------------------------------------------
ROLE_ALIASES = {
    "flight_date": ["flightdate", "fldate"],
    "year": ["year"],
    "month": ["month"],
    "day_of_month": ["dayofmonth", "dayofmnth"],
    "day_of_week": ["dayofweek"],
    "carrier": ["reportingairline", "opuniquecarrier", "uniquecarrier", "carrier",
                "iatacodereportingairline", "operatingairline"],
    "flight_number": ["flightnumberreportingairline", "opcarrierflnum", "flnum",
                      "flightnumberoperatingairline", "flightnum"],
    "tail_number": ["tailnumber", "tailnum"],
    "origin": ["origin"],
    "dest": ["dest"],
    "crs_dep_time": ["crsdeptime"],
    "dep_time": ["deptime"],
    "dep_delay": ["depdelay"],
    "dep_delay_minutes": ["depdelayminutes"],
    "dep_del15": ["depdel15"],
    "taxi_out": ["taxiout"],
    "wheels_off": ["wheelsoff"],
    "wheels_on": ["wheelson"],
    "taxi_in": ["taxiin"],
    "crs_arr_time": ["crsarrtime"],
    "arr_time": ["arrtime"],
    "arr_delay": ["arrdelay"],
    "arr_delay_minutes": ["arrdelayminutes"],
    "arr_del15": ["arrdel15"],
    "cancelled": ["cancelled", "canceled"],
    "cancellation_code": ["cancellationcode"],
    "diverted": ["diverted"],
    "crs_elapsed": ["crselapsedtime"],
    "actual_elapsed": ["actualelapsedtime"],
    "air_time": ["airtime"],
    "flights": ["flights"],
    "distance": ["distance"],
    "carrier_delay": ["carrierdelay"],
    "weather_delay": ["weatherdelay"],
    "nas_delay": ["nasdelay"],
    "security_delay": ["securitydelay"],
    "late_aircraft_delay": ["lateaircraftdelay"],
}
REQUIRED_ROLES = ["flight_date", "carrier", "flight_number", "origin", "dest", "cancelled", "diverted"]
INT_ROLES = {"year", "month", "day_of_month", "day_of_week", "crs_dep_time", "dep_time", "wheels_off",
             "wheels_on", "crs_arr_time", "arr_time", "dep_del15", "arr_del15", "cancelled",
             "diverted", "flights"}
DOUBLE_ROLES = {"dep_delay", "dep_delay_minutes", "taxi_out", "taxi_in", "arr_delay",
                "arr_delay_minutes", "crs_elapsed", "actual_elapsed", "air_time", "distance",
                "carrier_delay", "weather_delay", "nas_delay", "security_delay", "late_aircraft_delay"}
DATE_ROLES = {"flight_date"}
EXTRA_INT_NORM = {"quarter", "dotidreportingairline", "dotidoperatingairline", "originairportid",
                  "originairportseqid", "origincitymarketid", "originstatefips", "originwac",
                  "destairportid", "destairportseqid", "destcitymarketid", "deststatefips", "destwac",
                  "distancegroup", "departuredelaygroups", "arrivaldelaygroups", "divairportlandings",
                  "divreacheddest", "firstdeptime"}
EXTRA_DOUBLE_NORM = {"totaladdgtime", "longestaddgtime", "divactualelapsedtime", "divarrdelay",
                      "divdistance"}
TIME_ROLES = ["crs_dep_time", "dep_time", "crs_arr_time", "arr_time", "wheels_off", "wheels_on"]
DURATION_ROLES = ["taxi_out", "taxi_in", "air_time", "actual_elapsed", "crs_elapsed"]
CAUSE_ROLES = ["carrier_delay", "weather_delay", "nas_delay", "security_delay", "late_aircraft_delay"]


def norm_key(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


def resolve_roles(columns):
    """Map each role to the first matching actual column (priority order)."""
    by_norm = {}
    for c in columns:
        by_norm.setdefault(norm_key(c), c)
    roles = {}
    for role, aliases in ROLE_ALIASES.items():
        for a in aliases:
            if a in by_norm:
                roles[role] = by_norm[a]
                break
    return roles


class RoleCols:
    def __init__(self, roles):
        self.roles = roles

    def __call__(self, role):
        return F.col(self.roles[role])

    def has(self, *rs):
        return all(self.roles.get(x) for x in rs)

    def available(self, rs):
        return [x for x in rs if self.roles.get(x)]


def _nf(e):
    return F.coalesce(e, F.lit(False))


def _bad_clock(c):
    return c.isNotNull() & ((c < 0) | (c > 2400) | ((c % 100) > 59))


def _or_all(exprs):
    return functools.reduce(lambda a, b: a | b, exprs)


def _rule(name, desc, needs, fn):
    return {"name": name, "desc": desc, "needs": needs, "fn": fn}


def _impossible_clock(r):
    cols = r.available(TIME_ROLES)
    return _or_all([_bad_clock(r(x)) for x in cols]) if cols else None


def _negative_values(r):
    parts = [r(x) < 0 for x in r.available(DURATION_ROLES)]
    if r.has("distance"):
        parts.append(r("distance") < 0)
    return _or_all(parts) if parts else None


HARD_RULES = [
    _rule("missing_or_unparseable_flight_date", "Flight date is null or could not be parsed", ["flight_date"],
          lambda r: r("flight_date").isNull()),
    _rule("missing_origin_or_destination", "Origin or destination airport is missing", ["origin", "dest"],
          lambda r: r("origin").isNull() | r("dest").isNull()),
    _rule("missing_carrier", "Reporting carrier is missing", ["carrier"], lambda r: r("carrier").isNull()),
    _rule("missing_flight_number", "Flight number is missing", ["flight_number"],
          lambda r: r("flight_number").isNull()),
    _rule("invalid_cancelled_flag", "Cancelled flag is null or not 0/1", ["cancelled"],
          lambda r: r("cancelled").isNull() | ~r("cancelled").isin(0, 1)),
    _rule("invalid_diverted_flag", "Diverted flag is null or not 0/1", ["diverted"],
          lambda r: r("diverted").isNull() | ~r("diverted").isin(0, 1)),
    _rule("impossible_clock_time", "A HHMM clock field is outside 0000-2400 or has minutes > 59", [],
          _impossible_clock),
    _rule("negative_duration_or_distance",
          "Taxi/air/elapsed time or distance is negative (physically impossible; negative DELAYS are valid)",
          [], _negative_values),
]


def _comp_mismatch(r):
    parts = []
    d = r("flight_date")
    if r.has("year"):
        parts.append(F.year(d) != r("year"))
    if r.has("month"):
        parts.append(F.month(d) != r("month"))
    if r.has("day_of_month"):
        parts.append(F.dayofmonth(d) != r("day_of_month"))
    return _or_all(parts) if parts else None


def _canc(r):
    return _nf(r("cancelled") == 1)


def _div(r):
    return _nf(r("diverted") == 1)


def _canc_with_data(r):
    cols = r.available(["dep_time", "arr_time", "arr_delay", "air_time"])
    return (_canc(r) & _or_all([r(x).isNotNull() for x in cols])) if cols else None


def _completed_missing_arr(r):
    cols = r.available(["arr_time", "arr_delay"])
    return (~_canc(r) & ~_div(r) & _or_all([r(x).isNull() for x in cols])) if cols else None


def _completed_missing_dep(r):
    cols = r.available(["dep_time", "dep_delay"])
    return (~_canc(r) & _or_all([r(x).isNull() for x in cols])) if cols else None


def _missing_sched(r):
    cols = r.available(["crs_dep_time", "crs_arr_time"])
    return _or_all([r(x).isNull() for x in cols]) if cols else None


def _cause_mismatch(r):
    total = sum((F.coalesce(r(x), F.lit(0.0)) for x in CAUSE_ROLES), F.lit(0.0))
    anyc = _or_all([r(x).isNotNull() for x in CAUSE_ROLES])
    return anyc & (r("arr_delay") >= 15) & (F.abs(total - r("arr_delay")) > 1)


SUSPICIOUS_RULES = [
    _rule("cancelled_and_diverted_both", "Record is flagged both cancelled and diverted", ["cancelled", "diverted"],
          lambda r: (r("cancelled") == 1) & (r("diverted") == 1)),
    _rule("origin_equals_destination", "Origin equals destination", ["origin", "dest"],
          lambda r: r("origin") == r("dest")),
    _rule("flight_date_outside_source_month", "Flight date falls outside the month of its source file",
          ["flight_date"], lambda r: F.date_format(r("flight_date"), "yyyy-MM") != F.col("source_month")),
    _rule("flight_date_components_mismatch", "Year/Month/DayofMonth columns disagree with the flight date",
          ["flight_date"], _comp_mismatch),
    _rule("dep_delay_minutes_inconsistent", "DepDelayMinutes != max(DepDelay, 0)",
          ["dep_delay", "dep_delay_minutes"],
          lambda r: F.abs(r("dep_delay_minutes") - F.greatest(r("dep_delay"), F.lit(0.0))) > 0.5),
    _rule("dep_del15_inconsistent", "DepDel15 flag disagrees with DepDelay >= 15", ["dep_delay", "dep_del15"],
          lambda r: r("dep_del15") != (r("dep_delay") >= 15).cast("int")),
    _rule("arr_delay_minutes_inconsistent", "ArrDelayMinutes != max(ArrDelay, 0)",
          ["arr_delay", "arr_delay_minutes"],
          lambda r: F.abs(r("arr_delay_minutes") - F.greatest(r("arr_delay"), F.lit(0.0))) > 0.5),
    _rule("arr_del15_inconsistent", "ArrDel15 flag disagrees with ArrDelay >= 15", ["arr_delay", "arr_del15"],
          lambda r: r("arr_del15") != (r("arr_delay") >= 15).cast("int")),
    _rule("cancelled_with_operational_data", "Cancelled flight carries departure/arrival/air-time values",
          ["cancelled"], _canc_with_data),
    _rule("completed_missing_arrival_data", "Completed flight lacks arrival time or arrival delay",
          ["cancelled", "diverted"], _completed_missing_arr),
    _rule("completed_missing_departure_data", "Non-cancelled flight lacks departure time or departure delay",
          ["cancelled"], _completed_missing_dep),
    _rule("cancelled_missing_cancellation_code", "Cancelled flight without a cancellation code",
          ["cancelled", "cancellation_code"], lambda r: _canc(r) & r("cancellation_code").isNull()),
    _rule("cancellation_code_on_non_cancelled", "Cancellation code present on a non-cancelled flight",
          ["cancelled", "cancellation_code"], lambda r: ~_canc(r) & r("cancellation_code").isNotNull()),
    _rule("actual_elapsed_less_than_air_time", "ActualElapsedTime is smaller than AirTime",
          ["actual_elapsed", "air_time"], lambda r: r("actual_elapsed") < r("air_time")),
    _rule("zero_distance", "Distance equals zero", ["distance"], lambda r: r("distance") == 0),
    _rule("cause_delay_sum_mismatch", "Sum of delay-cause minutes differs from ArrDelay by more than 1",
          ["arr_delay"] + CAUSE_ROLES, _cause_mismatch),
    _rule("missing_scheduled_time", "Scheduled departure or arrival time is missing", [], _missing_sched),
]

APPLICABILITY = [
    ("departure_fields", "not cancelled",
     ["dep_time", "dep_delay", "dep_delay_minutes", "dep_del15", "taxi_out", "wheels_off"],
     lambda r: ~_canc(r)),
    ("arrival_fields", "not cancelled and not diverted",
     ["arr_time", "arr_delay", "arr_delay_minutes", "arr_del15", "taxi_in", "wheels_on",
      "actual_elapsed", "air_time"],
     lambda r: ~_canc(r) & ~_div(r)),
    ("delay_cause_fields", "completed flight with ArrDelay >= 15", CAUSE_ROLES,
     lambda r: (~_canc(r) & ~_div(r) & _nf(r("arr_delay") >= 15)) if r.has("arr_delay") else None),
    ("cancellation_code", "cancelled", ["cancellation_code"], lambda r: _canc(r)),
    ("core_required_fields", "always",
     ["flight_date", "carrier", "flight_number", "origin", "dest", "cancelled", "diverted",
      "crs_dep_time", "crs_arr_time", "crs_elapsed", "distance"],
     lambda r: F.lit(True)),
]

ARR_CATEGORY_DOC = ("Cancelled | Diverted | Unknown (no arrival delay) | Early (<0) | On Time (0-14) | "
                    "Minor Delay (15-59) | Moderate Delay (60-179) | Severe Delay (>=180)")


# --------------------------------------------------------------------------
# Infrastructure helpers
# --------------------------------------------------------------------------
def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ensure_project_dirs(root: Path):
    for d in PROJECT_DIRS:
        (Path(root) / d).mkdir(parents=True, exist_ok=True)


def get_logger(root: Path, mode: str):
    logger = logging.getLogger("member3")
    logger.setLevel(logging.INFO)
    for h in list(logger.handlers):
        logger.removeHandler(h)
        h.close()
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    log_file = Path(root) / "logs" / f"member3_{mode}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    logger.propagate = False
    logger.log_file = str(log_file)
    return logger


class CleaningLog:
    """Records every cleaning decision with row counts."""

    def __init__(self, logger):
        self.entries = []
        self.logger = logger

    def add(self, step, decision, rows_before=None, rows_after=None, details=None):
        e = {"step": step, "decision": decision, "rows_before": rows_before, "rows_after": rows_after,
             "rows_affected": (rows_before - rows_after) if (rows_before is not None and rows_after is not None) else None,
             "details": details, "timestamp": now_iso()}
        self.entries.append(e)
        self.logger.info("[%s] %s | before=%s after=%s", step, decision, rows_before, rows_after)


def _activate_hadoop(home: Path):
    os.environ["HADOOP_HOME"] = str(home)
    os.environ["hadoop.home.dir"] = str(home)
    bin_dir = str(home / "bin")
    if bin_dir.lower() not in os.environ.get("PATH", "").lower():
        os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")


def ensure_windows_hadoop(root: Path, logger):
    """Spark needs winutils.exe/hadoop.dll on Windows to write local Parquet files.

    Only acts when the files are really missing. Existing HADOOP_HOME is respected.
    """
    if os.name != "nt":
        return {"needed": False}
    candidates = []
    if os.environ.get("HADOOP_HOME"):
        candidates.append(Path(os.environ["HADOOP_HOME"]))
    candidates.append(Path(root) / "tools" / "hadoop")
    for c in candidates:
        if (c / "bin" / "winutils.exe").exists():
            _activate_hadoop(c)
            logger.info("Using existing winutils at %s", c)
            return {"needed": True, "hadoop_home": str(c), "downloaded": False}
    target = Path(root) / "tools" / "hadoop"
    (target / "bin").mkdir(parents=True, exist_ok=True)
    logger.info("winutils.exe not found. Downloading Hadoop 3.3.5 Windows binaries into %s", target)
    try:
        for fname in ("winutils.exe", "hadoop.dll"):
            urllib.request.urlretrieve(WINUTILS_BASE + fname, str(target / "bin" / fname))
    except Exception as exc:
        raise RuntimeError(
            "Spark on Windows needs winutils.exe and hadoop.dll to write Parquet, and the automatic download "
            f"failed ({exc}). Download both files from {WINUTILS_BASE} into "
            f"{target / 'bin'} (or set HADOOP_HOME) and run again."
        ) from exc
    _activate_hadoop(target)
    return {"needed": True, "hadoop_home": str(target), "downloaded": True}


def prepare_environment(root, logger=None):
    root = Path(root)
    logger = logger or logging.getLogger("member3")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    hadoop = ensure_windows_hadoop(root, logger)
    return {"python": sys.version.split()[0], "platform": platform.platform(), "hadoop": hadoop,
            "pyspark_python": os.environ.get("PYSPARK_PYTHON")}


def create_spark(driver_memory="6g", shuffle_partitions=48, app_name="Member3_Cleaning"):
    spark = (SparkSession.builder.master("local[*]").appName(app_name)
             .config("spark.driver.memory", driver_memory)
             .config("spark.driver.maxResultSize", "2g")
             .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.csv.parser.columnPruning.enabled", "false")
             .config("spark.sql.codegen.wholeStage", "false")
             .config("spark.sql.codegen.fallback", "true")
             .config("spark.sql.parquet.compression.codec", "snappy")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


# --------------------------------------------------------------------------
# Step 1: validate + extract ZIP files
# --------------------------------------------------------------------------
def validate_and_extract_zips(root, logger=None, force=False, months=None):
    root = Path(root)
    logger = logger or logging.getLogger("member3")
    months = months or EXPECTED_MONTHS
    zip_dir, csv_root = root / "data" / "raw_zip", root / "data" / "raw_csv"
    missing = [f"flights_{m}.zip" for m in months if not (zip_dir / f"flights_{m}.zip").exists()]
    if missing:
        raise FileNotFoundError(
            f"Missing ZIP file(s) in {zip_dir}: {', '.join(missing)}. "
            "Place exactly flights_2025_01.zip, flights_2025_04.zip, flights_2025_07.zip and "
            "flights_2025_11.zip in data/raw_zip/ and run again.")
    info = {}
    for m in months:
        zp = zip_dir / f"flights_{m}.zip"
        if not zipfile.is_zipfile(zp):
            raise ValueError(f"{zp.name} is not a valid ZIP archive.")
        with zipfile.ZipFile(zp) as zf:
            bad = zf.testzip()
            if bad is not None:
                raise ValueError(f"{zp.name} is corrupt (first bad member: {bad}).")
            members = [i for i in zf.infolist() if i.filename.lower().endswith(".csv") and not i.is_dir()]
            if not members:
                raise ValueError(f"{zp.name} contains no CSV file.")
            out_dir = csv_root / m
            out_dir.mkdir(parents=True, exist_ok=True)
            files = []
            for mem in members:
                target = out_dir / Path(mem.filename).name
                if force or not target.exists() or target.stat().st_size != mem.file_size:
                    with zf.open(mem) as src, open(target, "wb") as dst:
                        while True:
                            chunk = src.read(1024 * 1024)
                            if not chunk:
                                break
                            dst.write(chunk)
                    logger.info("Extracted %s -> %s", mem.filename, target)
                else:
                    logger.info("Already extracted (size matches): %s", target)
                files.append(str(target))
        info[m] = {"zip": zp.name, "zip_bytes": zp.stat().st_size, "csv_files": files,
                   "csv_bytes": sum(Path(f).stat().st_size for f in files)}
    return info


# --------------------------------------------------------------------------
# Step 2/3: read, inspect, standardize schemas
# --------------------------------------------------------------------------
def _read_header(path):
    with open(path, "r", encoding="utf-8-sig", newline="") as fh:
        return next(csv.reader(fh))


def _sanitize_headers(raw):
    out, seen = [], {}
    for i, h in enumerate(raw):
        name = re.sub(r"[ ,;{}()\n\t=`.]+", "_", h.strip().strip('"').strip("'")).strip("_")
        if not name:
            name = f"_empty_col_{i}"
        if name in seen:
            seen[name] += 1
            name = f"{name}_dup{seen[name]}"
        else:
            seen[name] = 0
        out.append(name)
    return out


def _read_unit(spark, path, label):
    names = _sanitize_headers(_read_header(path))
    schema = T.StructType([T.StructField(n, T.StringType(), True) for n in names] +
                          [T.StructField(CORRUPT, T.StringType(), True)])
    df = (spark.read.schema(schema).option("header", "true").option("mode", "PERMISSIVE")
          .option("columnNameOfCorruptRecord", CORRUPT).option("quote", '"').option("escape", '"')
          .option("multiLine", "false").option("encoding", "UTF-8").csv(Path(path).as_posix()))
    df = df.withColumn("source_month", F.lit(label)).withColumn("source_file", F.lit(Path(path).name))
    return {"label": label, "file": Path(path).name, "names": names, "df": df}


def harmonize_units(units):
    """Rename role-equivalent / case-variant columns to one canonical name and pad missing columns."""
    canonical = {}   # key -> canonical name
    used = set()
    order = []
    plans = []
    for u in units:
        roles = resolve_roles(u["names"])
        role_cols = {c: r for r, c in roles.items()}
        mapping = {}
        for c in u["names"]:
            key = f"role::{role_cols[c]}" if c in role_cols else f"norm::{norm_key(c)}"
            if key not in canonical:
                name, k = c, 2
                while name in used:
                    name, k = f"{c}_{k}", k + 1
                canonical[key] = name
                used.add(name)
                order.append(key)
            mapping[c] = canonical[key]
        plans.append(mapping)
    canon_order = [canonical[k] for k in order]
    schema_report = {"columns_per_month": {}, "renamed_columns": [], "padded_missing_columns": {}}
    out = []
    for u, mapping in zip(units, plans):
        df = u["df"]
        present = set(mapping.values())
        sel = []
        for name in canon_order:
            src = next((c for c, cn in mapping.items() if cn == name), None)
            sel.append(F.col(src).alias(name) if src else F.lit(None).cast("string").alias(name))
        sel += [F.col(CORRUPT), F.col("source_month"), F.col("source_file")]
        out.append({**u, "df": df.select(*sel)})
        schema_report["columns_per_month"].setdefault(u["label"], sorted(set(u["names"])))
        for c, cn in mapping.items():
            if c != cn:
                schema_report["renamed_columns"].append({"month": u["label"], "file": u["file"],
                                                         "original": c, "canonical": cn})
        miss = [n for n in canon_order if n not in present]
        if miss:
            schema_report["padded_missing_columns"][f"{u['label']}/{u['file']}"] = miss
    return out, canon_order, schema_report


# --------------------------------------------------------------------------
# Typing helpers
# --------------------------------------------------------------------------
def _clean_str(c):
    col = F.col(c)
    return F.when(F.length(F.trim(col)) == 0, F.lit(None).cast("string")).otherwise(F.trim(col))


def _to_num(base):
    d = base.cast("double")
    bad = d.isNull() | F.isnan(d) | (d == float("inf")) | (d == float("-inf"))
    return F.when(bad, F.lit(None).cast("double")).otherwise(d)


def _to_date(base):
    return F.coalesce(F.to_date(base, "yyyy-MM-dd"),
                      F.to_date(F.substring(base, 1, 10), "yyyy-MM-dd"),
                      F.to_date(base, "M/d/yyyy h:mm:ss a"),
                      F.to_date(base, "M/d/yyyy H:mm"),
                      F.to_date(base, "M/d/yyyy"))


def column_kinds(columns, roles):
    role_of = {c: r for r, c in roles.items()}
    kinds = {}
    for c in columns:
        r = role_of.get(c)
        n = norm_key(c)
        if r in DATE_ROLES:
            kinds[c] = "date"
        elif r in INT_ROLES or n in EXTRA_INT_NORM:
            kinds[c] = "int"
        elif r in DOUBLE_ROLES or n in EXTRA_DOUBLE_NORM:
            kinds[c] = "double"
        else:
            kinds[c] = "string"
    return kinds


def _typed_expr(c, kind):
    base = _clean_str(c)
    if kind == "date":
        return _to_date(base)
    if kind == "int":
        return _to_num(base).cast("int")
    if kind == "double":
        return _to_num(base)
    return base


@contextmanager
def stage(stats, name, logger):
    t0 = time.time()
    logger.info("=== START: %s", name)
    try:
        yield
    finally:
        stats["timings_seconds"][name] = round(time.time() - t0, 2)
        logger.info("=== END: %s (%.1fs)", name, time.time() - t0)


def _val(x):
    return None if x is None else (int(x) if isinstance(x, (int,)) or float(x).is_integer() else float(x))


# --------------------------------------------------------------------------
# Derived features, outliers
# --------------------------------------------------------------------------
def analyze_outliers(valid, roles, logger):
    result, fences = {}, {}
    probs = [0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99, 0.999]
    for role in ("dep_delay", "arr_delay"):
        c = roles.get(role)
        if not c:
            continue
        qs = valid.approxQuantile(c, probs, 0.001)
        col = F.col(c)
        agg = valid.agg(
            F.count(col).alias("n"), F.min(col).alias("min"), F.max(col).alias("max"),
            F.mean(col).alias("mean"), F.stddev(col).alias("std"),
            *[F.sum(F.when(col >= t, 1).otherwise(0)).alias(f"ge_{t}") for t in (60, 180, 360, 720, 1440)],
            *[F.sum(F.when(col <= -t, 1).otherwise(0)).alias(f"le_minus_{t}") for t in (30, 60, 120)],
        ).first().asDict()
        entry = {"non_null_count": _val(agg["n"]), "min": _val(agg["min"]), "max": _val(agg["max"]),
                 "mean": None if agg["mean"] is None else round(float(agg["mean"]), 3),
                 "stddev": None if agg["std"] is None else round(float(agg["std"]), 3),
                 "quantiles": dict(zip([str(p) for p in probs], qs)) if qs else {},
                 "counts_at_or_above_minutes": {str(t): _val(agg[f"ge_{t}"]) for t in (60, 180, 360, 720, 1440)},
                 "counts_at_or_below_minus_minutes": {str(t): _val(agg[f"le_minus_{t}"]) for t in (30, 60, 120)}}
        if qs and len(qs) == len(probs):
            q1, q3 = qs[2], qs[4]
            iqr = q3 - q1
            entry["iqr"] = iqr
            for k in (1.5, 3.0):
                lo, hi = q1 - k * iqr, q3 + k * iqr
                cnt = valid.agg(F.sum(F.when(col < lo, 1).otherwise(0)).alias("lo"),
                                F.sum(F.when(col > hi, 1).otherwise(0)).alias("hi")).first()
                entry[f"fence_{k}"] = {"lower": lo, "upper": hi, "below_lower": _val(cnt["lo"]),
                                       "above_upper": _val(cnt["hi"])}
            if iqr > 0:
                fences[role] = (q1 - 3.0 * iqr, q3 + 3.0 * iqr)
        result[role] = entry
        logger.info("Outlier analysis %s: %s", role, json.dumps(entry, default=str)[:300])
    return result, fences


def add_derived_features(df, roles, fences):
    r = RoleCols(roles)
    derived = []

    def add(name, expr):
        nonlocal df
        final = name if name not in df.columns else f"{name}_derived"
        df = df.withColumn(final, expr)
        derived.append(final)

    canc, div = _canc(r), _div(r)
    d = r("flight_date")
    add("flight_status", F.when(canc, "Cancelled").when(div, "Diverted").otherwise("Completed"))
    add("flight_year", F.year(d))
    add("flight_month", F.month(d))
    add("flight_day_of_month", F.dayofmonth(d))
    add("flight_day_of_week", ((F.dayofweek(d) + 5) % 7) + 1)
    add("is_weekend", ((F.dayofweek(d) + 5) % 7 + 1) >= 6)
    m = F.month(d)
    add("season", F.when(m.isin(12, 1, 2), "Winter").when(m.isin(3, 4, 5), "Spring")
        .when(m.isin(6, 7, 8), "Summer").otherwise("Autumn"))
    add("route", F.concat_ws("-", r("origin"), r("dest")))
    if r.has("crs_dep_time"):
        add("crs_dep_hour", (F.floor(r("crs_dep_time") / 100) % 24).cast("int"))
        h = F.col("crs_dep_hour")
        add("dep_time_of_day", F.when(h.isNull(), None).when(h < 6, "Night").when(h < 12, "Morning")
            .when(h < 18, "Afternoon").otherwise("Evening"))
    if r.has("dep_time"):
        add("dep_hour", (F.floor(r("dep_time") / 100) % 24).cast("int"))
    if r.has("crs_arr_time"):
        add("crs_arr_hour", (F.floor(r("crs_arr_time") / 100) % 24).cast("int"))
    if r.has("distance"):
        dist = r("distance")
        add("distance_band", F.when(dist.isNull(), None).when(dist < 500, "Short (<500 mi)")
            .when(dist < 1500, "Medium (500-1499 mi)").otherwise("Long (>=1500 mi)"))
    if r.has("dep_delay"):
        a = r("dep_delay")
        add("is_dep_delayed_15", F.when(a.isNull(), None).otherwise(a >= 15))
        add("dep_delay_category", F.when(canc, "Cancelled").when(a.isNull(), "Unknown").when(a < 0, "Early")
            .when(a < 15, "On Time").when(a < 60, "Minor Delay").when(a < 180, "Moderate Delay")
            .otherwise("Severe Delay"))
    if r.has("arr_delay"):
        a = r("arr_delay")
        add("is_arr_delayed_15", F.when(a.isNull(), None).otherwise(a >= 15))
        add("arr_delay_category", F.when(canc, "Cancelled").when(div, "Diverted").when(a.isNull(), "Unknown")
            .when(a < 0, "Early").when(a < 15, "On Time").when(a < 60, "Minor Delay")
            .when(a < 180, "Moderate Delay").otherwise("Severe Delay"))
        if r.has("dep_delay"):
            add("delay_change_in_flight", r("arr_delay") - r("dep_delay"))
    if r.has("taxi_out", "taxi_in"):
        add("taxi_total_minutes", r("taxi_out") + r("taxi_in"))
    causes = r.available(CAUSE_ROLES)
    if causes:
        anyc = _or_all([r(x).isNotNull() for x in causes])
        add("total_cause_delay_minutes",
            F.when(anyc, sum((F.coalesce(r(x), F.lit(0.0)) for x in causes), F.lit(0.0))))
        mx = F.greatest(*[F.coalesce(r(x), F.lit(0.0)) for x in causes]) if len(causes) > 1 \
            else F.coalesce(r(causes[0]), F.lit(0.0))
        labels = {"carrier_delay": "Carrier", "weather_delay": "Weather", "nas_delay": "NAS",
                  "security_delay": "Security", "late_aircraft_delay": "Late Aircraft"}
        expr = F.when(mx <= 0, F.lit(None).cast("string"))
        for x in causes:
            expr = expr.when(F.coalesce(r(x), F.lit(0.0)) == mx, labels[x])
        add("primary_delay_cause", expr)
    for role, name in (("dep_delay", "dep_delay_outlier"), ("arr_delay", "arr_delay_outlier")):
        if r.has(role) and role in fences:
            lo, hi = fences[role]
            add(name, F.when(r(role).isNull(), None).otherwise((r(role) < lo) | (r(role) > hi)))
    return df, derived


# --------------------------------------------------------------------------
# Final validation (re-reads the written Parquet)
# --------------------------------------------------------------------------
def validate_output(spark, out_path, roles, expect, derived_cols, expected_months, logger):
    out = spark.read.parquet(Path(out_path).as_posix())
    r = RoleCols(roles)
    checks = []

    def chk(name, passed, detail):
        checks.append({"check": name, "passed": bool(passed), "detail": detail})
        logger.info("VALIDATION %s: %s | %s", "PASS" if passed else "FAIL", name, detail)

    cols = set(out.columns)
    hard_exprs = {}
    for rule in HARD_RULES:
        if not r.has(*rule["needs"]):
            continue
        e = rule["fn"](r)
        if e is not None:
            hard_exprs[rule["name"]] = _nf(e)
    aggs = [F.count(F.lit(1)).alias("n"), F.countDistinct("record_hash").alias("distinct_hash"),
            F.sum(F.when(r("cancelled") == 1, 1).otherwise(0)).alias("canc"),
            F.sum(F.when(r("diverted") == 1, 1).otherwise(0)).alias("div")]
    if r.has("dep_delay"):
        aggs += [F.sum(F.when(r("dep_delay") < 0, 1).otherwise(0)).alias("dep_neg")]
    if r.has("arr_delay"):
        aggs += [F.sum(F.when(r("arr_delay") < 0, 1).otherwise(0)).alias("arr_neg"),
                 F.max(r("arr_delay")).alias("arr_max")]
    for k, e in hard_exprs.items():
        aggs.append(F.sum(e.cast("int")).alias(f"hard__{k}"))
    for role in REQUIRED_ROLES:
        aggs.append(F.sum(F.when(r(role).isNull(), 1).otherwise(0)).alias(f"null__{role}"))
    if "arr_delay_category" in cols:
        cat, a = F.col("arr_delay_category"), (r("arr_delay") if r.has("arr_delay") else F.lit(None))
        aggs += [F.sum(F.when(cat.isNull(), 1).otherwise(0)).alias("cat_null"),
                 F.sum(F.when((cat == "Cancelled") != (r("cancelled") == 1), 1).otherwise(0)).alias("cat_bad_canc"),
                 F.sum(F.when((cat == "Diverted") & ~(r("diverted") == 1), 1).otherwise(0)).alias("cat_bad_div"),
                 F.sum(F.when((r("cancelled") == 0) & (r("diverted") == 0) & a.isNotNull() &
                              (cat == "Unknown"), 1).otherwise(0)).alias("cat_bad_unknown"),
                 F.sum(F.when((cat == "Early") & ~(a < 0), 1).otherwise(0)).alias("cat_bad_early"),
                 F.sum(F.when((cat == "On Time") & ~((a >= 0) & (a < 15)), 1).otherwise(0)).alias("cat_bad_ontime")]
    res = out.agg(*aggs).first().asDict()
    by_month = {x["source_month"]: x["count"] for x in out.groupBy("source_month").count().collect()}
    status_dist = {x["flight_status"]: x["count"] for x in out.groupBy("flight_status").count().collect()} \
        if "flight_status" in cols else {}
    cat_dist = {x["arr_delay_category"]: x["count"] for x in out.groupBy("arr_delay_category").count().collect()} \
        if "arr_delay_category" in cols else {}
    delayed_dist = {str(x["is_arr_delayed_15"]): x["count"] for x in out.groupBy("is_arr_delayed_15").count().collect()} \
        if "is_arr_delayed_15" in cols else {}

    chk("parquet_row_count_matches_pipeline", res["n"] == expect["final_rows"],
        f"parquet rows={res['n']} pipeline final rows={expect['final_rows']}")
    chk("no_hard_invalid_records_remain", all(res[f"hard__{k}"] == 0 for k in hard_exprs),
        {k: res[f"hard__{k}"] for k in hard_exprs})
    chk("record_hash_unique_no_exact_duplicates", res["distinct_hash"] == res["n"],
        f"rows={res['n']} distinct record hashes={res['distinct_hash']}")
    chk("cancelled_flights_preserved", res["canc"] == expect["cancelled"],
        f"output={res['canc']} expected={expect['cancelled']}")
    chk("diverted_flights_preserved", res["div"] == expect["diverted"],
        f"output={res['div']} expected={expect['diverted']}")
    if "dep_neg" in res:
        chk("negative_departure_delays_preserved", res["dep_neg"] == expect["dep_neg"],
            f"output={res['dep_neg']} expected={expect['dep_neg']}")
    if "arr_neg" in res:
        chk("negative_arrival_delays_preserved", res["arr_neg"] == expect["arr_neg"],
            f"output={res['arr_neg']} expected={expect['arr_neg']}")
        chk("extreme_delays_not_deleted", res["arr_max"] == expect["arr_max"],
            f"max ArrDelay output={res['arr_max']} before write={expect['arr_max']}")
    chk("required_fields_complete", all(res[f"null__{x}"] == 0 for x in REQUIRED_ROLES),
        {x: res[f"null__{x}"] for x in REQUIRED_ROLES})
    chk("all_source_months_present", all(by_month.get(m, 0) > 0 for m in expected_months),
        f"rows by source_month={by_month}")
    chk("only_expected_source_months", set(by_month) <= set(expected_months), sorted(by_month))
    missing_derived = [c for c in derived_cols if c not in cols]
    chk("derived_features_present", not missing_derived, f"{len(derived_cols)} derived columns; missing={missing_derived}")
    if "cat_null" in res:
        chk("arrival_delay_category_consistent",
            all(res[k] == 0 for k in ("cat_null", "cat_bad_canc", "cat_bad_div", "cat_bad_unknown",
                                       "cat_bad_early", "cat_bad_ontime")),
            {k: res[k] for k in ("cat_null", "cat_bad_canc", "cat_bad_div", "cat_bad_unknown",
                                 "cat_bad_early", "cat_bad_ontime")})
    return {"checks": checks, "all_passed": all(c["passed"] for c in checks), "output_rows": res["n"],
            "output_columns": len(out.columns), "rows_by_month_final": by_month,
            "flight_status_distribution": status_dist, "arr_delay_category_distribution": cat_dist,
            "is_arr_delayed_15_distribution": delayed_dist}


# --------------------------------------------------------------------------
# Main pipeline
# --------------------------------------------------------------------------
def run_pipeline(root, mode="sample", sample_rows=10000, driver_memory="6g", shuffle_partitions=48,
                 force_extract=False, seed=42, stop_spark=True, months=None):
    if mode not in ("sample", "full"):
        raise ValueError("mode must be 'sample' or 'full'")
    root = Path(root).resolve()
    months = months or EXPECTED_MONTHS
    labels = [m.replace("_", "-") for m in months]
    ensure_project_dirs(root)
    logger = get_logger(root, mode)
    is_sample = mode == "sample"
    label = (f"SAMPLE RESULTS (~{sample_rows} rows per month, smoke test only - NOT final)" if is_sample
             else "FULL RESULTS (all records of the four original datasets)")
    t_start = time.time()
    stats = {"mode": mode, "label": label, "is_sample": is_sample, "status": "running",
             "started_at": now_iso(), "timings_seconds": {},
             "sample_rows_per_month": sample_rows if is_sample else None,
             "sampling_method": ("deterministic seeded random sample per month (seed=%d), capped at %d rows"
                                 % (seed, sample_rows)) if is_sample else "none - all rows processed"}
    clog = CleaningLog(logger)
    logger.info("Member 3 pipeline | mode=%s | %s", mode, label)
    env = prepare_environment(root, logger)

    with stage(stats, "01_validate_and_extract_zips", logger):
        zip_info = validate_and_extract_zips(root, logger, force_extract, months)
    clog.add("extract", "Validated ZIP integrity and extracted CSV members",
             details={k: {"zip_bytes": v["zip_bytes"], "csv_files": [Path(f).name for f in v["csv_files"]]}
                      for k, v in zip_info.items()})

    spark = create_spark(driver_memory, shuffle_partitions)
    stats["environment"] = {**env, "pyspark": spark.version,
                            "java": spark.sparkContext._jvm.System.getProperty("java.version"),
                            "driver_memory": driver_memory, "shuffle_partitions": shuffle_partitions,
                            "cores": spark.sparkContext.defaultParallelism}
    persisted = []

    def keep(df):
        df.persist(StorageLevel.MEMORY_AND_DISK)
        persisted.append(df)
        return df

    try:
        # ---------------- read + harmonize ----------------
        with stage(stats, "02_read_and_standardize_schema", logger):
            units = []
            for m, lab in zip(months, labels):
                for f in zip_info[m]["csv_files"]:
                    units.append(_read_unit(spark, f, lab))
            units, canon_cols, schema_rep = harmonize_units(units)
            month_dfs, source_rows_in_file = [], {}
            for lab in labels:
                mdf = functools.reduce(lambda a, b: a.unionByName(b), [u["df"] for u in units if u["label"] == lab])
                if is_sample:
                    total = mdf.count()
                    source_rows_in_file[lab] = total
                    frac = min(1.0, sample_rows * 1.10 / total) if total else 1.0
                    mdf = mdf.sample(False, frac, seed).limit(sample_rows)
                month_dfs.append(mdf)
            union = keep(functools.reduce(lambda a, b: a.unionByName(b), month_dfs))
            raw_total = union.count()
            raw_by_month = {x["source_month"]: x["count"] for x in union.groupBy("source_month").count().collect()}
        clog.add("read", "Read all CSV files as strings with explicit header-derived schema; kept source_month/source_file",
                 rows_after=raw_total, details={"rows_by_month": raw_by_month})
        if is_sample:
            clog.add("sample", f"SAMPLE MODE: seeded random sample of up to {sample_rows} rows per month",
                     details={"source_rows_in_file": source_rows_in_file})

        malformed = union.filter(F.col(CORRUPT).isNotNull())
        malformed_n = malformed.count()
        good = union.filter(F.col(CORRUPT).isNull()).drop(CORRUPT)
        clog.add("malformed", "Structurally malformed CSV records quarantined (not silently dropped)",
                 raw_total, raw_total - malformed_n)

        src_cols_all = canon_cols
        nn = good.agg(*[F.count(F.col(c)).alias(c) for c in src_cols_all]).first().asDict()
        empty_cols = [c for c in src_cols_all if nn[c] == 0]
        src_cols = [c for c in src_cols_all if c not in empty_cols]
        good = good.drop(*empty_cols)
        if empty_cols:
            clog.add("schema", "Dropped columns that are 100% empty in every month (e.g. BTS trailing-comma column)",
                     details={"columns": empty_cols})
        roles = resolve_roles(src_cols)
        missing_req = [x for x in REQUIRED_ROLES if x not in roles]
        if missing_req:
            raise RuntimeError(f"Required columns not found in the CSV headers: {missing_req}. "
                               f"Columns seen: {src_cols}")
        partial = {}
        for c in src_cols:
            present = [lab for lab in labels if any(c in u["names"] or
                       any(rc["canonical"] == c and rc["month"] == lab for rc in schema_rep["renamed_columns"])
                       for u in units if u["label"] == lab)]
            if len(present) != len(labels):
                partial[c] = present
        stats["schema"] = {**schema_rep, "common_columns_count": len(src_cols) - len(partial),
                           "partial_columns": partial, "dropped_empty_columns": empty_cols,
                           "roles": roles, "unresolved_roles": [x for x in ROLE_ALIASES if x not in roles],
                           "source_column_count": len(src_cols), "column_kinds": column_kinds(src_cols, roles)}

        # ---------------- global exact duplicates ----------------
        with stage(stats, "03_global_exact_duplicate_removal", logger):
            good_n = raw_total - malformed_n
            dedup = keep(good.groupBy(*src_cols).agg(
                F.min("source_month").alias("source_month"), F.min("source_file").alias("source_file"),
                F.count(F.lit(1)).alias("duplicate_group_size")))
            dedup_n = dedup.count()
            dup_row = dedup.filter(F.col("duplicate_group_size") > 1).agg(
                F.count(F.lit(1)).alias("groups"), F.sum("duplicate_group_size").alias("rows"),
                F.max("duplicate_group_size").alias("maxsize")).first()
            dup_groups = int(dup_row["groups"] or 0)
            dup_removed = good_n - dedup_n
        clog.add("exact_duplicates",
                 "Removed only exact duplicates across ALL source columns, globally across the four months "
                 "(one copy kept; earliest source_month retained)", good_n, dedup_n,
                 details={"duplicate_groups": dup_groups, "largest_group": _val(dup_row["maxsize"])})
        stats["duplicates"] = {"rows_before": good_n, "rows_after": dedup_n, "rows_removed": dup_removed,
                               "duplicate_groups": dup_groups, "rows_in_duplicate_groups": _val(dup_row["rows"]) or 0,
                               "largest_group_size": _val(dup_row["maxsize"]) or 1,
                               "scope": "global across all four months, all source columns compared exactly"}

        # ---------------- typing + normalisation ----------------
        with stage(stats, "04_type_casting_and_normalisation", logger):
            kinds = column_kinds(src_cols, roles)
            typed_cols = [c for c in src_cols if kinds[c] != "string"]
            fail_row = dedup.agg(*[F.sum(F.when(_clean_str(c).isNotNull() & _typed_expr(c, kinds[c]).isNull(), 1)
                                         .otherwise(0)).alias(c) for c in typed_cols]).first().asDict() if typed_cols else {}
            cast_failures = {c: int(v) for c, v in fail_row.items() if v}
            hash_expr = F.sha2(F.concat_ws("\u001f", *[F.coalesce(F.col(c), F.lit("\u0001NULL\u0001")) for c in src_cols]), 256)
            dedup_h = dedup.withColumn("record_hash", hash_expr)
            typed = keep(dedup_h.select(
                *[_typed_expr(c, kinds[c]).alias(c) for c in src_cols],
                "source_month", "source_file", "duplicate_group_size", "record_hash"))
            typed_n = typed.count()
        clog.add("typing", "Trimmed strings, empty strings -> null, cast numeric/date columns. Unparseable values become "
                 "null and are counted (never silently dropped)", dedup_n, typed_n, details={"cast_failures": cast_failures})
        stats["cast_failures"] = cast_failures

        r = RoleCols(roles)

        # ---------------- missing value profile ----------------
        with stage(stats, "05_missing_value_profile", logger):
            exprs, meta = [], []
            for gi, (gname, cond_doc, g_roles, cond_fn) in enumerate(APPLICABILITY):
                app = cond_fn(r)
                if app is None:
                    continue
                app = _nf(app)
                for role in g_roles:
                    if not r.has(role):
                        continue
                    c = r(role)
                    k = f"p{len(meta)}"
                    exprs += [F.sum(F.when(app, 1).otherwise(0)).alias(k + "_app"),
                              F.sum(F.when(app & c.isNull(), 1).otherwise(0)).alias(k + "_nullapp"),
                              F.sum(F.when(~app & c.isNotNull(), 1).otherwise(0)).alias(k + "_presentnotapp")]
                    meta.append((k, gname, cond_doc, role, roles[role]))
            general = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"g_{i}") for i, c in enumerate(src_cols)]
            pr = typed.agg(*exprs, *general).first().asDict()
            groups = []
            for k, gname, cond_doc, role, col in meta:
                app_n, null_app, present_na = pr[k + "_app"] or 0, pr[k + "_nullapp"] or 0, pr[k + "_presentnotapp"] or 0
                not_app = typed_n - app_n
                groups.append({"group": gname, "applies_when": cond_doc, "role": role, "column": col,
                               "applicable_rows": int(app_n), "missing_when_applicable": int(null_app),
                               "missing_when_applicable_pct": round(100 * null_app / app_n, 4) if app_n else None,
                               "not_applicable_rows": int(not_app),
                               "expected_missing_when_not_applicable": int(not_app - present_na),
                               "present_when_not_applicable": int(present_na)})
            gen = [{"column": c, "null_count": int(pr[f"g_{i}"] or 0),
                    "null_pct": round(100 * (pr[f"g_{i}"] or 0) / typed_n, 4) if typed_n else None}
                   for i, c in enumerate(src_cols)]
            stats["missing_profile"] = {"basis": "after malformed-row quarantine and exact-duplicate removal, "
                                                 "before invalid-record handling",
                                        "applicability_groups": groups, "all_columns": gen}
        clog.add("missing_values", "Profiled missing values by flight-field applicability. NO imputation: nulls on "
                 "cancelled/diverted/non-delayed flights are structurally expected and left as null")

        # ---------------- invalid / suspicious detection ----------------
        with stage(stats, "06_invalid_and_suspicious_detection", logger):
            hard_used, hard_skipped, susp_used, susp_skipped = [], [], [], []
            sel = []
            for rule in HARD_RULES:
                e = rule["fn"](r) if r.has(*rule["needs"]) else None
                if e is None:
                    hard_skipped.append(rule["name"])
                    continue
                hard_used.append(rule["name"])
                sel.append(_nf(e).alias(f"_h_{rule['name']}"))
            for rule in SUSPICIOUS_RULES:
                e = rule["fn"](r) if r.has(*rule["needs"]) else None
                if e is None:
                    susp_skipped.append(rule["name"])
                    continue
                susp_used.append(rule["name"])
                sel.append(_nf(e).alias(f"_s_{rule['name']}"))
            flagged = keep(typed.select("*", *sel))
            hard_any = _or_all([F.col(f"_h_{n}") for n in hard_used]) if hard_used else F.lit(False)
            susp_any = _or_all([F.col(f"_s_{n}") for n in susp_used]) if susp_used else F.lit(False)
            flagged = keep(flagged.withColumn("_hard_any", hard_any).withColumn("_susp_any", susp_any))
            canc_c, div_c = r("cancelled"), r("diverted")
            aggs = [F.sum(F.col(f"_h_{n}").cast("int")).alias(f"h_{n}") for n in hard_used] + \
                   [F.sum(F.col(f"_s_{n}").cast("int")).alias(f"s_{n}") for n in susp_used] + \
                   [F.sum(F.col("_hard_any").cast("int")).alias("hard_rows"),
                    F.sum(F.when(~F.col("_hard_any") & F.col("_susp_any"), 1).otherwise(0)).alias("susp_rows_kept"),
                    F.sum(F.when(~F.col("_hard_any") & (canc_c == 1), 1).otherwise(0)).alias("e_canc"),
                    F.sum(F.when(~F.col("_hard_any") & (div_c == 1), 1).otherwise(0)).alias("e_div")]
            if r.has("dep_delay"):
                aggs.append(F.sum(F.when(~F.col("_hard_any") & (r("dep_delay") < 0), 1).otherwise(0)).alias("e_depneg"))
            if r.has("arr_delay"):
                aggs.append(F.sum(F.when(~F.col("_hard_any") & (r("arr_delay") < 0), 1).otherwise(0)).alias("e_arrneg"))
                aggs.append(F.max(F.when(~F.col("_hard_any"), r("arr_delay"))).alias("e_arrmax"))
            ar = flagged.agg(*aggs).first().asDict()
            hard_rows = int(ar["hard_rows"] or 0)
            final_n = typed_n - hard_rows
        stats["invalid"] = {
            "hard_rule_counts": {n: int(ar[f"h_{n}"] or 0) for n in hard_used},
            "hard_rules_not_evaluable_missing_columns": hard_skipped,
            "hard_invalid_rows_quarantined": hard_rows,
            "malformed_csv_rows_quarantined": malformed_n,
            "suspicious_rule_counts": {n: int(ar[f"s_{n}"] or 0) for n in susp_used},
            "suspicious_rules_not_evaluable_missing_columns": susp_skipped,
            "suspicious_rows_kept_and_flagged": int(ar["susp_rows_kept"] or 0),
            "rule_descriptions": {x["name"]: x["desc"] for x in HARD_RULES + SUSPICIOUS_RULES}}
        clog.add("invalid_records", "Only genuinely invalid records (hard rules) moved to quarantine Parquet; "
                 "merely suspicious records are KEPT and flagged in dq_suspicious_reasons", typed_n, final_n,
                 details={"hard_rule_counts": stats["invalid"]["hard_rule_counts"]})
        expect = {"final_rows": final_n, "cancelled": int(ar["e_canc"] or 0), "diverted": int(ar["e_div"] or 0),
                  "dep_neg": int(ar.get("e_depneg") or 0), "arr_neg": int(ar.get("e_arrneg") or 0),
                  "arr_max": ar.get("e_arrmax")}
        stats["preservation_expected_in_clean_output"] = expect
        clog.add("preserve_status", "Cancelled and diverted flights preserved; negative delays accepted as valid early "
                 "departures/arrivals", details={k: expect[k] for k in ("cancelled", "diverted", "dep_neg", "arr_neg")})

        reasons = F.concat_ws(",", *[F.when(F.col(f"_s_{n}"), F.lit(n)) for n in susp_used]) if susp_used else F.lit("")
        valid = flagged.filter(~F.col("_hard_any"))
        valid = valid.withColumn("dq_suspicious_reasons", F.when(F.length(reasons) == 0, None).otherwise(reasons))
        valid = valid.withColumn("dq_suspicious_flag_count",
                                 sum((F.col(f"_s_{n}").cast("int") for n in susp_used), F.lit(0)))
        internal = [c for c in valid.columns if c.startswith("_h_") or c.startswith("_s_") or c in ("_hard_any", "_susp_any")]
        valid = valid.drop(*internal)

        # ---------------- outliers + derived features ----------------
        with stage(stats, "07_outlier_analysis_and_derived_features", logger):
            outliers, fences = analyze_outliers(valid, roles, logger)
            stats["outliers"] = {**outliers, "policy": "Extreme delays are legitimate and are never deleted. Rows beyond "
                                 "3 x IQR fences are only flagged (dep_delay_outlier / arr_delay_outlier).",
                                 "flag_fences_3xIQR": {k: {"lower": v[0], "upper": v[1]} for k, v in fences.items()}}
            final, derived_cols = add_derived_features(valid, roles, fences)
            derived_cols += ["dq_suspicious_reasons", "dq_suspicious_flag_count"]
        clog.add("outliers", "Analysed delay outliers (quantiles, IQR fences, thresholds); flagged but did not delete")
        clog.add("derived_features", "Created derived features incl. arr_delay_category / is_arr_delayed_15 "
                 f"({ARR_CATEGORY_DOC})", details={"columns": derived_cols})
        stats["derived_columns"] = derived_cols

        # ---------------- write Parquet ----------------
        with stage(stats, "08_write_parquet", logger):
            proc = root / "data" / "processed"
            clean_path = proc / f"flights_clean_{mode}.parquet"
            quar_path = proc / f"flights_quarantine_invalid_{mode}.parquet"
            malf_path = proc / f"flights_quarantine_malformed_{mode}.parquet"
            final.coalesce(8).write.mode("overwrite").parquet(clean_path.as_posix())
            outputs = {"clean_parquet": str(clean_path)}
            if hard_rows > 0:
                q = flagged.filter(F.col("_hard_any"))
                qr = F.concat_ws(",", *[F.when(F.col(f"_h_{n}"), F.lit(n)) for n in hard_used])
                q = q.withColumn("quarantine_reasons", qr).drop(*[c for c in q.columns if c.startswith("_")])
                q.coalesce(1).write.mode("overwrite").parquet(quar_path.as_posix())
                outputs["invalid_quarantine_parquet"] = str(quar_path)
            if malformed_n > 0:
                malformed.select("source_month", "source_file", CORRUPT).coalesce(1).write.mode("overwrite") \
                    .parquet(malf_path.as_posix())
                outputs["malformed_quarantine_parquet"] = str(malf_path)
        clog.add("write", "Wrote cleaned dataset to Parquet", final_n, final_n, details=outputs)

        # ---------------- validation ----------------
        with stage(stats, "09_validate_output", logger):
            validation = validate_output(spark, clean_path, roles, expect, derived_cols, labels, logger)
        reconciliation = {"rows_read_from_csv": raw_total, "malformed_quarantined": malformed_n,
                          "exact_duplicates_removed": dup_removed, "hard_invalid_quarantined": hard_rows,
                          "final_clean_rows": validation["output_rows"]}
        reconciliation["balanced"] = (raw_total - malformed_n - dup_removed - hard_rows == validation["output_rows"])
        validation["checks"].append({"check": "row_count_reconciliation", "passed": reconciliation["balanced"],
                                     "detail": reconciliation})
        validation["all_passed"] = all(c["passed"] for c in validation["checks"])
        clog.add("validate", "Re-read Parquet and ran final validation checks", details={"all_passed": validation["all_passed"]})

        inputs = {}
        for m, lab in zip(months, labels):
            inputs[lab] = {**zip_info[m], "rows_in_pipeline_after_read": raw_by_month.get(lab, 0)}
            if is_sample:
                inputs[lab]["rows_in_source_file"] = source_rows_in_file.get(lab)
        stats.update({
            "inputs": inputs,
            "row_counts": {**reconciliation, "rows_by_month_read": raw_by_month,
                           "rows_by_month_final": validation["rows_by_month_final"],
                           "final_column_count": validation["output_columns"]},
            "validation": validation, "outputs": outputs, "cleaning_decisions": clog.entries})
        stats["status"] = "completed" if validation["all_passed"] else "completed_with_validation_failures"
    except Exception:
        stats["status"] = "failed"
        logger.exception("Pipeline failed")
        raise
    finally:
        stats["finished_at"] = now_iso()
        stats["elapsed_seconds"] = round(time.time() - t_start, 2)
        stats["outputs"] = stats.get("outputs", {})
        stats["outputs"]["log_file"] = getattr(logger, "log_file", None)
        stats_path = root / "reports" / "stats" / f"member3_{mode}_stats.json"
        if stats["status"] != "failed":
            stats["outputs"]["stats_json"] = str(stats_path)
            stats_path.write_text(json.dumps(stats, indent=2, default=str), encoding="utf-8")
        for df in persisted:
            try:
                df.unpersist()
            except Exception:
                pass
        if stop_spark:
            spark.stop()
    logger.info("DONE | status=%s | final rows=%s | %.1fs", stats["status"], stats["row_counts"]["final_clean_rows"],
                stats["elapsed_seconds"])
    return stats


def print_summary(stats):
    rc = stats["row_counts"]
    print(stats["label"])
    print("status:", stats["status"], "| elapsed:", stats["elapsed_seconds"], "s")
    for k in ("rows_read_from_csv", "malformed_quarantined", "exact_duplicates_removed",
              "hard_invalid_quarantined", "final_clean_rows", "balanced"):
        print(f"  {k}: {rc[k]}")
    for c in stats["validation"]["checks"]:
        print("  [%s] %s" % ("PASS" if c["passed"] else "FAIL", c["check"]))
    print("clean parquet:", stats["outputs"]["clean_parquet"])
