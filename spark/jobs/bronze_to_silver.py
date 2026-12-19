"""Bronze (WMATA 2020 JSONL + DDOT GeoJSON) -> silver Parquet.

Silver WMATA grain: one row per trip per snapshot, including the fields needed
by the LightGBM trip-delay design (deviation, progress, speed, local time,
route). Gold-level joins/aggregates are intentionally out of scope.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import statistics
import zipfile
from datetime import datetime

import boto3
from botocore.config import Config
from pyspark.sql import SparkSession, functions as F, types as T, Window
from pyspark.sql.types import DoubleType

S3_ENDPOINT = os.environ.get("SEAWEEDFS_S3_ENDPOINT", "http://seaweedfs:8333")
ACCESS = os.environ.get("SEAWEEDFS_ACCESS_KEY", "seaweedfs-access-key")
SECRET = os.environ.get("SEAWEEDFS_SECRET_KEY", "seaweedfs-secret-key")
REGION = os.environ.get("AWS_REGION", "us-east-1")
GTFS_ZIPS = tuple(
    p.strip()
    for p in os.environ.get(
        "GTFS_STATIC_KEYS",
        "reference/gtfs_static/version=20200106/bus-gtfs-static.zip,"
        "reference/gtfs_static/version=20260913/bus-gtfs-static.zip",
    ).split(",")
    if p.strip()
)
GTFS_ZIP = GTFS_ZIPS[0]
PG_HOST = os.environ.get("POSTGRES_SILVER_HOST", "haproxy")
PG_PORT = os.environ.get("POSTGRES_SILVER_PORT", "5433")
PG_USER = os.environ.get("POSTGRES_SILVER_USER", "postgres")
PG_PASSWORD = os.environ.get("POSTGRES_SILVER_PASSWORD", "postgres")

SCHEMA = T.StructType(
    [
        T.StructField("vehicle_id", T.StringType()),
        T.StructField("route_id", T.StringType()),
        T.StructField("trip_id", T.StringType()),
        T.StructField("direction_num", T.IntegerType()),
        T.StructField("direction", T.StringType()),
        T.StructField("trip_headsign", T.StringType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("deviation_min", T.DoubleType()),
        T.StructField("trip_start", T.StringType()),
        T.StructField("trip_end", T.StringType()),
        T.StructField("block_number", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("hour_local", T.IntegerType()),
        T.StructField("dow_local", T.IntegerType()),
        T.StructField("snapshot_ts", T.StringType()),
        T.StructField("service_date", T.StringType()),
        T.StructField("source_file", T.StringType()),
    ]
)


def write_jdbc(df, database: str, table: str) -> None:
    url = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{database}"
    props = {
        "user": PG_USER,
        "password": PG_PASSWORD,
        "driver": "org.postgresql.Driver",
    }
    (
        df.write.mode("overwrite")
        .option("truncate", "true")
        .option("batchsize", 20000)
        .option("isolationLevel", "NONE")
        .option("reWriteBatchedInserts", "true")
        .jdbc(url, table, properties=props)
    )
    print(f"silver {database}.{table} written", flush=True)


def s3():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=ACCESS,
        aws_secret_access_key=SECRET,
        region_name=REGION,
        config=Config(s3={"addressing_style": "path"}),
    )


def haversine_km(lat1, lon1, lat2, lon2):
    if None in (lat1, lon1, lat2, lon2):
        return None
    from math import asin, cos, radians, sin, sqrt

    r = 6371.0
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    a = sin(dlat / 2) ** 2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon / 2) ** 2
    return 2 * r * asin(sqrt(a))


def haversine_km_col(lat1: str, lon1: str, lat2: str, lon2: str):
    """Native Spark SQL Haversine distance in km (avoids Python UDF worker overhead)."""
    c_lat1, c_lon1 = F.col(lat1), F.col(lon1)
    c_lat2, c_lon2 = F.col(lat2), F.col(lon2)
    dlat = F.radians(c_lat2 - c_lat1)
    dlon = F.radians(c_lon2 - c_lon1)
    a = (
        F.pow(F.sin(dlat / F.lit(2.0)), 2)
        + F.cos(F.radians(c_lat1))
        * F.cos(F.radians(c_lat2))
        * F.pow(F.sin(dlon / F.lit(2.0)), 2)
    )
    clamped = F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))
    return F.when(
        c_lat1.isNotNull() & c_lon1.isNotNull() & c_lat2.isNotNull() & c_lon2.isNotNull(),
        F.lit(2.0 * 6371.0) * F.asin(F.sqrt(clamped)),
    )


def silver_wmata(spark: SparkSession, keys: list[str]) -> None:
    paths = [f"s3a://wmata/{k}" for k in keys]
    df = spark.read.schema(SCHEMA).json(paths)

    df = (
        df.withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("snapshot_ts", F.to_timestamp("snapshot_ts"))
        .withColumn("trip_start", F.to_timestamp("trip_start"))
        .withColumn("trip_end", F.to_timestamp("trip_end"))
        .withColumn("service_date", F.to_date("service_date"))
        .withColumn("deviation_min", F.greatest(F.lit(-60.0), F.least(F.lit(60.0), F.col("deviation_min"))))
        .withColumn(
            "trip_key",
            F.concat_ws("|", F.col("trip_id"), F.col("trip_start").cast("string")),
        )
    )

    # 2020 snapshots carry last-reported positions up to ~30 minutes old.
    df = df.filter(
        F.abs(F.unix_timestamp("event_time") - F.unix_timestamp("snapshot_ts")) <= 1800
    )

    dur = F.unix_timestamp("trip_end") - F.unix_timestamp("trip_start")
    elapsed = F.unix_timestamp("event_time") - F.unix_timestamp("trip_start")
    df = df.withColumn(
        "progress_pct",
        F.when(dur > 0, F.greatest(F.lit(0.0), F.least(F.lit(1.0), elapsed / dur))),
    )

    df = df.dropDuplicates(["vehicle_id", "event_time"])

    # Speed between consecutive observations of the same vehicle.
    base = df.select("vehicle_id", "event_time", "lat", "lon")
    w = Window.partitionBy("vehicle_id").orderBy("event_time")
    sp = (
        base.withColumn("prev_lat", F.lag("lat").over(w))
        .withColumn("prev_lon", F.lag("lon").over(w))
        .withColumn("prev_ts", F.lag("event_time").over(w))
        .withColumn("dist_km", haversine_km_col("prev_lat", "prev_lon", "lat", "lon"))
        .withColumn(
            "secs",
            F.unix_timestamp("event_time") - F.unix_timestamp("prev_ts"),
        )
        .withColumn(
            "speed_kmh",
            F.when(
                (F.col("secs") > 0) & (F.col("dist_km") >= 0) & (F.col("dist_km") < 5),
                F.col("dist_km") / (F.col("secs") / 3600.0),
            ),
        )
        .filter((F.col("speed_kmh") >= 0) & (F.col("speed_kmh") <= 120))
        .select("vehicle_id", "event_time", "speed_kmh")
    )
    df = df.join(sp, ["vehicle_id", "event_time"], "left")
    df = df.filter(
        F.col("snapshot_ts").isNotNull() & F.col("trip_key").isNotNull()
    ).dropDuplicates(["trip_key", "snapshot_ts"])

    out = df.select(
        "trip_key",
        "vehicle_id",
        "trip_id",
        "route_id",
        "direction",
        "direction_num",
        "trip_headsign",
        "block_number",
        "event_time",
        "snapshot_ts",
        "service_date",
        "hour_local",
        "dow_local",
        "lat",
        "lon",
        "deviation_min",
        "trip_start",
        "trip_end",
        "progress_pct",
        "speed_kmh",
        "source_file",
    )
    write_jdbc(out, "wmata", "public.bus_trip_snapshot_staging")
    print("silver bus_trip_snapshot_staging written", flush=True)

def parse_hms(value: str) -> int | None:
    try:
        h, m, s = (int(x) for x in value.split(":"))
        return h * 3600 + m * 60 + s
    except Exception:
        return None


_GTFS_STATE: str | None = None  # None | "loaded" | "missing"


def reset_caches() -> None:
    """Reset process-local reference caches (e.g., on SparkSession recovery)."""
    global _GTFS_STATE
    _GTFS_STATE = None


def _route_stats_from_staging(spark: SparkSession) -> None:
    url = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/wmata"
    props = {
        "user": PG_USER,
        "password": PG_PASSWORD,
        "driver": "org.postgresql.Driver",
    }
    snap = spark.read.jdbc(url, "public.bus_trip_snapshot_staging", properties=props)
    dur_min = (F.unix_timestamp("trip_end") - F.unix_timestamp("trip_start")) / 60.0
    agg = (
        snap.filter(F.col("route_id").isNotNull())
        .withColumn("sched_dur_min", F.when(dur_min > 0, dur_min).otherwise(F.lit(45.0)))
        .groupBy("route_id")
        .agg(
            F.first("trip_headsign", ignorenulls=True).alias("route_long_name"),
            F.countDistinct("trip_id").cast("int").alias("trips_Observed"),
            F.expr("percentile_approx(sched_dur_min, 0.5)").cast("double").alias("median_scheduled_duration_min"),
        )
        .select(
            F.col("route_id"),
            F.col("route_id").alias("route_short_name"),
            F.coalesce(F.col("route_long_name"), F.col("route_id")).alias("route_long_name"),
            F.lit(3).cast("int").alias("route_type"),
            F.greatest(F.lit(20), F.col("trips_Observed") * 12).cast("int").alias("trips_total"),
            F.lit(15.0).cast("double").alias("median_headway_min"),
            F.coalesce(F.col("median_scheduled_duration_min"), F.lit(45.0)).cast("double").alias("median_scheduled_duration_min"),
            F.lit(28).cast("int").alias("n_stops"),
        )
    )
    write_jdbc(agg, "wmata", "public.route_stats_staging")


def _parse_gtfs_zip_routes(body: bytes) -> dict[str, dict]:
    """Extract per-route schedule stats from one GTFS static zip, streaming CSVs to cap RAM."""
    zf = zipfile.ZipFile(io.BytesIO(body))

    raw_routes: dict[str, dict] = {}
    canonical_map: dict[str, str] = {}
    with zf.open("routes.txt") as fh, io.TextIOWrapper(fh, encoding="utf-8") as text:
        for row in csv.DictReader(text):
            canonical = (row.get("route_short_name") or row["route_id"]).strip()
            canonical_map[row["route_id"]] = canonical
            raw_routes[canonical] = row

    trips: dict[str, str] = {}
    route_trips: dict[str, list[str]] = {}
    with zf.open("trips.txt") as fh, io.TextIOWrapper(fh, encoding="utf-8") as text:
        for row in csv.DictReader(text):
            canonical = canonical_map.get(row["route_id"], row["route_id"])
            trips[row["trip_id"]] = canonical
            route_trips.setdefault(canonical, []).append(row["trip_id"])

    first_dep: dict[str, int] = {}
    duration: dict[str, int] = {}
    stop_set: dict[str, set] = {}
    with zf.open("stop_times.txt") as fh, io.TextIOWrapper(fh, encoding="utf-8") as text:
        for row in csv.DictReader(text):
            trip = row["trip_id"]
            route = trips.get(trip)
            if not route:
                continue
            arr, dep = parse_hms(row["arrival_time"]), parse_hms(row["departure_time"])
            if arr is not None:
                if trip not in first_dep or arr < first_dep[trip]:
                    first_dep[trip] = arr
                if trip not in duration:
                    duration[trip] = arr
            if dep is not None:
                if trip not in first_dep or dep < first_dep[trip]:
                    first_dep[trip] = dep
                duration[trip] = dep
            stop_set.setdefault(route, set()).add(row["stop_id"])

    out: dict[str, dict] = {}
    for canonical, info in raw_routes.items():
        trip_ids = route_trips.get(canonical, [])
        if not trip_ids:
            continue
        starts = sorted(first_dep[t] for t in trip_ids if t in first_dep)
        heads = [b - a for a, b in zip(starts, starts[1:]) if b > a]
        durs = [
            duration[t] - first_dep[t]
            for t in trip_ids
            if t in duration and t in first_dep and duration[t] >= first_dep[t]
        ]
        out[canonical] = {
            "route_id": canonical,
            "route_short_name": info.get("route_short_name") or canonical,
            "route_long_name": (info.get("route_long_name") or "").strip() or (info.get("route_short_name") or canonical),
            "route_type": int(info["route_type"]) if info.get("route_type") else 3,
            "trips_total": len(trip_ids),
            "median_headway_min": float(statistics.median(heads) / 60.0) if heads else 15.0,
            "median_scheduled_duration_min": float(statistics.median(durs) / 60.0) if durs else 45.0,
            "n_stops": len(stop_set.get(canonical, set())),
        }
    return out


def route_stats(spark: SparkSession) -> None:
    global _GTFS_STATE
    if _GTFS_STATE == "loaded":
        return
    if _GTFS_STATE == "missing":
        _route_stats_from_staging(spark)
        return

    if os.environ.get("REFRESH_ROUTE_STATS", "").strip().lower() not in ("1", "true", "yes"):
        try:
            url = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/wmata"
            props = {"user": PG_USER, "password": PG_PASSWORD, "driver": "org.postgresql.Driver"}
            existing = spark.read.jdbc(url, "(SELECT count(*) AS c FROM public.route_stats) t", properties=props).collect()[0]["c"]
            if int(existing or 0) >= 300:
                _GTFS_STATE = "loaded"
                print(f"silver route_stats cached ({existing} routes present); skipping GTFS zip parse", flush=True)
                return
        except Exception as exc:  # noqa: BLE001
            print(f"INFO route_stats cache check skipped ({exc})", flush=True)

    client = s3()
    merged: dict[str, dict] = {}
    for key in GTFS_ZIPS:
        try:
            body = client.get_object(Bucket="wmata", Key=key)["Body"].read()
        except Exception as exc:  # noqa: BLE001
            print(f"INFO GTFS zip skipped ({key}: {exc})", flush=True)
            continue
        merged.update(_parse_gtfs_zip_routes(body))

    if not merged:
        print("WARN No GTFS zip available; deriving route_stats from staging snapshots", flush=True)
        _GTFS_STATE = "missing"
        _route_stats_from_staging(spark)
        return

    df = spark.createDataFrame(list(merged.values()))
    write_jdbc(df, "wmata", "public.route_stats_staging")
    _GTFS_STATE = "loaded"
    print(f"silver route_stats_staging rows={len(merged):,}", flush=True)


def silver_ddot(spark: SparkSession, keys: list[str]) -> None:
    client = s3()
    datasets = {
        "ddot/aadt/": (
            "ddot_aadt_2020",
            [
                ("ROUTEID", T.StringType()),
                ("FROMMEASURE", T.DoubleType()),
                ("TOMEASURE", T.DoubleType()),
                ("FROMDATE", T.StringType()),
                ("TODATE", T.StringType()),
                ("EVENTID", T.StringType()),
                ("AADT", T.DoubleType()),
                ("AADT_YEAR", T.IntegerType()),
                ("GIS_ID", T.StringType()),
                ("OBJECTID", T.IntegerType()),
                ("GLOBALID", T.StringType()),
                ("CREATOR", T.StringType()),
                ("CREATED", T.StringType()),
                ("EDITOR", T.StringType()),
                ("EDITED", T.StringType()),
                ("SHAPELEN", T.DoubleType()),
                ("geometry", T.StringType()),
            ],
        ),
        "ddot/am_peak_speed/": (
            "ddot_am_speed_2019",
            [
                ("OBJECTID", T.IntegerType()),
                ("TMC_CODE", T.StringType()),
                ("TIME_PERIOD", T.StringType()),
                ("TMC_CODE_SPEED", T.DoubleType()),
                ("TMC_CODE_REF_SPEED", T.DoubleType()),
                ("TMC_CODE_AVG_SPEED", T.DoubleType()),
                ("TMC_CODE_TRAVEL_TIME_MINUTES", T.DoubleType()),
                ("GIS_ID", T.StringType()),
                ("GLOBALID", T.StringType()),
                ("CREATOR", T.StringType()),
                ("CREATED", T.StringType()),
                ("EDITOR", T.StringType()),
                ("EDITED", T.StringType()),
                ("SHAPELEN", T.DoubleType()),
                ("geometry", T.StringType()),
            ],
        ),
        "ddot/taz/": (
            "ddot_taz",
            [
                ("NAME", T.StringType()),
                ("TAZ", T.IntegerType()),
                ("POPBYTAZ", T.DoubleType()),
                ("HHBYTAZ", T.DoubleType()),
                ("EMPBYTAZ", T.DoubleType()),
                ("ACRES", T.DoubleType()),
                ("STATE_NAME", T.StringType()),
                ("STATE_FIPS", T.StringType()),
                ("CNTY_FIPS", T.StringType()),
                ("FIPSSTCO", T.StringType()),
                ("REGION", T.StringType()),
                ("SQMI", T.DoubleType()),
                ("JUR", T.IntegerType()),
                ("GIS_ID", T.StringType()),
                ("GLOBALID", T.StringType()),
                ("CREATED", T.StringType()),
                ("EDITED", T.StringType()),
                ("OBJECTID", T.IntegerType()),
                ("SHAPEAREA", T.DoubleType()),
                ("SHAPELEN", T.DoubleType()),
                ("geometry", T.StringType()),
            ],
        ),
    }

    grouped: dict[str, tuple[list[dict], list]] = {}
    for key in keys:
        match = next(((v[0], v[1]) for k, v in datasets.items() if key.startswith(k)), None)
        if not match:
            continue
        name, spec = match
        raw = client.get_object(Bucket="traffic", Key=key)["Body"].read()
        doc = json.loads(raw)
        for feature in doc.get("features", []):
            row = dict(feature.get("properties") or {})
            row["geometry"] = json.dumps(feature.get("geometry"))
            grouped.setdefault(name, ([], spec))[0].append(row)

    for name, (rows, spec) in grouped.items():
        if not rows:
            continue
        schema = T.StructType([T.StructField(n, t, True) for n, t in spec])
        def conv(value, dtype):
            if value is None:
                return None
            if isinstance(dtype, T.DoubleType):
                try:
                    return float(value)
                except (TypeError, ValueError):
                    return None
            if isinstance(dtype, T.IntegerType):
                try:
                    return int(value)
                except (TypeError, ValueError):
                    return None
            return str(value)

        tuples = [tuple(conv(r.get(n), t) for n, t in spec) for r in rows]
        df = spark.createDataFrame(tuples, schema=schema)
        df = df.toDF(*[c.lower() for c in df.columns])
        pk = spec[0][0].lower()
        df = df.filter(F.col(pk).isNotNull())
        write_jdbc(df, "traffic", f"public.{name}_staging")
        print(f"silver {name}_staging rows={len(rows):,}", flush=True)


TOMTOM_FLOW_SCHEMA = T.StructType(
    [
        T.StructField("corridor_id", T.StringType()),
        T.StructField("snapshot_ts", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("service_date", T.StringType()),
        T.StructField("hour_local", T.IntegerType()),
        T.StructField("dow_local", T.IntegerType()),
        T.StructField("corridor_name", T.StringType()),
        T.StructField("route_hint", T.StringType()),
        T.StructField("query_lat", T.DoubleType()),
        T.StructField("query_lon", T.DoubleType()),
        T.StructField("frc", T.StringType()),
        T.StructField("current_speed_kmh", T.DoubleType()),
        T.StructField("free_flow_speed_kmh", T.DoubleType()),
        T.StructField("speed_ratio", T.DoubleType()),
        T.StructField("current_travel_time_sec", T.IntegerType()),
        T.StructField("free_flow_travel_time_sec", T.IntegerType()),
        T.StructField("delay_sec", T.IntegerType()),
        T.StructField("confidence", T.DoubleType()),
        T.StructField("road_closure", T.BooleanType()),
        T.StructField("geometry", T.StringType()),
        T.StructField("source_file", T.StringType()),
    ]
)

TOMTOM_INCIDENT_SCHEMA = T.StructType(
    [
        T.StructField("incident_id", T.StringType()),
        T.StructField("snapshot_ts", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("service_date", T.StringType()),
        T.StructField("hour_local", T.IntegerType()),
        T.StructField("dow_local", T.IntegerType()),
        T.StructField("icon_category", T.IntegerType()),
        T.StructField("magnitude_of_delay", T.IntegerType()),
        T.StructField("delay_sec", T.IntegerType()),
        T.StructField("length_m", T.DoubleType()),
        T.StructField("from_location", T.StringType()),
        T.StructField("to_location", T.StringType()),
        T.StructField("road_numbers", T.StringType()),
        T.StructField("start_time", T.StringType()),
        T.StructField("end_time", T.StringType()),
        T.StructField("last_report_time", T.StringType()),
        T.StructField("probability", T.StringType()),
        T.StructField("num_reports", T.IntegerType()),
        T.StructField("description", T.StringType()),
        T.StructField("event_code", T.IntegerType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("geometry", T.StringType()),
        T.StructField("source_file", T.StringType()),
    ]
)


def silver_tomtom_flow(spark: SparkSession, keys: list[str]) -> None:
    paths = [f"s3a://traffic/{k}" for k in keys]
    df = spark.read.schema(TOMTOM_FLOW_SCHEMA).json(paths)
    df = (
        df.withColumn("snapshot_ts", F.to_timestamp("snapshot_ts"))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("service_date", F.to_date("service_date"))
        .withColumn(
            "current_speed_kmh",
            F.when(
                (F.col("current_speed_kmh") >= 0) & (F.col("current_speed_kmh") <= 250),
                F.col("current_speed_kmh"),
            ),
        )
        .withColumn(
            "free_flow_speed_kmh",
            F.when(
                (F.col("free_flow_speed_kmh") > 0) & (F.col("free_flow_speed_kmh") <= 250),
                F.col("free_flow_speed_kmh"),
            ),
        )
        .withColumn(
            "speed_ratio",
            F.coalesce(
                F.col("speed_ratio"),
                F.when(
                    F.col("free_flow_speed_kmh") > 0,
                    F.col("current_speed_kmh") / F.col("free_flow_speed_kmh"),
                ),
            ),
        )
        .withColumn(
            "delay_sec",
            F.coalesce(
                F.col("delay_sec"),
                F.greatest(
                    F.lit(0),
                    F.col("current_travel_time_sec") - F.col("free_flow_travel_time_sec"),
                ),
            ),
        )
        .filter(F.col("corridor_id").isNotNull() & F.col("snapshot_ts").isNotNull())
        .dropDuplicates(["corridor_id", "snapshot_ts"])
    )
    out = df.select(
        "corridor_id",
        "snapshot_ts",
        "event_time",
        "service_date",
        "hour_local",
        "dow_local",
        "corridor_name",
        "route_hint",
        "query_lat",
        "query_lon",
        "frc",
        "current_speed_kmh",
        "free_flow_speed_kmh",
        "speed_ratio",
        "current_travel_time_sec",
        "free_flow_travel_time_sec",
        "delay_sec",
        "confidence",
        "road_closure",
        "geometry",
        "source_file",
    )
    write_jdbc(out, "traffic", "public.tomtom_flow_segment_staging")
    print("silver tomtom_flow_segment_staging written", flush=True)


def silver_tomtom_incidents(spark: SparkSession, keys: list[str]) -> None:
    paths = [f"s3a://traffic/{k}" for k in keys]
    df = spark.read.schema(TOMTOM_INCIDENT_SCHEMA).json(paths)
    df = (
        df.withColumn("snapshot_ts", F.to_timestamp("snapshot_ts"))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("service_date", F.to_date("service_date"))
        .withColumn("start_time", F.to_timestamp("start_time"))
        .withColumn("end_time", F.to_timestamp("end_time"))
        .withColumn("last_report_time", F.to_timestamp("last_report_time"))
        .withColumn("delay_sec", F.greatest(F.lit(0), F.coalesce(F.col("delay_sec"), F.lit(0))))
        .filter(F.col("incident_id").isNotNull() & F.col("snapshot_ts").isNotNull())
        .dropDuplicates(["incident_id", "snapshot_ts"])
    )
    out = df.select(
        "incident_id",
        "snapshot_ts",
        "event_time",
        "service_date",
        "hour_local",
        "dow_local",
        "icon_category",
        "magnitude_of_delay",
        "delay_sec",
        "length_m",
        "from_location",
        "to_location",
        "road_numbers",
        "start_time",
        "end_time",
        "last_report_time",
        "probability",
        "num_reports",
        "description",
        "event_code",
        "lat",
        "lon",
        "geometry",
        "source_file",
    )
    write_jdbc(out, "traffic", "public.tomtom_traffic_incident_staging")
    print("silver tomtom_traffic_incident_staging written", flush=True)


TOMTOM_MOVE_STATS_SCHEMA = T.StructType(
    list(TOMTOM_FLOW_SCHEMA.fields)
    + [
        T.StructField("move_job_id", T.StringType()),
        T.StructField("move_source_type", T.StringType()),
        T.StructField("sample_size", T.IntegerType()),
        T.StructField("map_version", T.StringType()),
        T.StructField("period_start_date", T.StringType()),
        T.StructField("period_end_date", T.StringType()),
    ]
)


def silver_tomtom_move_stats(spark: SparkSession, keys: list[str]) -> None:
    paths = [f"s3a://traffic/{k}" for k in keys]
    df = spark.read.schema(TOMTOM_MOVE_STATS_SCHEMA).json(paths)
    df = (
        df.withColumn("snapshot_ts", F.to_timestamp("snapshot_ts"))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("service_date", F.to_date("service_date"))
        .withColumn("period_start_date", F.to_date("period_start_date"))
        .withColumn("period_end_date", F.to_date("period_end_date"))
        .withColumn(
            "current_speed_kmh",
            F.when(
                (F.col("current_speed_kmh") >= 0) & (F.col("current_speed_kmh") <= 250),
                F.col("current_speed_kmh"),
            ),
        )
        .withColumn(
            "free_flow_speed_kmh",
            F.when(
                (F.col("free_flow_speed_kmh") > 0) & (F.col("free_flow_speed_kmh") <= 250),
                F.col("free_flow_speed_kmh"),
            ),
        )
        .withColumn(
            "speed_ratio",
            F.coalesce(
                F.col("speed_ratio"),
                F.when(
                    F.col("free_flow_speed_kmh") > 0,
                    F.col("current_speed_kmh") / F.col("free_flow_speed_kmh"),
                ),
            ),
        )
        .withColumn(
            "delay_sec",
            F.coalesce(
                F.col("delay_sec"),
                F.greatest(
                    F.lit(0),
                    F.col("current_travel_time_sec") - F.col("free_flow_travel_time_sec"),
                ),
            ),
        )
        .withColumn("sample_size", F.coalesce(F.col("sample_size"), F.lit(0)))
        .filter(F.col("corridor_id").isNotNull() & F.col("snapshot_ts").isNotNull())
        .dropDuplicates(["corridor_id", "snapshot_ts"])
    )
    out = df.select(
        "corridor_id",
        "snapshot_ts",
        "event_time",
        "service_date",
        "hour_local",
        "dow_local",
        "corridor_name",
        "route_hint",
        "query_lat",
        "query_lon",
        "frc",
        "current_speed_kmh",
        "free_flow_speed_kmh",
        "speed_ratio",
        "current_travel_time_sec",
        "free_flow_travel_time_sec",
        "delay_sec",
        "confidence",
        "road_closure",
        "geometry",
        "source_file",
        "move_job_id",
        "move_source_type",
        "sample_size",
        "map_version",
        "period_start_date",
        "period_end_date",
    )
    write_jdbc(out, "traffic", "public.tomtom_move_corridor_stats_staging")
    print("silver tomtom_move_corridor_stats_staging written", flush=True)


def process_manifest(spark: SparkSession, manifest: dict) -> dict[str, int]:
    """Process one bronze batch manifest using an existing SparkSession."""
    wmata_keys = [x["s3_key"] for x in manifest.get("wmata", []) if x.get("s3_key")]
    traffic_keys = [x["s3_key"] for x in manifest.get("traffic", []) if x.get("s3_key")]
    ddot_keys = [k for k in traffic_keys if k.startswith("ddot/")]
    tomtom_flow_keys = [k for k in traffic_keys if k.startswith("tomtom/flow/")]
    tomtom_incident_keys = [k for k in traffic_keys if k.startswith("tomtom/incidents/")]
    tomtom_move_keys = [k for k in traffic_keys if k.startswith("tomtom/move_stats/")]

    if wmata_keys:
        silver_wmata(spark, wmata_keys)
        route_stats(spark)
    if ddot_keys:
        silver_ddot(spark, ddot_keys)
    if tomtom_flow_keys:
        silver_tomtom_flow(spark, tomtom_flow_keys)
    if tomtom_incident_keys:
        silver_tomtom_incidents(spark, tomtom_incident_keys)
    if tomtom_move_keys:
        silver_tomtom_move_stats(spark, tomtom_move_keys)

    return {
        "wmata_files": len(wmata_keys),
        "ddot_files": len(ddot_keys),
        "tomtom_flow_files": len(tomtom_flow_keys),
        "tomtom_incident_files": len(tomtom_incident_keys),
        "tomtom_move_files": len(tomtom_move_keys),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--manifest", required=True)
    args = ap.parse_args()
    with open(args.manifest, encoding="utf-8") as fh:
        manifest = json.load(fh)

    spark = (
        SparkSession.builder.appName("wmata-bronze-to-silver")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        process_manifest(spark, manifest)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
