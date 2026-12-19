"""Upload static DDOT GeoJSON & GTFS reference assets to SeaweedFS Bronze S3.

Uploading DDOT GeoJSON objects under ``s3://traffic/ddot/`` emits filer webhook
notifications through seaweedfs-bridge -> NATS -> consumer -> Spark silver_ddot.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import boto3
from botocore.config import Config

DEFAULT_RAW_DIR = Path(__file__).resolve().parents[2] / "data" / "raw"


def s3_client(endpoint: str):
    access = os.environ.get("SEAWEEDFS_ACCESS_KEY", "seaweedfs-access-key")
    secret = os.environ.get("SEAWEEDFS_SECRET_KEY", "seaweedfs-secret-key")
    region = os.environ.get("AWS_REGION", "us-east-1")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name=region,
        config=Config(s3={"addressing_style": "path"}),
    )


def upload_if_needed(client, bucket: str, key: str, src: Path, *, force: bool = False) -> bool:
    if not src.exists():
        raise FileNotFoundError(f"Missing source asset: {src}")
    if not force:
        try:
            head = client.head_object(Bucket=bucket, Key=key)
            if int(head.get("ContentLength", -1)) == src.stat().st_size:
                print(f"SKIP s3://{bucket}/{key} (size matches {src.stat().st_size})", flush=True)
                return False
        except Exception:
            pass
    content_type = "application/geo+json" if key.endswith(".geojson") else "application/zip"
    client.upload_file(str(src), bucket, key, ExtraArgs={"ContentType": content_type})
    print(f"UPLOADED {src} -> s3://{bucket}/{key} ({src.stat().st_size} bytes)", flush=True)
    return True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", type=Path, default=DEFAULT_RAW_DIR)
    ap.add_argument("--endpoint", default=os.environ.get("SEAWEEDFS_S3_ENDPOINT", "http://127.0.0.1:8333"))
    ap.add_argument("--gtfs-2020", type=Path, default=None)
    ap.add_argument("--gtfs-2026", type=Path, default=None)
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    client = s3_client(args.endpoint)
    ddot_assets = [
        ("traffic", "ddot/aadt/traffic_volume_2020.geojson", args.data_dir / "ddot_aadt" / "2020" / "traffic_volume_2020.geojson"),
        ("traffic", "ddot/am_peak_speed/avg_vehicle_travel_speed_am_peak_2019.geojson", args.data_dir / "ddot_am_speed" / "avg_vehicle_travel_speed_am_peak_2019.geojson"),
        ("traffic", "ddot/taz/traffic_analysis_zones.geojson", args.data_dir / "taz" / "traffic_analysis_zones.geojson"),
    ]
    for bucket, key, path in ddot_assets:
        upload_if_needed(client, bucket, key, path, force=args.force)

    if args.gtfs_2020:
        upload_if_needed(
            client,
            "wmata",
            "reference/gtfs_static/version=20200106/bus-gtfs-static.zip",
            args.gtfs_2020,
            force=args.force,
        )
    if args.gtfs_2026:
        upload_if_needed(
            client,
            "wmata",
            "reference/gtfs_static/version=20260913/bus-gtfs-static.zip",
            args.gtfs_2026,
            force=args.force,
        )


if __name__ == "__main__":
    main()
