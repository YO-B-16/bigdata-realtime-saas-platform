#!/usr/bin/env python3
"""Petit utilitaire d'upload vers MinIO (S3) via boto3.

Usage :
  python scripts/upload_to_minio.py data/orders_history.jsonl bronze/history/orders_history.jsonl
  python scripts/upload_to_minio.py --list bronze/history/
"""
import argparse
import os
import sys

import boto3
from botocore.client import Config


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        region_name="us-east-1",
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("local", nargs="?")
    parser.add_argument("key", nargs="?")
    parser.add_argument("--bucket", default=os.environ.get("MINIO_BUCKET", "lake"))
    parser.add_argument("--list", dest="list_prefix")
    args = parser.parse_args()

    s3 = client()
    if args.list_prefix is not None:
        resp = s3.list_objects_v2(Bucket=args.bucket, Prefix=args.list_prefix)
        for obj in resp.get("Contents", []):
            print(f"{obj['Size']:>12}  s3://{args.bucket}/{obj['Key']}")
        if not resp.get("Contents"):
            print("(aucun objet)")
        return
    if not args.local or not args.key:
        parser.error("local et key sont requis (ou --list)")
    s3.upload_file(args.local, args.bucket, args.key.lstrip("/"))
    head = s3.head_object(Bucket=args.bucket, Key=args.key.lstrip("/"))
    print(f"Uploadé : s3://{args.bucket}/{args.key} ({head['ContentLength']} octets)")


if __name__ == "__main__":
    sys.exit(main())
