"""Upload generated batches to the S3 raw landing zone, keeping Hive partitions.

    <local>/<batch_id>/<feed>/ingest_date=.../<file>  ->  s3://$S3_BUCKET/raw/<feed>/ingest_date=.../<file>
    <local>/<batch_id>/_manifest.json                 ->  s3://$S3_BUCKET/raw/_manifests/<batch_id>.json

Idempotent: each object carries its sha256 as metadata, and files whose remote sha256
already matches are skipped, so re-running an upload costs nothing and changes nothing.

Usage:
    python -m src.upload_to_s3 --batch-id batch_001_initial --dry-run
    python -m src.upload_to_s3 --all
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

CONTENT_TYPES = {".csv": "text/csv", ".jsonl": "application/x-ndjson",
                 ".json": "application/json", ".md": "text/markdown"}


def plan_uploads(batch_dir: Path, prefix: str) -> list[tuple[Path, str, str]]:
    """(local path, s3 key, sha256) for every file in a batch, taken from its manifest."""
    manifest = json.loads((batch_dir / "_manifest.json").read_text())
    items = [(batch_dir / f["path"], f"{prefix}/{f['path']}", f["sha256"]) for f in manifest["files"]]
    mbytes = (batch_dir / "_manifest.json").read_bytes()
    items.append((batch_dir / "_manifest.json", f"{prefix}/_manifests/{manifest['batch_id']}.json",
                  hashlib.sha256(mbytes).hexdigest()))
    return items


def remote_sha(s3, bucket: str, key: str) -> str | None:
    from botocore.exceptions import ClientError
    try:
        return s3.head_object(Bucket=bucket, Key=key)["Metadata"].get("sha256")
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def main(argv=None) -> int:
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    ap = argparse.ArgumentParser(description="Upload generated batches to S3")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--batch-id", action="append", help="repeatable")
    g.add_argument("--all", action="store_true")
    ap.add_argument("--local-dir", type=Path, default=Path(os.getenv("LOCAL_DATA_DIR", "data/batches")))
    ap.add_argument("--bucket", default=os.getenv("S3_BUCKET"))
    ap.add_argument("--prefix", default=os.getenv("S3_RAW_PREFIX", "raw"))
    ap.add_argument("--dry-run", action="store_true", help="print the plan; touch nothing")
    args = ap.parse_args(argv)

    batches = sorted(p.name for p in args.local_dir.iterdir() if (p / "_manifest.json").exists()) \
        if args.all else args.batch_id
    plan = []
    for b in batches:
        if not (args.local_dir / b / "_manifest.json").exists():
            sys.exit(f"no manifest for {b} under {args.local_dir}; run src.generate_data first")
        plan += plan_uploads(args.local_dir / b, args.prefix.strip("/"))

    if args.dry_run:
        for path, key, _ in plan:
            print(f"s3://{args.bucket or '<S3_BUCKET>'}/{key}  <-  {path}")
        print(f"{len(plan)} objects")
        return 0
    if not args.bucket:
        sys.exit("S3_BUCKET is not set (see .env.example)")

    import boto3
    s3 = boto3.Session(profile_name=os.getenv("AWS_PROFILE") or None,
                       region_name=os.getenv("AWS_REGION")).client("s3")
    uploaded = skipped = 0
    for path, key, sha in plan:
        if remote_sha(s3, args.bucket, key) == sha:
            skipped += 1
            continue
        s3.upload_file(str(path), args.bucket, key, ExtraArgs={
            "Metadata": {"sha256": sha},
            "ContentType": CONTENT_TYPES.get(path.suffix, "application/octet-stream"),
            "ServerSideEncryption": "AES256",
        })
        uploaded += 1
    print(f"uploaded={uploaded} skipped_unchanged={skipped} bucket={args.bucket}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
